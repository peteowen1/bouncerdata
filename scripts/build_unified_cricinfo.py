#!/usr/bin/env python3
"""
Build Unified Cricinfo-Only Canonical Tables & Verify Parity Against Cricsheet.

Combines:
  - Tier 1:  Akamai-free ESPN play-by-play bundles (`espn_balls_*.parquet` + `catalog_*.parquet`)
  - Tier 1b: Akamai-free ESPN summary metadata (`espn_matches.parquet`, `espn_squads.parquet`, `espn_players.parquet`)
  - Tier 2:  Playwright Cricinfo Hawkeye enrichment (`cricinfo.balls` in source DuckDB or `cricinfo_balls_*.parquet`)

Materializes canonical tables into schema `cricinfo_unified` (in a target DuckDB,
defaulting to an isolated `espn_playbyplay/unified_cricinfo.duckdb` until cutover)
that carry 100% of Cricinfo's ball-by-ball history PLUS Hawkeye tracking columns
(`wagon_x`, `wagon_y`, `wagon_zone`, `pitch_line`, `pitch_length`, `shot_type`,
`shot_control`, `predicted_score`, `win_probability`) wherever available.

Usage:
    # Parity check against cricsheet.*
    python scripts/build_unified_cricinfo.py --espn-dir espn_playbyplay/combined --duckdb bouncer.duckdb --verify-parity

    # Build isolated unified Cricinfo DuckDB + run integrity checks
    python scripts/build_unified_cricinfo.py --espn-dir espn_playbyplay/combined --duckdb bouncer.duckdb \
        --materialize-db espn_playbyplay/unified_cricinfo.duckdb
"""

import argparse
import re
import time
from collections import defaultdict
from pathlib import Path
import duckdb

_RE_CAUGHT_B = re.compile(r"\bc\s+(?:&dagger;|†)?\s*(.+?)\s+b\s+", re.I)
_RE_CAUGHT_AND_B = re.compile(r"\bc\s*&\s*b\s+([^\d(]+)", re.I)
_RE_STUMPED_B = re.compile(r"\bst\s+(?:&dagger;|†)?\s*(.+?)\s+b\s+", re.I)
_RE_RUNOUT_PARENS = re.compile(r"\brun\s+out\s*\(([^)]+)\)", re.I)
_RE_SUB_PREFIX = re.compile(r"^\s*sub\b", re.I)


def _norm_fielder_name(s: str) -> str:
    s = re.sub(r"[^a-zA-Z'\-\s]", " ", s or "")
    return re.sub(r"\s+", " ", s).strip().lower()


def _match_dismissal_name(raw_name: str, entries: list[tuple[str, str]]) -> str | None:
    if not raw_name or not entries:
        return None
    rn = _norm_fielder_name(raw_name)
    if not rn:
        return None
    toks = rn.split()
    last = toks[-1]
    cands = []
    for pid, nm in entries:
        full_n = _norm_fielder_name(nm)
        if not full_n:
            continue
        if rn == full_n:
            return pid
        ftoks = full_n.split()
        if not ftoks:
            continue
        if ftoks[-1] == last or full_n.endswith(" " + rn):
            score = (
                4 if (len(toks) >= 2 and ftoks[0].startswith(toks[0][0]))
                else (3 if len(toks) == 1 else 2)
            )
            cands.append((score, pid))
    if not cands:
        return None
    cands.sort(key=lambda x: -x[0])
    if len(cands) >= 2 and cands[0][0] == cands[1][0]:
        return None
    return cands[0][1]


def _backfill_dismissal_fielders(con: duckdb.DuckDBPyConnection, espn_dir: Path) -> None:
    """Backfill NULL fielder1_id/fielder2_id/fielder1_is_sub on caught/stumped/run-out wickets from dismissal_text + Playing XIs."""
    t_bf = time.time()
    # Collect dismissal_text for wickets missing fielder1_id directly from ESPN ball bundles
    dtxt_selects = []
    for fg in BUCKET_META:
        bp = espn_dir / f"espn_balls_{fg}.parquet"
        if not bp.exists():
            continue
        cols = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{bp.as_posix()}')").fetchall()}
        if "dismissal_text" not in cols:
            continue
        dtxt_selects.append(f"""
            SELECT
                CAST(match_id AS VARCHAR) AS match_id,
                CAST(innings_number AS INTEGER) AS innings,
                CAST(over_number AS INTEGER) - 1 AS over,
                CAST(ball_number AS INTEGER) AS ball,
                CAST(dismissal_text AS VARCHAR) AS dismissal_text
            FROM read_parquet('{bp.as_posix()}')
            WHERE COALESCE(is_wicket, FALSE) = TRUE
              AND dismissal_text IS NOT NULL
              AND LENGTH(TRIM(dismissal_text)) > 0
        """)
    if not dtxt_selects:
        return

    con.execute("""
        CREATE TEMP TABLE _bf_dtxt AS
        SELECT match_id, innings, over, ball, ANY_VALUE(dismissal_text) AS dismissal_text
        FROM (""" + "\nUNION ALL\n".join(dtxt_selects) + """)
        GROUP BY 1, 2, 3, 4
    """)

    # Build per-(match_id, team) Playing XI lookup from squads + batting/bowling appearances
    player_names = {
        str(pid): (pname or fname or str(pid))
        for pid, pname, fname in con.execute(
            "SELECT player_id, player_name, full_name FROM cricinfo_unified.players"
        ).fetchall()
    }
    xi_by_mt: dict[tuple[str, str], dict[str, str]] = defaultdict(dict)
    for mid, tname, pid, pname in con.execute("""
        SELECT DISTINCT CAST(match_id AS VARCHAR), team_name, CAST(player_id AS VARCHAR),
               COALESCE(player_name, short_name)
        FROM cricinfo_unified.squads
        WHERE match_id IS NOT NULL AND team_name IS NOT NULL AND player_id IS NOT NULL
    """).fetchall():
        xi_by_mt[(mid, tname)][pid] = player_names.get(pid, pname or pid)

    for mid, tname, pid in con.execute("""
        SELECT DISTINCT match_id, batting_team, batter_id FROM cricinfo_unified.deliveries WHERE batter_id IS NOT NULL
        UNION
        SELECT DISTINCT match_id, batting_team, non_striker_id FROM cricinfo_unified.deliveries WHERE non_striker_id IS NOT NULL
        UNION
        SELECT DISTINCT match_id, bowling_team, bowler_id FROM cricinfo_unified.deliveries WHERE bowler_id IS NOT NULL
        UNION
        SELECT DISTINCT match_id, bowling_team, fielder1_id FROM cricinfo_unified.deliveries WHERE fielder1_id IS NOT NULL
    """).fetchall():
        if mid and tname and pid and pid not in xi_by_mt[(mid, tname)]:
            xi_by_mt[(mid, tname)][pid] = player_names.get(pid, pid)

    entries_cache: dict[tuple[str, str], list[tuple[str, str]]] = {}

    # Query all caught/stumped/run-out wickets currently missing fielder1_id
    missing = con.execute("""
        SELECT d.delivery_id, d.match_id, d.bowling_team, d.wicket_kind, d.bowler_id, dt.dismissal_text
        FROM cricinfo_unified.deliveries d
        JOIN _bf_dtxt dt
          ON dt.match_id = d.match_id
         AND dt.innings = d.innings
         AND dt.over = d.over
         AND dt.ball = d.ball
        WHERE d.is_wicket = TRUE
          AND d.fielder1_id IS NULL
          AND d.wicket_kind IN ('caught', 'caught and bowled', 'stumped', 'run out')
    """).fetchall()

    updates = []
    for did, mid, bteam, wkind, bwl_id, dtxt in missing:
        if not dtxt:
            continue
        k = (mid, bteam)
        entries = entries_cache.get(k)
        if entries is None:
            entries = list(xi_by_mt.get(k, {}).items())
            entries_cache[k] = entries

        f1, f2, is_sub1, is_sub2 = None, None, False, False
        if wkind == "caught and bowled" or _RE_CAUGHT_AND_B.search(dtxt):
            f1 = bwl_id
        elif wkind == "caught":
            m = _RE_CAUGHT_B.search(dtxt)
            if m:
                raw = m.group(1).strip()
                if _RE_SUB_PREFIX.match(raw):
                    is_sub1 = True
                else:
                    f1 = _match_dismissal_name(raw, entries)
        elif wkind == "stumped":
            m = _RE_STUMPED_B.search(dtxt)
            if m:
                raw = m.group(1).strip()
                if _RE_SUB_PREFIX.match(raw):
                    is_sub1 = True
                else:
                    f1 = _match_dismissal_name(raw, entries)
        elif wkind == "run out":
            m = _RE_RUNOUT_PARENS.search(dtxt)
            if m:
                parts = [x.strip() for x in m.group(1).split("/") if x.strip()]
                if len(parts) >= 1:
                    if _RE_SUB_PREFIX.match(parts[0]):
                        is_sub1 = True
                    else:
                        f1 = _match_dismissal_name(parts[0], entries)
                if len(parts) >= 2:
                    if _RE_SUB_PREFIX.match(parts[1]):
                        is_sub2 = True
                    else:
                        f2 = _match_dismissal_name(parts[1], entries)

        if f1 or f2 or is_sub1 or is_sub2:
            updates.append((did, f1, f2, is_sub1, is_sub2))

    if updates:
        con.execute("CREATE TEMP TABLE _bf_updates (delivery_id VARCHAR, f1 VARCHAR, f2 VARCHAR, sub1 BOOLEAN, sub2 BOOLEAN)")
        con.executemany("INSERT INTO _bf_updates VALUES (?, ?, ?, ?, ?)", updates)
        con.execute("""
            UPDATE cricinfo_unified.deliveries AS d
            SET fielder1_id = COALESCE(d.fielder1_id, u.f1),
                fielder2_id = COALESCE(d.fielder2_id, u.f2),
                fielder1_is_sub = (d.fielder1_is_sub OR u.sub1),
                fielder2_is_sub = (d.fielder2_is_sub OR u.sub2),
                wicket_kind = CASE
                    WHEN d.wicket_kind = 'caught' AND COALESCE(d.fielder1_id, u.f1) = d.bowler_id
                    THEN 'caught and bowled'
                    ELSE d.wicket_kind
                END
            FROM _bf_updates u
            WHERE d.delivery_id = u.delivery_id
        """)

    stats = con.execute("""
        SELECT wicket_kind, COUNT(*) AS n,
               SUM(CASE WHEN fielder1_id IS NOT NULL THEN 1 ELSE 0 END) AS with_id,
               SUM(CASE WHEN fielder1_is_sub THEN 1 ELSE 0 END) AS subs
        FROM cricinfo_unified.deliveries
        WHERE is_wicket AND wicket_kind IN ('caught', 'caught and bowled', 'stumped', 'run out')
        GROUP BY 1 ORDER BY 2 DESC
    """).fetchall()
    print(f"Fielder backfill applied {len(updates):,} updates in {time.time() - t_bf:.1f}s:")
    for wk, n, wid, subs in stats:
        print(f"  {wk:<18} total={n:>7,}  fielder1_id={wid:>7,} ({100.0*wid/max(1,n):5.1f}%)  sub={subs:>5,}")

# Bucket -> (canonical match_type, gender, team_type, max_innings, default_overs)
BUCKET_META = {
    "test_male":       ("Test", "male",   "international", 4, None),
    "test_female":     ("Test", "female", "international", 4, None),
    "odi_male":        ("ODI",  "male",   "international", 2, 50),
    "odi_female":      ("ODI",  "female", "international", 2, 50),
    "t20i_male":       ("IT20", "male",   "international", 2, 20),
    "t20i_female":     ("IT20", "female", "international", 2, 20),
    "t20_club_male":   ("T20",  "male",   "club",          2, 20),
    "t20_club_female": ("T20",  "female", "club",          2, 20),
    "od_club_male":    ("ODM",  "male",   "club",          2, 50),
    "od_club_female":  ("ODM",  "female", "club",          2, 50),
    "fc_male":         ("MDM",  "male",   "club",          4, None),
    "fc_female":       ("MDM",  "female", "club",          4, None),
}

PARITY_MAP = {
    "test_male": (("Test",), "male"),
    "test_female": (("Test",), "female"),
    "odi_male": (("ODI",), "male"),
    "odi_female": (("ODI",), "female"),
    "t20i_male": (("IT20", "T20"), "male"),
    "t20i_female": (("IT20", "T20"), "female"),
    "t20_club_male": (("T20", "IT20"), "male"),
    "t20_club_female": (("T20", "IT20"), "female"),
    "od_club_male": (("ODM", "ODI"), "male"),
    "od_club_female": (("ODM", "ODI"), "female"),
    "fc_male": (("MDM", "Test"), "male"),
    "fc_female": (("MDM", "Test"), "female"),
}


def verify_parity(espn_dir: Path, db_path: Path):
    """Cross-check ESPN play-by-play bundles against cricsheet.deliveries across all available formats."""
    con = duckdb.connect(str(db_path), read_only=True)
    print("\n================ CRICINFO vs CRICSHEET PARITY AUDIT ================")
    print(f"{'Bucket':<18} {'Types':<10} {'ESPN':>6} {'Overlap':>7} {'Exact0b%':>9} {'<=2b%':>7} {'MedRunDiff':>11} {'WktDiff/M':>10}")
    print("-" * 88)

    for fg, (mtypes, gender) in PARITY_MAP.items():
        bp = espn_dir / f"espn_balls_{fg}.parquet"
        if not bp.exists():
            continue
        p = bp.as_posix()
        tlist = ", ".join(f"'{t.lower()}'" for t in mtypes)
        row = con.execute(f"""
            WITH e AS (
                SELECT CAST(match_id AS VARCHAR) AS match_id,
                       COUNT(*) AS e_balls,
                       SUM(batsman_runs) AS e_bat_runs,
                       SUM(CASE WHEN is_wicket AND LOWER(COALESCE(dismissal_type,'')) NOT IN ('retired not out (hurt)','not out') THEN 1 ELSE 0 END) AS e_wkts
                FROM read_parquet('{p}')
                GROUP BY 1
            ),
            c AS (
                SELECT d.match_id,
                       COUNT(*) AS c_balls,
                       SUM(d.runs_batter) AS c_bat_runs,
                       SUM(CAST(d.is_wicket AS INTEGER)) AS c_wkts
                FROM cricsheet.deliveries d
                JOIN cricsheet.matches m ON m.match_id = d.match_id
                WHERE LOWER(m.match_type) IN ({tlist})
                  AND LOWER(m.gender) = LOWER('{gender}')
                  AND d.innings <= (CASE WHEN '{fg}' LIKE 'test%' OR '{fg}' LIKE 'fc%' THEN 4 ELSE 2 END)
                GROUP BY 1
            ),
            j AS (
                SELECT e.match_id,
                       e.e_balls - c.c_balls AS db,
                       e.e_bat_runs - c.c_bat_runs AS dr,
                       e.e_wkts - c.c_wkts AS dw
                FROM e JOIN c ON e.match_id = c.match_id
            )
            SELECT
                (SELECT COUNT(*) FROM e) AS n_espn,
                COUNT(*) AS n_ov,
                ROUND(100.0 * AVG(CASE WHEN db = 0 THEN 1.0 ELSE 0.0 END), 1) AS pct_exact,
                ROUND(100.0 * AVG(CASE WHEN ABS(db) <= 2 THEN 1.0 ELSE 0.0 END), 1) AS pct_le2,
                MEDIAN(dr) AS med_dr,
                ROUND(AVG(dw), 3) AS avg_dw
            FROM j
        """).fetchone()
        n_espn, n_ov, pct_ex, pct_le2, med_dr, avg_dw = row
        tlbl = "/".join(mtypes)
        print(f"{fg:<18} {tlbl:<10} {n_espn:>6,} {n_ov:>7,} {str(pct_ex or 0):>8}% {str(pct_le2 or 0):>6}% {str(med_dr if med_dr is not None else '-'):>11} {str(avg_dw if avg_dw is not None else '-'):>10}")

    con.close()


def materialize_unified(espn_dir: Path, source_db: Path | None, target_db: Path, hawkeye_dir: Path | None = None):
    """Materialize unified Cricinfo-only canonical tables into target_db (schema `cricinfo_unified`)."""
    t0 = time.time()
    target_db.parent.mkdir(parents=True, exist_ok=True)
    if target_db.exists():
        target_db.unlink()

    con = duckdb.connect(str(target_db))
    con.execute("CREATE SCHEMA IF NOT EXISTS cricinfo_unified")

    has_src = source_db is not None and source_db.exists()
    if has_src:
        con.execute(f"ATTACH '{source_db.as_posix()}' AS src_db (READ_ONLY)")

    # 1. Discover available ESPN ball & catalog bundles
    ball_selects = []
    cat_selects = []
    for fg, (mtype, gender, team_type, max_inn, def_overs) in BUCKET_META.items():
        bp = espn_dir / f"espn_balls_{fg}.parquet"
        if bp.exists():
            cols = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{bp.as_posix()}')").fetchall()}
            fld_id_expr = "CAST(fielder_player_id AS VARCHAR)" if "fielder_player_id" in cols else "CAST(NULL AS VARCHAR)"
            fld_nm_expr = "CAST(fielder_name AS VARCHAR)" if "fielder_name" in cols else "CAST(NULL AS VARCHAR)"
            fld_kp_expr = "CAST(fielder_is_keeper AS BOOLEAN)" if "fielder_is_keeper" in cols else "FALSE"
            ball_selects.append(f"""
                SELECT
                    CAST(match_id AS VARCHAR) AS match_id,
                    CAST(id AS VARCHAR) AS espn_ball_id,
                    '{mtype}' AS match_type,
                    '{gender}' AS gender,
                    '{team_type}' AS team_type,
                    CAST(innings_number AS INTEGER) AS innings,
                    CAST(over_number AS INTEGER) - 1 AS over,
                    CAST(ball_number AS INTEGER) AS ball,
                    CAST(over_number AS INTEGER) AS over_number,
                    CAST(sequence AS BIGINT) AS sequence,
                    CAST(batting_team AS VARCHAR) AS batting_team,
                    CAST(bowling_team AS VARCHAR) AS bowling_team,
                    CAST(batsman_player_id AS VARCHAR) AS batter_id,
                    CAST(batsman_name AS VARCHAR) AS batter_name,
                    CAST(bowler_player_id AS VARCHAR) AS bowler_id,
                    CAST(bowler_name AS VARCHAR) AS bowler_name,
                    CAST(non_striker_player_id AS VARCHAR) AS non_striker_id,
                    CAST(batsman_runs AS INTEGER) AS runs_batter,
                    CAST(COALESCE(wides,0)+COALESCE(noballs,0)+COALESCE(byes,0)+COALESCE(legbyes,0) AS INTEGER) AS runs_extras,
                    CAST(total_runs AS INTEGER) AS runs_total,
                    CAST(COALESCE(is_four, FALSE) OR COALESCE(is_six, FALSE) AS BOOLEAN) AS is_boundary,
                    CAST(COALESCE(is_four, FALSE) AS BOOLEAN) AS is_four,
                    CAST(COALESCE(is_six, FALSE) AS BOOLEAN) AS is_six,
                    CAST(COALESCE(wides, 0) AS INTEGER) AS wides,
                    CAST(COALESCE(noballs, 0) AS INTEGER) AS noballs,
                    CAST(COALESCE(byes, 0) AS INTEGER) AS byes,
                    CAST(COALESCE(legbyes, 0) AS INTEGER) AS legbyes,
                    0 AS penalty,
                    CAST(
                        COALESCE(is_wicket, FALSE)
                        AND LOWER(COALESCE(dismissal_type, '')) NOT IN ('retired not out (hurt)', 'not out')
                    AS BOOLEAN) AS is_wicket,
                    CASE
                        WHEN COALESCE(is_wicket, FALSE)
                         AND LOWER(COALESCE(dismissal_type, '')) NOT IN ('retired not out (hurt)', 'not out')
                        THEN CASE
                            WHEN LOWER(dismissal_type) = 'leg before wicket' THEN 'lbw'
                            WHEN LOWER(dismissal_type) = 'caught'
                             AND {fld_id_expr} IS NOT NULL
                             AND {fld_id_expr} = CAST(bowler_player_id AS VARCHAR) THEN 'caught and bowled'
                            ELSE LOWER(dismissal_type)
                        END
                        ELSE NULL
                    END AS wicket_kind,
                    CAST(out_player_id AS VARCHAR) AS player_out_id,
                    {fld_id_expr} AS fielder1_id,
                    {fld_nm_expr} AS fielder1_name,
                    {fld_kp_expr} AS fielder1_is_keeper,
                    CAST(total_innings_runs AS INTEGER) AS total_runs,
                    CAST(total_innings_wickets AS INTEGER) AS wickets_fallen,
                    TRY_CAST(SPLIT_PART(CAST(ball_date AS VARCHAR), 'T', 1) AS DATE) AS ball_dt
                FROM read_parquet('{bp.as_posix()}')
                WHERE TRY_CAST(over_number AS INTEGER) >= 1
                  AND TRY_CAST(ball_number AS INTEGER) >= 1
            """)
        cp = espn_dir / f"catalog_{fg}.parquet"
        if cp.exists():
            c_cols = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{cp.as_posix()}')").fetchall()}
            ground_expr = "CAST(ground AS VARCHAR)" if "ground" in c_cols else "CAST(NULL AS VARCHAR)"
            t1_expr = "CAST(team1 AS VARCHAR)" if "team1" in c_cols else "CAST(NULL AS VARCHAR)"
            t2_expr = "CAST(team2 AS VARCHAR)" if "team2" in c_cols else "CAST(NULL AS VARCHAR)"
            win_expr = "CAST(winner AS VARCHAR)" if "winner" in c_cols else "CAST(NULL AS VARCHAR)"
            mnum_expr = "CAST(match_number AS VARCHAR)" if "match_number" in c_cols else "CAST(NULL AS VARCHAR)"
            ev_expr = (
                "CAST(series_name AS VARCHAR)"
                if "series_name" in c_cols
                else (
                    "CAST(match_number AS VARCHAR)"
                    if (team_type == "club" and "match_number" in c_cols)
                    else "CAST(NULL AS VARCHAR)"
                )
            )
            sid_expr = "CAST(series_id AS VARCHAR)" if "series_id" in c_cols else "CAST(NULL AS VARCHAR)"
            cat_selects.append(f"""
                SELECT
                    CAST(match_id AS VARCHAR) AS match_id,
                    '{mtype}' AS match_type,
                    '{gender}' AS gender,
                    '{team_type}' AS team_type,
                    {ground_expr} AS cat_venue,
                    {t1_expr} AS cat_team1,
                    {t2_expr} AS cat_team2,
                    {win_expr} AS cat_winner,
                    {mnum_expr} AS match_type_number,
                    {ev_expr} AS cat_event_name,
                    {sid_expr} AS cat_series_id
                FROM read_parquet('{cp.as_posix()}')
            """)

    if not ball_selects:
        raise RuntimeError(f"No espn_balls_*.parquet found in {espn_dir}")

    print(f"Materializing {len(ball_selects)} ESPN ball buckets into {target_db}...")
    con.execute("CREATE TEMP TABLE raw_espn_balls AS " + "\nUNION ALL\n".join(ball_selects))
    if cat_selects:
        con.execute("""
            CREATE TEMP TABLE raw_catalog AS
            SELECT * EXCLUDE (rn) FROM (
                SELECT *, ROW_NUMBER() OVER (PARTITION BY match_id ORDER BY team_type DESC) AS rn
                FROM (""" + "\nUNION ALL\n".join(cat_selects) + """)
            ) WHERE rn = 1
        """)
    else:
        con.execute("CREATE TEMP TABLE raw_catalog (match_id VARCHAR, match_type VARCHAR, gender VARCHAR, team_type VARCHAR, cat_venue VARCHAR, cat_team1 VARCHAR, cat_team2 VARCHAR, cat_winner VARCHAR, match_type_number VARCHAR, cat_event_name VARCHAR, cat_series_id VARCHAR)")

    # 2. Load optional ESPN summary metadata (espn_matches / espn_squads / espn_players)
    sm_path = espn_dir / "espn_matches.parquet"
    if sm_path.exists():
        con.execute(f"CREATE TEMP TABLE espn_sum_matches AS SELECT * FROM read_parquet('{sm_path.as_posix()}')")
    else:
        con.execute("""
            CREATE TEMP TABLE espn_sum_matches (
                match_id VARCHAR, series_id VARCHAR, series_name VARCHAR, season VARCHAR,
                start_date VARCHAR, venue_name VARCHAR, city VARCHAR, country VARCHAR,
                team1_name VARCHAR, team2_name VARCHAR, winner_team_name VARCHAR,
                toss_winner VARCHAR, toss_decision VARCHAR, status_desc VARCHAR,
                umpire1 VARCHAR, umpire2 VARCHAR, tv_umpire VARCHAR, match_referee VARCHAR,
                potm_player_id VARCHAR
            )
        """)

    # 3. Build Hawkeye lookup from fresh --hawkeye-dir bundles OR source DuckDB `cricinfo.balls`
    hw_files = sorted(hawkeye_dir.glob("cricinfo_balls_*.parquet")) if (hawkeye_dir and hawkeye_dir.exists()) else []
    if hw_files:
        hw_glob = (hawkeye_dir / "cricinfo_balls_*.parquet").as_posix()
        print(f"Loading fresh Hawkeye bundles ({len(hw_files)} files) from {hawkeye_dir}...")
        con.execute(f"""
            CREATE TEMP TABLE hawkeye_balls AS
            SELECT * EXCLUDE (rn) FROM (
                SELECT
                    CAST(match_id AS VARCHAR) AS match_id,
                    CAST(innings_number AS INTEGER) AS innings,
                    CAST(over_number AS INTEGER) AS over_number,
                    CAST(ball_number AS INTEGER) AS ball,
                    TRY_CAST(wagon_x AS DOUBLE) AS wagon_x,
                    TRY_CAST(wagon_y AS DOUBLE) AS wagon_y,
                    TRY_CAST(wagon_zone AS INTEGER) AS wagon_zone,
                    CAST(pitch_line AS VARCHAR) AS pitch_line,
                    CAST(pitch_length AS VARCHAR) AS pitch_length,
                    CAST(shot_type AS VARCHAR) AS shot_type,
                    TRY_CAST(shot_control AS INTEGER) AS shot_control,
                    TRY_CAST(predicted_score AS DOUBLE) AS predicted_score,
                    TRY_CAST(win_probability AS DOUBLE) AS win_probability,
                    ROW_NUMBER() OVER (
                        PARTITION BY CAST(match_id AS VARCHAR), CAST(innings_number AS INTEGER), CAST(over_number AS INTEGER), CAST(ball_number AS INTEGER)
                        ORDER BY (CASE WHEN wagon_x IS NOT NULL THEN 0 ELSE 1 END), CAST(id AS VARCHAR)
                    ) AS rn
                FROM read_parquet('{hw_glob}', union_by_name=true)
            ) WHERE rn = 1
        """)
    elif has_src:
        con.execute("""
            CREATE TEMP TABLE hawkeye_balls AS
            SELECT * EXCLUDE (rn) FROM (
                SELECT
                    CAST(match_id AS VARCHAR) AS match_id,
                    CAST(innings_number AS INTEGER) AS innings,
                    CAST(over_number AS INTEGER) AS over_number,
                    CAST(ball_number AS INTEGER) AS ball,
                    wagon_x, wagon_y, wagon_zone,
                    pitch_line, pitch_length, shot_type, shot_control,
                    predicted_score, win_probability,
                    ROW_NUMBER() OVER (
                        PARTITION BY CAST(match_id AS VARCHAR), innings_number, over_number, ball_number
                        ORDER BY (CASE WHEN wagon_x IS NOT NULL THEN 0 ELSE 1 END), id
                    ) AS rn
                FROM src_db.cricinfo.balls
            ) WHERE rn = 1
        """)
    else:
        con.execute("CREATE TEMP TABLE hawkeye_balls (match_id VARCHAR, innings INTEGER, over_number INTEGER, ball INTEGER, wagon_x DOUBLE, wagon_y DOUBLE, wagon_zone INTEGER, pitch_line VARCHAR, pitch_length VARCHAR, shot_type VARCHAR, shot_control INTEGER, predicted_score DOUBLE, win_probability DOUBLE)")

    if has_src:
        con.execute("""
            CREATE TEMP TABLE src_cricinfo_matches AS
            SELECT DISTINCT
                CAST(match_id AS VARCHAR) AS match_id,
                CAST(series_id AS VARCHAR) AS series_id,
                series_name, ground_name, city_name, country_name,
                CAST(start_date AS VARCHAR) AS start_date,
                team1_name, team2_name, status_text,
                umpire1_name, umpire2_name, tv_umpire_name, match_referee_name,
                CAST(potm_player_id AS VARCHAR) AS potm_player_id
            FROM src_db.cricinfo.matches
        """)
        con.execute("""
            CREATE TEMP TABLE src_fixtures AS
            SELECT * EXCLUDE (rn) FROM (
                SELECT
                    CAST(match_id AS VARCHAR) AS match_id,
                    CAST(series_id AS VARCHAR) AS series_id,
                    series_name,
                    SUBSTR(CAST(start_date AS VARCHAR), 1, 10) AS fix_date,
                    ROW_NUMBER() OVER (PARTITION BY CAST(match_id AS VARCHAR) ORDER BY start_date DESC) AS rn
                FROM src_db.cricinfo.fixtures
            ) WHERE rn = 1
        """)
    else:
        con.execute("CREATE TEMP TABLE src_cricinfo_matches (match_id VARCHAR, series_id VARCHAR, series_name VARCHAR, ground_name VARCHAR, city_name VARCHAR, country_name VARCHAR, start_date VARCHAR, team1_name VARCHAR, team2_name VARCHAR, status_text VARCHAR, umpire1_name VARCHAR, umpire2_name VARCHAR, tv_umpire_name VARCHAR, match_referee_name VARCHAR, potm_player_id VARCHAR)")
        con.execute("CREATE TEMP TABLE src_fixtures (match_id VARCHAR, series_id VARCHAR, series_name VARCHAR, fix_date VARCHAR)")

    # 4. Deduplicate matches across buckets (prefer international bucket over club if any overlap)
    # Also enforce physical match-shape hygiene on MDM (catch-all fc_* catalog contains
    # misfiled T20/OD/U17 matches with max_inn<=2 & max_ov<=50 that would inflate FC wicket rates).
    con.execute("""
        CREATE TEMP TABLE match_dedup AS
        SELECT * EXCLUDE (rn, max_inn, max_ov) FROM (
            SELECT
                match_id, match_type, gender, team_type,
                MIN(ball_dt) AS min_ball_dt,
                MIN(batting_team) AS b_team1,
                MAX(batting_team) AS b_team2,
                COUNT(*) AS n_balls,
                MAX(innings) AS max_inn,
                MAX(over) AS max_ov,
                ROW_NUMBER() OVER (
                    PARTITION BY match_id
                    ORDER BY (CASE WHEN team_type = 'international' THEN 0 ELSE 1 END), COUNT(*) DESC
                ) AS rn
            FROM raw_espn_balls
            GROUP BY match_id, match_type, gender, team_type
        )
        WHERE rn = 1
          AND (match_type <> 'MDM' OR max_inn > 2 OR max_ov > 50)
    """)

    # 5. Materialize `cricinfo_unified.matches`
    con.execute("""
        CREATE TABLE cricinfo_unified.matches AS
        WITH hw_m AS (SELECT DISTINCT match_id FROM hawkeye_balls)
        SELECT
            md.match_id,
            CAST(EXTRACT(YEAR FROM COALESCE(TRY_CAST(sm.start_date AS DATE), TRY_CAST(SUBSTR(cm.start_date, 1, 10) AS DATE), TRY_CAST(fx.fix_date AS DATE), md.min_ball_dt)) AS VARCHAR) AS season,
            md.match_type,
            rc.match_type_number,
            COALESCE(TRY_CAST(sm.start_date AS DATE), TRY_CAST(SUBSTR(cm.start_date, 1, 10) AS DATE), TRY_CAST(fx.fix_date AS DATE), md.min_ball_dt) AS match_date,
            COALESCE(sm.venue_name, cm.ground_name, rc.cat_venue) AS venue,
            COALESCE(sm.city, cm.city_name) AS city,
            COALESCE(sm.country, cm.country_name) AS country,
            md.gender,
            md.team_type,
            COALESCE(sm.team1_name, cm.team1_name, rc.cat_team1, md.b_team1) AS team1,
            COALESCE(sm.team2_name, cm.team2_name, rc.cat_team2, md.b_team2) AS team2,
            6 AS balls_per_over,
            CASE WHEN md.match_type IN ('T20', 'IT20') THEN 20 WHEN md.match_type IN ('ODI', 'ODM') THEN 50 ELSE NULL END AS overs_per_innings,
            sm.toss_winner,
            sm.toss_decision,
            COALESCE(sm.status_desc, cm.status_text, rc.cat_winner) AS outcome_type,
            COALESCE(sm.winner_team_name, CASE WHEN LOWER(COALESCE(rc.cat_winner, '')) NOT IN ('', 'drawn', 'draw', 'tied', 'tie', 'abandoned', 'no result') THEN rc.cat_winner ELSE NULL END) AS outcome_winner,
            COALESCE(sm.umpire1, cm.umpire1_name) AS umpire1,
            COALESCE(sm.umpire2, cm.umpire2_name) AS umpire2,
            COALESCE(sm.tv_umpire, cm.tv_umpire_name) AS tv_umpire,
            COALESCE(sm.match_referee, cm.match_referee_name) AS referee,
            COALESCE(sm.potm_player_id, cm.potm_player_id) AS player_of_match_id,
            COALESCE(sm.series_name, cm.series_name, fx.series_name, rc.cat_event_name, md.match_type) AS event_name,
            COALESCE(sm.series_id, cm.series_id, fx.series_id, rc.cat_series_id) AS series_id,
            (hw_m.match_id IS NOT NULL) AS has_hawkeye,
            md.n_balls
        FROM match_dedup md
        LEFT JOIN raw_catalog rc ON rc.match_id = md.match_id
        LEFT JOIN espn_sum_matches sm ON sm.match_id = md.match_id
        LEFT JOIN src_cricinfo_matches cm ON cm.match_id = md.match_id
        LEFT JOIN src_fixtures fx ON fx.match_id = md.match_id
        LEFT JOIN hw_m ON hw_m.match_id = md.match_id
    """)

    # 6. Materialize `cricinfo_unified.deliveries` (canonical delivery_id + Hawkeye LEFT JOIN + is_free_hit)
    con.execute("""
        CREATE TABLE cricinfo_unified.deliveries AS
        WITH dedup_balls AS (
            SELECT
                b.*,
                ROW_NUMBER() OVER (PARTITION BY b.match_id, b.espn_ball_id ORDER BY b.sequence) AS rn_id
            FROM raw_espn_balls b
            JOIN match_dedup md
              ON md.match_id = b.match_id
             AND md.match_type = b.match_type
             AND md.gender = b.gender
        ),
        ordered AS (
            SELECT
                d.*,
                LAG(d.noballs, 1, 0) OVER (
                    PARTITION BY d.match_id, d.innings
                    ORDER BY d.sequence, d.over_number, d.ball
                ) AS prev_noballs,
                ROW_NUMBER() OVER (
                    PARTITION BY d.match_id, d.batting_team, d.innings, d.over, d.ball
                    ORDER BY d.sequence, d.espn_ball_id
                ) AS dup_slot
            FROM dedup_balls d
            WHERE d.rn_id = 1
        )
        SELECT
            CASE
                WHEN o.dup_slot = 1 THEN
                    o.match_id || '_' || COALESCE(o.batting_team, 'UNK') || '_' ||
                    CAST(o.innings AS VARCHAR) || '_' ||
                    LPAD(CAST(GREATEST(o.over, 0) AS VARCHAR), 3, '0') || '_' ||
                    LPAD(CAST(GREATEST(o.ball, 0) AS VARCHAR), 2, '0')
                ELSE
                    o.match_id || '_' || COALESCE(o.batting_team, 'UNK') || '_' ||
                    CAST(o.innings AS VARCHAR) || '_' ||
                    LPAD(CAST(GREATEST(o.over, 0) AS VARCHAR), 3, '0') || '_' ||
                    LPAD(CAST(GREATEST(o.ball, 0) AS VARCHAR), 2, '0') || '_' || CAST(o.dup_slot AS VARCHAR)
            END AS delivery_id,
            o.match_id,
            m.season,
            m.match_type,
            m.match_date,
            m.venue,
            m.city,
            m.gender,
            o.batting_team,
            o.bowling_team,
            o.innings,
            o.over,
            o.ball,
            CAST(o.over AS DOUBLE) + CAST(o.ball AS DOUBLE) / 10.0 AS over_ball,
            o.batter_id,
            o.bowler_id,
            o.non_striker_id,
            o.runs_batter,
            o.runs_extras,
            o.runs_total,
            o.is_boundary,
            o.is_four,
            o.is_six,
            o.wides,
            o.noballs,
            o.byes,
            o.legbyes,
            o.penalty,
            o.is_wicket,
            o.wicket_kind,
            o.player_out_id,
            o.fielder1_id,
            CAST(NULL AS VARCHAR) AS fielder2_id,
            FALSE AS fielder1_is_sub,
            FALSE AS fielder2_is_sub,
            o.total_runs,
            o.wickets_fallen,
            CAST((o.prev_noballs > 0 AND m.match_type IN ('T20', 'IT20', 'ODI', 'ODM')) AS BOOLEAN) AS is_free_hit,
            -- Tier 2 Hawkeye enrichment (NULL where match has no Hawkeye)
            hw.wagon_x,
            hw.wagon_y,
            hw.wagon_zone,
            hw.pitch_line,
            hw.pitch_length,
            hw.shot_type,
            hw.shot_control,
            hw.predicted_score,
            hw.win_probability
        FROM ordered o
        JOIN cricinfo_unified.matches m ON m.match_id = o.match_id
        LEFT JOIN hawkeye_balls hw
          ON hw.match_id = o.match_id
         AND hw.innings = o.innings
         AND hw.over_number = o.over_number
         AND hw.ball = o.ball
    """)

    # 7. Materialize `cricinfo_unified.players` (native ESPN player IDs + summary styles)
    sp_path = espn_dir / "espn_players.parquet"
    if sp_path.exists():
        con.execute(f"CREATE TEMP TABLE espn_sum_players AS SELECT * FROM read_parquet('{sp_path.as_posix()}')")
    else:
        con.execute("CREATE TEMP TABLE espn_sum_players (player_id VARCHAR, full_name VARCHAR, display_name VARCHAR, short_name VARCHAR, batting_style VARCHAR, bowling_style VARCHAR, country_team VARCHAR)")

    con.execute("""
        CREATE TABLE cricinfo_unified.players AS
        WITH from_balls AS (
            SELECT batter_id AS player_id, ANY_VALUE(batter_name) AS ball_name, ANY_VALUE(batting_team) AS ball_team
            FROM raw_espn_balls WHERE batter_id IS NOT NULL GROUP BY 1
            UNION ALL
            SELECT bowler_id AS player_id, ANY_VALUE(bowler_name) AS ball_name, ANY_VALUE(bowling_team) AS ball_team
            FROM raw_espn_balls WHERE bowler_id IS NOT NULL GROUP BY 1
        ),
        dedup_b AS (
            SELECT player_id, ANY_VALUE(ball_name) AS ball_name, ANY_VALUE(ball_team) AS ball_team
            FROM from_balls GROUP BY 1
        ),
        intl_team_counts AS (
            SELECT player_id, REGEXP_REPLACE(team_name, ' Women$', '') AS intl_country, COUNT(*) AS n_balls
            FROM (
                SELECT d.batter_id AS player_id, d.batting_team AS team_name
                FROM cricinfo_unified.deliveries d
                JOIN cricinfo_unified.matches m ON m.match_id = d.match_id
                WHERE m.team_type = 'international'
                  AND d.batter_id IS NOT NULL AND d.batting_team IS NOT NULL
                UNION ALL
                SELECT d.bowler_id AS player_id, d.bowling_team AS team_name
                FROM cricinfo_unified.deliveries d
                JOIN cricinfo_unified.matches m ON m.match_id = d.match_id
                WHERE m.team_type = 'international'
                  AND d.bowler_id IS NOT NULL AND d.bowling_team IS NOT NULL
            ) t
            GROUP BY 1, 2
        ),
        best_intl AS (
            SELECT player_id, intl_country
            FROM (
                SELECT player_id, intl_country,
                       ROW_NUMBER() OVER (PARTITION BY player_id ORDER BY n_balls DESC, intl_country ASC) AS rn
                FROM intl_team_counts
            ) WHERE rn = 1
        )
        SELECT
            COALESCE(sp.player_id, db.player_id) AS player_id,
            COALESCE(sp.display_name, sp.full_name, db.ball_name) AS player_name,
            COALESCE(sp.full_name, db.ball_name) AS full_name,
            COALESCE(bi.intl_country, sp.country_team, db.ball_team) AS country,
            sp.batting_style,
            sp.bowling_style
        FROM dedup_b db
        FULL OUTER JOIN espn_sum_players sp ON sp.player_id = db.player_id
        LEFT JOIN best_intl bi ON bi.player_id = COALESCE(sp.player_id, db.player_id)
        WHERE COALESCE(sp.player_id, db.player_id) IS NOT NULL
    """)

    # 8. Materialize `cricinfo_unified.squads` (if espn_squads.parquet exists)
    sq_path = espn_dir / "espn_squads.parquet"
    if sq_path.exists():
        con.execute(f"CREATE TABLE cricinfo_unified.squads AS SELECT * FROM read_parquet('{sq_path.as_posix()}')")
    else:
        con.execute("CREATE TABLE cricinfo_unified.squads (match_id VARCHAR, team_id VARCHAR, team_name VARCHAR, player_id VARCHAR, player_name VARCHAR, short_name VARCHAR, is_captain BOOLEAN, is_keeper BOOLEAN, is_starter BOOLEAN, batting_order_hint INTEGER)")

    # 8b. Backfill dismissal fielder1_id / fielder2_id / is_sub from dismissal_text + Playing XIs
    _backfill_dismissal_fielders(con, espn_dir)

    # 9. Automated Integrity Assertions (real verification!)
    print("\n================ UNIFIED CRICINFO INTEGRITY AUDIT ================")
    m_cnt, m_null_dt, m_hw = con.execute("""
        SELECT COUNT(*), SUM(CASE WHEN match_date IS NULL THEN 1 ELSE 0 END),
               SUM(CASE WHEN has_hawkeye THEN 1 ELSE 0 END)
        FROM cricinfo_unified.matches
    """).fetchone()
    d_cnt, d_uniq, d_hw = con.execute("""
        SELECT COUNT(*), COUNT(DISTINCT delivery_id),
               SUM(CASE WHEN wagon_x IS NOT NULL OR pitch_line IS NOT NULL THEN 1 ELSE 0 END)
        FROM cricinfo_unified.deliveries
    """).fetchone()
    p_cnt, p_null_nm = con.execute("""
        SELECT COUNT(*), SUM(CASE WHEN player_name IS NULL OR player_name = '' THEN 1 ELSE 0 END)
        FROM cricinfo_unified.players
    """).fetchone()
    print(f"Matches:    {m_cnt:>8,} (null match_date={m_null_dt:,}, with Hawkeye={m_hw:,})")
    print(f"Deliveries: {d_cnt:>8,} (unique delivery_id={d_uniq:,}, with Hawkeye coords={d_hw:,})")
    print(f"Players:    {p_cnt:>8,} (unnamed={p_null_nm:,})")
    assert d_cnt == d_uniq, f"Duplicate delivery_id found: {d_cnt} != {d_uniq}!"

    print("\nBreakdown by match_type & gender:")
    for r in con.execute("""
        SELECT match_type, gender, COUNT(*) AS matches, SUM(n_balls) AS balls,
               SUM(CASE WHEN has_hawkeye THEN 1 ELSE 0 END) AS hw_matches,
               MIN(match_date) AS d_min, MAX(match_date) AS d_max
        FROM cricinfo_unified.matches
        GROUP BY 1, 2 ORDER BY 1, 2
    """).fetchall():
        print(f"  {r[0]:<5} {r[1]:<7} matches={r[2]:>6,}  balls={r[3]:>9,}  hawkeye={r[4]:>5,}  span={r[5]}..{r[6]}")

    con.close()
    print(f"\nMaterialized cleanly to {target_db} in {time.time() - t0:.1f}s.")


def main():
    ap = argparse.ArgumentParser(description="Build & verify unified Cricinfo-only corpus")
    ap.add_argument("--espn-dir", default="espn_playbyplay/combined", help="Directory containing espn_balls_*.parquet")
    ap.add_argument("--duckdb", default="bouncer.duckdb", help="Path to existing bouncer.duckdb (read-only)")
    ap.add_argument("--verify-parity", action="store_true", help="Run parity audit against cricsheet.*")
    ap.add_argument("--materialize-db", default=None, help="Output DuckDB path to materialize cricinfo_unified.* tables")
    ap.add_argument("--hawkeye-dir", default=None, help="Optional dir of fresh cricinfo_balls_*.parquet bundles for Tier-2 Hawkeye join")
    args = ap.parse_args()

    espn_dir = Path(args.espn_dir)
    src_db = Path(args.duckdb) if args.duckdb else None
    hw_dir = Path(args.hawkeye_dir) if args.hawkeye_dir else None
    if args.verify_parity:
        verify_parity(espn_dir, src_db)
    if args.materialize_db:
        materialize_unified(espn_dir, src_db, Path(args.materialize_db), hawkeye_dir=hw_dir)


if __name__ == "__main__":
    main()
