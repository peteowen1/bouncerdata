#!/usr/bin/env python3
"""Build per-player Hawkeye visual profiles & interactive Line x Length Pitchmaps.

Produces SNAPPY-compressed, player_id-sorted `player-hawkeye.parquet` (128-row
groups for fast hyparquet filter pushdown in browser) keyed by canonical ESPN
numeric `player_id` matching `player-ratings-v3.parquet` and `hawkeye-skill.parquet`.

Each row contains:
  - player_id: ESPN numeric ID (VARCHAR)
  - bat_balls, bat_pitch_balls, bat_ctrl_pct, bat_att_pct
  - bowl_balls, bowl_pitch_balls, bowl_fs_pct
  - wagon_json: career 8-sector wagon wheel {"1": [balls, runs, fours, sixes], ...}
  - shots_json: top 8 batting shot types [{"s": ..., "b": ..., "r": ..., "fs": ...}, ...]
  - pitch_json: career bowling pitch map {"LEN|LINE": [balls, runs, wkts]} (legacy compat)
  - bowl_pitch_fmt_json: per-format ("ALL","TEST","ODI","T20") bowling length x line cells
      {"ALL": {"GOOD_LENGTH|OUTSIDE_OFFSTUMP": [b, runs, wkts, fours, sixes, false_shots, ctrl_b]}}
  - bat_pitch_fmt_json: per-format ("ALL","TEST","ODI","T20") batting length x line cells
      (same 7-int cell tuple on legal non-wide balls faced)

Usage:
  # Local (against bouncer.duckdb or unified_cricinfo.duckdb)
  python scripts/build_hawkeye_pitchmaps.py \
      --unified-db bouncer.duckdb \
      --out blog/player-hawkeye.parquet

  # CI (against cricinfo_balls_*.parquet + espn_balls_*.parquet)
  python scripts/build_hawkeye_pitchmaps.py \
      --unified-db "" \
      --hawkeye-dir espn_playbyplay/hawkeye_bundles \
      --espn-dir espn_playbyplay/combined \
      --out blog/player-hawkeye.parquet
"""

from __future__ import annotations

import argparse
import json
import time
from collections import defaultdict
from pathlib import Path

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

HAWKEYE_ESPN_BUCKETS = [
    ("t20_club_male",   "T20"),
    ("t20i_male",       "T20"),
    ("t20_club_female", "T20"),
    ("t20i_female",     "T20"),
    ("odi_male",        "ODI"),
    ("odi_female",      "ODI"),
    ("test_male",       "TEST"),
    ("test_female",     "TEST"),
]

VALID_LENGTHS = {
    "SHORT",
    "SHORT_OF_A_GOOD_LENGTH",
    "GOOD_LENGTH",
    "FULL",
    "YORKER",
    "FULL_TOSS",
}

VALID_LINES = {
    "WIDE_OUTSIDE_OFFSTUMP",
    "OUTSIDE_OFFSTUMP",
    "ON_THE_STUMPS",
    "DOWN_LEG",
    "WIDE_DOWN_LEG",
}

DEFENSIVE_SHOTS = {
    "DEFENDED",
    "LEFT_ALONE",
    "FORWARD_DEFENCE",
    "BACKWARD_DEFENCE",
    "NO_SHOT",
    "PUSH",
    "PADDED_AWAY",
}

NON_BOWLER_WKTS = {
    "run out",
    "retired out",
    "retired hurt",
    "retired not out",
    "obstructing the field",
    "timed out",
    "handled the ball",
}


def _norm_fmt(match_type: str | None) -> str:
    if not match_type:
        return "OTHER"
    m = str(match_type).strip().upper()
    if m in ("T20", "IT20", "T20I"):
        return "T20"
    if m in ("ODI", "ODM"):
        return "ODI"
    if m in ("TEST", "MDM"):
        return "TEST"
    return "OTHER"


def _load_from_duckdb(db_path: Path, oof_path: Path | None = None) -> duckdb.DuckDBPyConnection:
    """Attach source DuckDB read-only and expose a normalized `_hk_balls` temp table."""
    con = duckdb.connect()
    con.execute(f"ATTACH '{db_path.as_posix()}' AS src (READ_ONLY)")
    if oof_path is not None and oof_path.exists():
        con.execute(f"""
            CREATE TEMP TABLE _oof AS
            SELECT CAST(delivery_id AS VARCHAR) AS delivery_id,
                   xRuns_phys::DOUBLE AS x_runs_bowl,
                   xRuns_bat_phys::DOUBLE AS x_runs_bat,
                   xWkt_phys::DOUBLE AS x_wkt
            FROM read_parquet('{oof_path.as_posix()}')
        """)
    else:
        con.execute("CREATE TEMP TABLE _oof (delivery_id VARCHAR, x_runs_bowl DOUBLE, x_runs_bat DOUBLE, x_wkt DOUBLE)")
    con.execute("""
        CREATE TEMP TABLE _pstyle AS
        SELECT * EXCLUDE (rn) FROM (
            SELECT
                CAST(player_id AS VARCHAR) AS player_id,
                CASE
                    WHEN LOWER(COALESCE(batting_style, '')) LIKE '%right%' OR LOWER(TRIM(COALESCE(batting_style, ''))) = 'rhb' THEN 'RHB'
                    WHEN LOWER(COALESCE(batting_style, '')) LIKE '%left%'  OR LOWER(TRIM(COALESCE(batting_style, ''))) = 'lhb' THEN 'LHB'
                    ELSE NULL
                END AS bat_hand,
                CASE
                    WHEN LOWER(COALESCE(bowling_style, '')) LIKE '%offbreak%'
                      OR LOWER(COALESCE(bowling_style, '')) LIKE '%orthodox%'
                      OR LOWER(COALESCE(bowling_style, '')) LIKE '%legbreak%'
                      OR LOWER(COALESCE(bowling_style, '')) LIKE '%wrist-spin%'
                      OR LOWER(COALESCE(bowling_style, '')) LIKE '%spin%'
                      OR LOWER(COALESCE(bowling_style, '')) LIKE '%slow%'
                      OR LOWER(TRIM(COALESCE(bowling_style, ''))) IN ('ob','sla','lb','lbg','lws','rs','ls','rab')
                      THEN 'SPIN'
                    WHEN LOWER(COALESCE(bowling_style, '')) LIKE '%fast%'
                      OR LOWER(COALESCE(bowling_style, '')) LIKE '%medium%'
                      OR LOWER(TRIM(COALESCE(bowling_style, ''))) IN ('rm','rmf','rfm','rf','lfm','lm','lmf','lf','rsm','lsm')
                      THEN 'PACE'
                    ELSE NULL
                END AS bowl_cat,
                ROW_NUMBER() OVER (PARTITION BY CAST(player_id AS VARCHAR) ORDER BY LENGTH(COALESCE(full_name, '')) DESC) AS rn
            FROM src.cricinfo_unified.players
            WHERE player_id IS NOT NULL
        ) WHERE rn = 1
    """)
    con.execute("""
        CREATE TEMP TABLE _hk_balls AS
        SELECT
            CAST(d.batter_id AS VARCHAR) AS batter_id,
            CAST(d.bowler_id AS VARCHAR) AS bowler_id,
            CASE
                WHEN UPPER(COALESCE(d.match_type, '')) IN ('T20', 'IT20', 'T20I') THEN 'T20'
                WHEN UPPER(COALESCE(d.match_type, '')) IN ('ODI', 'ODM') THEN 'ODI'
                WHEN UPPER(COALESCE(d.match_type, '')) IN ('TEST', 'MDM') THEN 'TEST'
                ELSE 'OTHER'
            END AS fmt,
            COALESCE(d.runs_batter, 0)::INTEGER AS runs_batter,
            COALESCE(d.runs_total, 0)::INTEGER AS runs_total,
            COALESCE(d.wides, 0)::INTEGER AS wides,
            COALESCE(d.is_four, FALSE)::BOOLEAN AS is_four,
            COALESCE(d.is_six, FALSE)::BOOLEAN AS is_six,
            COALESCE(d.is_wicket, FALSE)::BOOLEAN AS is_wicket,
            LOWER(COALESCE(d.wicket_kind, '')) AS wicket_kind,
            TRY_CAST(d.wagon_zone AS INTEGER) AS wagon_zone,
            UPPER(TRIM(CAST(d.pitch_line AS VARCHAR))) AS pitch_line,
            UPPER(TRIM(CAST(d.pitch_length AS VARCHAR))) AS pitch_length,
            UPPER(TRIM(CAST(d.shot_type AS VARCHAR))) AS shot_type,
            TRY_CAST(d.shot_control AS INTEGER) AS shot_control,
            pt.bat_hand AS batter_hand,
            pb.bowl_cat AS bowler_cat,
            r.raa::DOUBLE AS raa,
            o.x_runs_bowl,
            o.x_runs_bat,
            o.x_wkt
        FROM src.cricinfo_unified.deliveries d
        LEFT JOIN src.main.cricsheet_ball_raa r ON r.delivery_id = d.delivery_id
        LEFT JOIN _oof o ON o.delivery_id = CAST(d.delivery_id AS VARCHAR)
        LEFT JOIN _pstyle pt ON pt.player_id = CAST(d.batter_id AS VARCHAR)
        LEFT JOIN _pstyle pb ON pb.player_id = CAST(d.bowler_id AS VARCHAR)
        WHERE (d.pitch_line IS NOT NULL AND d.pitch_length IS NOT NULL)
           OR d.wagon_zone IS NOT NULL
           OR d.shot_type IS NOT NULL
    """)
    return con


def _load_from_parquets(hawkeye_dir: Path, espn_dir: Path, oof_path: Path | None = None) -> duckdb.DuckDBPyConnection:
    """Join cricinfo_balls_*.parquet onto espn_balls_*.parquet for canonical ESPN player IDs."""
    hw_files = sorted(hawkeye_dir.glob("cricinfo_balls_*.parquet"))
    if not hw_files:
        raise FileNotFoundError(f"No cricinfo_balls_*.parquet found in {hawkeye_dir}")

    espn_files = [
        (fg, fmt, espn_dir / f"espn_balls_{fg}.parquet")
        for fg, fmt in HAWKEYE_ESPN_BUCKETS
        if (espn_dir / f"espn_balls_{fg}.parquet").exists()
    ]
    if not espn_files:
        raise FileNotFoundError(f"No espn_balls_*.parquet found in {espn_dir}")

    con = duckdb.connect()
    hw_glob = (hawkeye_dir / "cricinfo_balls_*.parquet").as_posix()
    con.execute(f"""
        CREATE TEMP TABLE _hw AS
        SELECT * EXCLUDE (rn) FROM (
            SELECT
                CAST(match_id AS VARCHAR) AS match_id,
                CAST(innings_number AS INTEGER) AS innings,
                CAST(over_number AS INTEGER) AS over_number,
                CAST(ball_number AS INTEGER) AS ball,
                TRY_CAST(wagon_zone AS INTEGER) AS wagon_zone,
                UPPER(TRIM(CAST(pitch_line AS VARCHAR))) AS pitch_line,
                UPPER(TRIM(CAST(pitch_length AS VARCHAR))) AS pitch_length,
                UPPER(TRIM(CAST(shot_type AS VARCHAR))) AS shot_type,
                TRY_CAST(shot_control AS INTEGER) AS shot_control,
                ROW_NUMBER() OVER (
                    PARTITION BY CAST(match_id AS VARCHAR), CAST(innings_number AS INTEGER),
                                 CAST(over_number AS INTEGER), CAST(ball_number AS INTEGER)
                    ORDER BY (CASE WHEN pitch_line IS NOT NULL AND pitch_length IS NOT NULL THEN 0 ELSE 1 END),
                             (CASE WHEN wagon_x IS NOT NULL THEN 0 ELSE 1 END),
                             CAST(id AS VARCHAR)
                ) AS rn
            FROM read_parquet('{hw_glob}', union_by_name=true)
            WHERE (pitch_line IS NOT NULL AND pitch_length IS NOT NULL)
               OR wagon_zone IS NOT NULL
               OR shot_type IS NOT NULL
        ) WHERE rn = 1
    """)

    sels = []
    for fg, fmt, bp in espn_files:
        cols = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{bp.as_posix()}')").fetchall()}
        four_e = "COALESCE(b.is_four, FALSE)::BOOLEAN" if "is_four" in cols else "(COALESCE(b.batsman_runs, 0) = 4)"
        six_e = "COALESCE(b.is_six, FALSE)::BOOLEAN" if "is_six" in cols else "(COALESCE(b.batsman_runs, 0) = 6)"
        sels.append(f"""
            SELECT
                CAST(b.match_id AS VARCHAR) AS match_id,
                CAST(b.innings_number AS INTEGER) AS innings,
                CAST(b.over_number AS INTEGER) AS over_number,
                CAST(b.ball_number AS INTEGER) AS ball,
                CAST(b.batsman_player_id AS VARCHAR) AS batter_id,
                CAST(b.bowler_player_id AS VARCHAR) AS bowler_id,
                '{fmt}' AS fmt,
                COALESCE(b.batsman_runs, 0)::INTEGER AS runs_batter,
                COALESCE(b.total_runs, 0)::INTEGER AS runs_total,
                COALESCE(b.wides, 0)::INTEGER AS wides,
                {four_e} AS is_four,
                {six_e} AS is_six,
                COALESCE(b.is_wicket, FALSE)::BOOLEAN AS is_wicket,
                LOWER(COALESCE(CAST(b.dismissal_type AS VARCHAR), '')) AS wicket_kind,
                hw.wagon_zone,
                hw.pitch_line,
                hw.pitch_length,
                hw.shot_type,
                hw.shot_control
            FROM read_parquet('{bp.as_posix()}') b
            INNER JOIN _hw hw
              ON hw.match_id = CAST(b.match_id AS VARCHAR)
             AND hw.innings = CAST(b.innings_number AS INTEGER)
             AND hw.over_number = CAST(b.over_number AS INTEGER)
             AND hw.ball = CAST(b.ball_number AS INTEGER)
        """)

    con.execute("CREATE TEMP TABLE _joined AS " + "\nUNION ALL\n".join(sels))
    ep_path = espn_dir / "espn_players.parquet"
    if ep_path.exists():
        ep_cols = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{ep_path.as_posix()}')").fetchall()}
        bs_e = "CAST(batting_style AS VARCHAR)" if "batting_style" in ep_cols else "CAST(NULL AS VARCHAR)"
        ws_e = "CAST(bowling_style AS VARCHAR)" if "bowling_style" in ep_cols else "CAST(NULL AS VARCHAR)"
        con.execute(f"""
            CREATE TEMP TABLE _pstyle AS
            SELECT * EXCLUDE (rn) FROM (
                SELECT
                    CAST(player_id AS VARCHAR) AS player_id,
                    CASE
                        WHEN LOWER(COALESCE({bs_e}, '')) LIKE '%right%' OR LOWER(TRIM(COALESCE({bs_e}, ''))) = 'rhb' THEN 'RHB'
                        WHEN LOWER(COALESCE({bs_e}, '')) LIKE '%left%'  OR LOWER(TRIM(COALESCE({bs_e}, ''))) = 'lhb' THEN 'LHB'
                        ELSE NULL
                    END AS bat_hand,
                    CASE
                        WHEN LOWER(COALESCE({ws_e}, '')) LIKE '%offbreak%'
                          OR LOWER(COALESCE({ws_e}, '')) LIKE '%orthodox%'
                          OR LOWER(COALESCE({ws_e}, '')) LIKE '%legbreak%'
                          OR LOWER(COALESCE({ws_e}, '')) LIKE '%wrist-spin%'
                          OR LOWER(COALESCE({ws_e}, '')) LIKE '%spin%'
                          OR LOWER(COALESCE({ws_e}, '')) LIKE '%slow%'
                          OR LOWER(TRIM(COALESCE({ws_e}, ''))) IN ('ob','sla','lb','lbg','lws','rs','ls','rab')
                          THEN 'SPIN'
                        WHEN LOWER(COALESCE({ws_e}, '')) LIKE '%fast%'
                          OR LOWER(COALESCE({ws_e}, '')) LIKE '%medium%'
                          OR LOWER(TRIM(COALESCE({ws_e}, ''))) IN ('rm','rmf','rfm','rf','lfm','lm','lmf','lf','rsm','lsm')
                          THEN 'PACE'
                        ELSE NULL
                    END AS bowl_cat,
                    ROW_NUMBER() OVER (PARTITION BY CAST(player_id AS VARCHAR) ORDER BY LENGTH(COALESCE({ws_e}, '')) DESC) AS rn
                FROM read_parquet('{ep_path.as_posix()}')
                WHERE player_id IS NOT NULL
            ) WHERE rn = 1
        """)
    else:
        con.execute("CREATE TEMP TABLE _pstyle (player_id VARCHAR, bat_hand VARCHAR, bowl_cat VARCHAR)")

    if oof_path is not None and oof_path.exists():
        con.execute(f"""
            CREATE TEMP TABLE _oof_p AS
            SELECT * EXCLUDE (rn) FROM (
                SELECT CAST(match_id AS VARCHAR) AS match_id,
                       CAST(innings AS INTEGER) AS innings,
                       CAST(over_num AS INTEGER) AS over_number,
                       CAST(ball AS INTEGER) AS ball,
                       xRuns_phys::DOUBLE AS x_runs_bowl,
                       xRuns_bat_phys::DOUBLE AS x_runs_bat,
                       xWkt_phys::DOUBLE AS x_wkt,
                       ROW_NUMBER() OVER (PARTITION BY CAST(match_id AS VARCHAR), CAST(innings AS INTEGER), CAST(over_num AS INTEGER), CAST(ball AS INTEGER) ORDER BY delivery_id) AS rn
                FROM read_parquet('{oof_path.as_posix()}')
            ) WHERE rn = 1
        """)
    else:
        con.execute("CREATE TEMP TABLE _oof_p (match_id VARCHAR, innings INTEGER, over_number INTEGER, ball INTEGER, x_runs_bowl DOUBLE, x_runs_bat DOUBLE, x_wkt DOUBLE)")

    con.execute("""
        CREATE TEMP TABLE _hk_balls AS
        SELECT d.* EXCLUDE (rn, match_id, innings, over_number, ball),
               pt.bat_hand AS batter_hand,
               pb.bowl_cat AS bowler_cat,
               CAST(NULL AS DOUBLE) AS raa,
               o.x_runs_bowl,
               o.x_runs_bat,
               o.x_wkt
        FROM (
            SELECT *,
                   ROW_NUMBER() OVER (
                       PARTITION BY match_id, innings, over_number, ball
                       ORDER BY CASE WHEN fmt = 'TEST' THEN 0 WHEN fmt = 'ODI' THEN 1 ELSE 2 END
                   ) AS rn
            FROM _joined
        ) d
        LEFT JOIN _oof_p o
          ON o.match_id = d.match_id
         AND o.innings = d.innings
         AND o.over_number = d.over_number
         AND o.ball = d.ball
        LEFT JOIN _pstyle pt ON pt.player_id = d.batter_id
        LEFT JOIN _pstyle pb ON pb.player_id = d.bowler_id
        WHERE d.rn = 1
    """)
    return con


def build_profiles(con: duckdb.DuckDBPyConnection, min_balls: int = 15) -> pd.DataFrame:
    """Aggregate batting & bowling Hawkeye spatial profiles and pitchmaps."""
    # 1. Batting summary stats (incl. career RAA/100b baseline)
    bat_sum = con.execute("""
        SELECT
            batter_id AS player_id,
            COUNT(*) FILTER (WHERE wides = 0)::INTEGER AS bat_balls,
            COUNT(*) FILTER (WHERE wides = 0 AND pitch_line IN ('WIDE_OUTSIDE_OFFSTUMP','OUTSIDE_OFFSTUMP','ON_THE_STUMPS','DOWN_LEG','WIDE_DOWN_LEG')
                               AND pitch_length IN ('SHORT','SHORT_OF_A_GOOD_LENGTH','GOOD_LENGTH','FULL','YORKER','FULL_TOSS'))::INTEGER AS bat_pitch_balls,
            COUNT(*) FILTER (WHERE wides = 0 AND shot_control IN (1, 2))::INTEGER AS bat_ctrl_n,
            COUNT(*) FILTER (WHERE wides = 0 AND shot_control = 1)::INTEGER AS bat_ctrl_ok,
            COUNT(*) FILTER (WHERE wides = 0 AND shot_type IS NOT NULL AND shot_type <> '')::INTEGER AS bat_shot_n,
            COUNT(*) FILTER (WHERE wides = 0 AND shot_type IS NOT NULL AND shot_type <> ''
                               AND shot_type NOT IN ('DEFENDED','LEFT_ALONE','FORWARD_DEFENCE','BACKWARD_DEFENCE','NO_SHOT','PUSH','PADDED_AWAY'))::INTEGER AS bat_att_n,
            COUNT(*) FILTER (WHERE wides = 0 AND raa IS NOT NULL)::INTEGER AS bat_raa_n,
            SUM(raa) FILTER (WHERE wides = 0 AND raa IS NOT NULL)::DOUBLE AS bat_raa_sum
        FROM _hk_balls
        WHERE batter_id IS NOT NULL AND batter_id <> ''
        GROUP BY 1
    """).df()

    # 2. Bowling summary stats (incl. career RAA/100b baseline; bowler RAA = -raa)
    bowl_sum = con.execute("""
        SELECT
            bowler_id AS player_id,
            COUNT(*)::INTEGER AS bowl_balls,
            COUNT(*) FILTER (WHERE pitch_line IN ('WIDE_OUTSIDE_OFFSTUMP','OUTSIDE_OFFSTUMP','ON_THE_STUMPS','DOWN_LEG','WIDE_DOWN_LEG')
                               AND pitch_length IN ('SHORT','SHORT_OF_A_GOOD_LENGTH','GOOD_LENGTH','FULL','YORKER','FULL_TOSS'))::INTEGER AS bowl_pitch_balls,
            COUNT(*) FILTER (WHERE wides = 0 AND shot_control IN (1, 2))::INTEGER AS bowl_ctrl_n,
            COUNT(*) FILTER (WHERE wides = 0 AND shot_control = 2)::INTEGER AS bowl_fs_n,
            COUNT(*) FILTER (WHERE raa IS NOT NULL)::INTEGER AS bowl_raa_n,
            SUM(-raa) FILTER (WHERE raa IS NOT NULL)::DOUBLE AS bowl_raa_sum
        FROM _hk_balls
        WHERE bowler_id IS NOT NULL AND bowler_id <> ''
        GROUP BY 1
    """).df()

    # 3. Wagon wheel (batting, 8 zones 1..8)
    wagon_rows = con.execute("""
        SELECT
            batter_id AS player_id,
            wagon_zone,
            COUNT(*)::INTEGER AS b,
            SUM(runs_batter)::INTEGER AS r,
            COUNT(*) FILTER (WHERE is_four)::INTEGER AS f4,
            COUNT(*) FILTER (WHERE is_six)::INTEGER AS s6
        FROM _hk_balls
        WHERE batter_id IS NOT NULL AND batter_id <> ''
          AND wides = 0
          AND wagon_zone BETWEEN 1 AND 8
        GROUP BY 1, 2
    """).fetchall()
    wagon_map: dict[str, dict[str, list[int]]] = defaultdict(dict)
    for pid, z, b, r, f4, s6 in wagon_rows:
        wagon_map[pid][str(int(z))] = [int(b), int(r), int(f4), int(s6)]

    # 4. Top 10 shot types per batter (with wickets, false shots, and RAA/100b)
    shot_rows = con.execute("""
        WITH agg AS (
            SELECT
                batter_id AS player_id,
                shot_type,
                COUNT(*)::INTEGER AS b,
                SUM(runs_batter)::INTEGER AS r,
                COUNT(*) FILTER (WHERE is_wicket AND wicket_kind NOT IN ('run out','retired out','retired hurt','retired not out','obstructing the field','timed out','handled the ball'))::INTEGER AS w,
                COUNT(*) FILTER (WHERE shot_control = 2)::INTEGER AS fs,
                COUNT(*) FILTER (WHERE shot_control IN (1, 2))::INTEGER AS cn,
                COUNT(*) FILTER (WHERE raa IS NOT NULL)::INTEGER AS rn,
                SUM(raa) FILTER (WHERE raa IS NOT NULL)::DOUBLE AS rsum,
                ROW_NUMBER() OVER (PARTITION BY batter_id ORDER BY COUNT(*) DESC, shot_type ASC) AS rk
            FROM _hk_balls
            WHERE batter_id IS NOT NULL AND batter_id <> ''
              AND wides = 0
              AND shot_type IS NOT NULL AND shot_type <> ''
            GROUP BY 1, 2
        )
        SELECT player_id, shot_type, b, r, w, fs, cn, rn, rsum
        FROM agg
        WHERE rk <= 10
        ORDER BY player_id, rk
    """).fetchall()
    shot_map: dict[str, list[dict]] = defaultdict(list)
    for pid, st, b, r, w, fs, cn, rn, rsum in shot_rows:
        raa100 = round(100.0 * rsum / rn, 1) if (rn and rn > 0 and rsum is not None) else None
        shot_map[pid].append({
            "s": st, "b": int(b), "r": int(r), "w": int(w),
            "fs": int(fs), "cn": int(cn), "raa": raa100,
        })

    # 4b. Conditional Shot Type x Ball Zone (top 6 shots per length|line zone, >= 5 balls in zone)
    zshot_rows = con.execute("""
        WITH agg AS (
            SELECT
                batter_id AS player_id,
                pitch_length || '|' || pitch_line AS zone_key,
                shot_type,
                COUNT(*)::INTEGER AS b,
                SUM(runs_batter)::INTEGER AS r,
                COUNT(*) FILTER (WHERE is_wicket AND wicket_kind NOT IN ('run out','retired out','retired hurt','retired not out','obstructing the field','timed out','handled the ball'))::INTEGER AS w,
                COUNT(*) FILTER (WHERE shot_control = 2)::INTEGER AS fs,
                COUNT(*) FILTER (WHERE shot_control IN (1, 2))::INTEGER AS cn,
                COUNT(*) FILTER (WHERE raa IS NOT NULL)::INTEGER AS rn,
                SUM(raa) FILTER (WHERE raa IS NOT NULL)::DOUBLE AS rsum,
                ROW_NUMBER() OVER (PARTITION BY batter_id, pitch_length, pitch_line ORDER BY COUNT(*) DESC, shot_type ASC) AS rk
            FROM _hk_balls
            WHERE batter_id IS NOT NULL AND batter_id <> ''
              AND wides = 0
              AND shot_type IS NOT NULL AND shot_type <> ''
              AND pitch_length IN ('SHORT','SHORT_OF_A_GOOD_LENGTH','GOOD_LENGTH','FULL','YORKER','FULL_TOSS')
              AND pitch_line IN ('WIDE_OUTSIDE_OFFSTUMP','OUTSIDE_OFFSTUMP','ON_THE_STUMPS','DOWN_LEG','WIDE_DOWN_LEG')
            GROUP BY 1, 2, 3, pitch_length, pitch_line
        )
        SELECT player_id, zone_key, shot_type, b, r, w, fs, cn, rn, rsum
        FROM agg
        WHERE rk <= 6
        ORDER BY player_id, zone_key, rk
    """).fetchall()
    zshot_map: dict[str, dict[str, list[dict]]] = defaultdict(lambda: defaultdict(list))
    for pid, zk, st, b, r, w, fs, cn, rn, rsum in zshot_rows:
        raa100 = round(100.0 * rsum / rn, 1) if (rn and rn > 0 and rsum is not None) else None
        zshot_map[pid][zk].append({
            "s": st, "b": int(b), "r": int(r), "w": int(w),
            "fs": int(fs), "cn": int(cn), "raa": raa100,
        })

    # 5. Bowling length x line pitchmap by format (12-val tuple: [b, r, w, f4, s6, fs, cn, raa_x100, raa_n, xr_x10, xw_x100, x_n])
    bowl_pitch_rows = con.execute("""
        SELECT
            bowler_id AS player_id,
            fmt,
            pitch_length,
            pitch_line,
            COUNT(*)::INTEGER AS b,
            SUM(runs_total)::INTEGER AS r,
            COUNT(*) FILTER (WHERE is_wicket AND wicket_kind NOT IN ('run out','retired out','retired hurt','retired not out','obstructing the field','timed out','handled the ball'))::INTEGER AS w,
            COUNT(*) FILTER (WHERE is_four)::INTEGER AS f4,
            COUNT(*) FILTER (WHERE is_six)::INTEGER AS s6,
            COUNT(*) FILTER (WHERE wides = 0 AND shot_control = 2)::INTEGER AS fs,
            COUNT(*) FILTER (WHERE wides = 0 AND shot_control IN (1, 2))::INTEGER AS cn,
            COALESCE(ROUND(100.0 * SUM(-raa) FILTER (WHERE raa IS NOT NULL))::INTEGER, 0) AS raa_x100,
            COUNT(*) FILTER (WHERE raa IS NOT NULL)::INTEGER AS raa_n,
            COALESCE(ROUND(10.0 * SUM(x_runs_bowl) FILTER (WHERE x_runs_bowl IS NOT NULL))::INTEGER, 0) AS xr_x10,
            COALESCE(ROUND(100.0 * SUM(x_wkt) FILTER (WHERE x_wkt IS NOT NULL))::INTEGER, 0) AS xw_x100,
            COUNT(*) FILTER (WHERE x_runs_bowl IS NOT NULL)::INTEGER AS x_n
        FROM _hk_balls
        WHERE bowler_id IS NOT NULL AND bowler_id <> ''
          AND pitch_length IN ('SHORT','SHORT_OF_A_GOOD_LENGTH','GOOD_LENGTH','FULL','YORKER','FULL_TOSS')
          AND pitch_line IN ('WIDE_OUTSIDE_OFFSTUMP','OUTSIDE_OFFSTUMP','ON_THE_STUMPS','DOWN_LEG','WIDE_DOWN_LEG')
        GROUP BY 1, 2, 3, 4
    """).fetchall()
    bowl_fmt_map: dict[str, dict[str, dict[str, list[int]]]] = defaultdict(lambda: defaultdict(dict))
    bowl_all_map: dict[str, dict[str, list[int]]] = defaultdict(dict)
    bowl_legacy_map: dict[str, dict[str, list[int]]] = defaultdict(dict)
    for pid, fmt, plen, plin, b, r, w, f4, s6, fs, cn, rx, rn, xrx, xwx, xn in bowl_pitch_rows:
        key = f"{plen}|{plin}"
        tup = [int(b), int(r), int(w), int(f4), int(s6), int(fs), int(cn), int(rx), int(rn), int(xrx), int(xwx), int(xn)]
        if fmt in ("TEST", "ODI", "T20"):
            bowl_fmt_map[pid][fmt][key] = tup
        prev = bowl_all_map[pid].get(key)
        if prev is None:
            bowl_all_map[pid][key] = list(tup)
        else:
            for i in range(12):
                prev[i] += tup[i]
    for pid, cells in bowl_all_map.items():
        bowl_fmt_map[pid]["ALL"] = cells
        bowl_legacy_map[pid] = {k: [v[0], v[1], v[2]] for k, v in cells.items()}

    # 6. Batting length x line pitchmap by format (legal non-wide balls faced, 12-val tuple)
    bat_pitch_rows = con.execute("""
        SELECT
            batter_id AS player_id,
            fmt,
            pitch_length,
            pitch_line,
            COUNT(*)::INTEGER AS b,
            SUM(runs_batter)::INTEGER AS r,
            COUNT(*) FILTER (WHERE is_wicket AND wicket_kind NOT IN ('run out','retired out','retired hurt','retired not out','obstructing the field','timed out','handled the ball'))::INTEGER AS w,
            COUNT(*) FILTER (WHERE is_four)::INTEGER AS f4,
            COUNT(*) FILTER (WHERE is_six)::INTEGER AS s6,
            COUNT(*) FILTER (WHERE shot_control = 2)::INTEGER AS fs,
            COUNT(*) FILTER (WHERE shot_control IN (1, 2))::INTEGER AS cn,
            COALESCE(ROUND(100.0 * SUM(raa) FILTER (WHERE raa IS NOT NULL))::INTEGER, 0) AS raa_x100,
            COUNT(*) FILTER (WHERE raa IS NOT NULL)::INTEGER AS raa_n,
            COALESCE(ROUND(10.0 * SUM(x_runs_bat) FILTER (WHERE x_runs_bat IS NOT NULL))::INTEGER, 0) AS xr_x10,
            COALESCE(ROUND(100.0 * SUM(x_wkt) FILTER (WHERE x_wkt IS NOT NULL))::INTEGER, 0) AS xw_x100,
            COUNT(*) FILTER (WHERE x_runs_bat IS NOT NULL)::INTEGER AS x_n
        FROM _hk_balls
        WHERE batter_id IS NOT NULL AND batter_id <> ''
          AND wides = 0
          AND pitch_length IN ('SHORT','SHORT_OF_A_GOOD_LENGTH','GOOD_LENGTH','FULL','YORKER','FULL_TOSS')
          AND pitch_line IN ('WIDE_OUTSIDE_OFFSTUMP','OUTSIDE_OFFSTUMP','ON_THE_STUMPS','DOWN_LEG','WIDE_DOWN_LEG')
        GROUP BY 1, 2, 3, 4
    """).fetchall()
    bat_fmt_map: dict[str, dict[str, dict[str, list[int]]]] = defaultdict(lambda: defaultdict(dict))
    bat_all_map: dict[str, dict[str, list[int]]] = defaultdict(dict)
    for pid, fmt, plen, plin, b, r, w, f4, s6, fs, cn, rx, rn, xrx, xwx, xn in bat_pitch_rows:
        key = f"{plen}|{plin}"
        tup = [int(b), int(r), int(w), int(f4), int(s6), int(fs), int(cn), int(rx), int(rn), int(xrx), int(xwx), int(xn)]
        if fmt in ("TEST", "ODI", "T20"):
            bat_fmt_map[pid][fmt][key] = tup
        prev = bat_all_map[pid].get(key)
        if prev is None:
            bat_all_map[pid][key] = list(tup)
        else:
            for i in range(12):
                prev[i] += tup[i]
    for pid, cells in bat_all_map.items():
        bat_fmt_map[pid]["ALL"] = cells

    # 7. Bowling pitchmap by format x opponent batter hand (RHB / LHB)
    bowl_mu_rows = con.execute("""
        SELECT
            bowler_id AS player_id,
            fmt,
            batter_hand AS matchup,
            pitch_length,
            pitch_line,
            COUNT(*)::INTEGER AS b,
            SUM(runs_total)::INTEGER AS r,
            COUNT(*) FILTER (WHERE is_wicket AND wicket_kind NOT IN ('run out','retired out','retired hurt','retired not out','obstructing the field','timed out','handled the ball'))::INTEGER AS w,
            COUNT(*) FILTER (WHERE is_four)::INTEGER AS f4,
            COUNT(*) FILTER (WHERE is_six)::INTEGER AS s6,
            COUNT(*) FILTER (WHERE wides = 0 AND shot_control = 2)::INTEGER AS fs,
            COUNT(*) FILTER (WHERE wides = 0 AND shot_control IN (1, 2))::INTEGER AS cn,
            COALESCE(ROUND(100.0 * SUM(-raa) FILTER (WHERE raa IS NOT NULL))::INTEGER, 0) AS raa_x100,
            COUNT(*) FILTER (WHERE raa IS NOT NULL)::INTEGER AS raa_n,
            COALESCE(ROUND(10.0 * SUM(x_runs_bowl) FILTER (WHERE x_runs_bowl IS NOT NULL))::INTEGER, 0) AS xr_x10,
            COALESCE(ROUND(100.0 * SUM(x_wkt) FILTER (WHERE x_wkt IS NOT NULL))::INTEGER, 0) AS xw_x100,
            COUNT(*) FILTER (WHERE x_runs_bowl IS NOT NULL)::INTEGER AS x_n
        FROM _hk_balls
        WHERE bowler_id IS NOT NULL AND bowler_id <> ''
          AND batter_hand IN ('RHB', 'LHB')
          AND pitch_length IN ('SHORT','SHORT_OF_A_GOOD_LENGTH','GOOD_LENGTH','FULL','YORKER','FULL_TOSS')
          AND pitch_line IN ('WIDE_OUTSIDE_OFFSTUMP','OUTSIDE_OFFSTUMP','ON_THE_STUMPS','DOWN_LEG','WIDE_DOWN_LEG')
        GROUP BY 1, 2, 3, 4, 5
    """).fetchall()
    bowl_mu_map: dict[str, dict[str, dict[str, list[int]]]] = defaultdict(lambda: defaultdict(dict))
    for pid, fmt, mu, plen, plin, b, r, w, f4, s6, fs, cn, rx, rn, xrx, xwx, xn in bowl_mu_rows:
        key = f"{plen}|{plin}"
        tup = [int(b), int(r), int(w), int(f4), int(s6), int(fs), int(cn), int(rx), int(rn), int(xrx), int(xwx), int(xn)]
        if fmt in ("TEST", "ODI", "T20"):
            bowl_mu_map[pid][f"{fmt}|{mu}"][key] = tup
        all_k = f"ALL|{mu}"
        prev = bowl_mu_map[pid][all_k].get(key)
        if prev is None:
            bowl_mu_map[pid][all_k][key] = list(tup)
        else:
            for i in range(12):
                prev[i] += tup[i]

    # 8. Batting pitchmap by format x opponent bowler type (PACE / SPIN)
    bat_mu_rows = con.execute("""
        SELECT
            batter_id AS player_id,
            fmt,
            bowler_cat AS matchup,
            pitch_length,
            pitch_line,
            COUNT(*)::INTEGER AS b,
            SUM(runs_batter)::INTEGER AS r,
            COUNT(*) FILTER (WHERE is_wicket AND wicket_kind NOT IN ('run out','retired out','retired hurt','retired not out','obstructing the field','timed out','handled the ball'))::INTEGER AS w,
            COUNT(*) FILTER (WHERE is_four)::INTEGER AS f4,
            COUNT(*) FILTER (WHERE is_six)::INTEGER AS s6,
            COUNT(*) FILTER (WHERE shot_control = 2)::INTEGER AS fs,
            COUNT(*) FILTER (WHERE shot_control IN (1, 2))::INTEGER AS cn,
            COALESCE(ROUND(100.0 * SUM(raa) FILTER (WHERE raa IS NOT NULL))::INTEGER, 0) AS raa_x100,
            COUNT(*) FILTER (WHERE raa IS NOT NULL)::INTEGER AS raa_n,
            COALESCE(ROUND(10.0 * SUM(x_runs_bat) FILTER (WHERE x_runs_bat IS NOT NULL))::INTEGER, 0) AS xr_x10,
            COALESCE(ROUND(100.0 * SUM(x_wkt) FILTER (WHERE x_wkt IS NOT NULL))::INTEGER, 0) AS xw_x100,
            COUNT(*) FILTER (WHERE x_runs_bat IS NOT NULL)::INTEGER AS x_n
        FROM _hk_balls
        WHERE batter_id IS NOT NULL AND batter_id <> ''
          AND wides = 0
          AND bowler_cat IN ('PACE', 'SPIN')
          AND pitch_length IN ('SHORT','SHORT_OF_A_GOOD_LENGTH','GOOD_LENGTH','FULL','YORKER','FULL_TOSS')
          AND pitch_line IN ('WIDE_OUTSIDE_OFFSTUMP','OUTSIDE_OFFSTUMP','ON_THE_STUMPS','DOWN_LEG','WIDE_DOWN_LEG')
        GROUP BY 1, 2, 3, 4, 5
    """).fetchall()
    bat_mu_map: dict[str, dict[str, dict[str, list[int]]]] = defaultdict(lambda: defaultdict(dict))
    for pid, fmt, mu, plen, plin, b, r, w, f4, s6, fs, cn, rx, rn, xrx, xwx, xn in bat_mu_rows:
        key = f"{plen}|{plin}"
        tup = [int(b), int(r), int(w), int(f4), int(s6), int(fs), int(cn), int(rx), int(rn), int(xrx), int(xwx), int(xn)]
        if fmt in ("TEST", "ODI", "T20"):
            bat_mu_map[pid][f"{fmt}|{mu}"][key] = tup
        all_k = f"ALL|{mu}"
        prev = bat_mu_map[pid][all_k].get(key)
        if prev is None:
            bat_mu_map[pid][all_k][key] = list(tup)
        else:
            for i in range(12):
                prev[i] += tup[i]

    merged = pd.merge(bat_sum, bowl_sum, on="player_id", how="outer")
    for col in ("bat_balls", "bat_pitch_balls", "bat_ctrl_n", "bat_ctrl_ok", "bat_shot_n", "bat_att_n", "bat_raa_n",
                "bowl_balls", "bowl_pitch_balls", "bowl_ctrl_n", "bowl_fs_n", "bowl_raa_n"):
        merged[col] = merged[col].fillna(0).astype("int32")
    for col in ("bat_raa_sum", "bowl_raa_sum"):
        merged[col] = merged[col].fillna(0.0).astype("float64")

    merged = merged[(merged["bat_balls"] >= min_balls) | (merged["bowl_balls"] >= min_balls)].copy()
    merged = merged.sort_values("player_id", kind="mergesort").reset_index(drop=True)

    rows = []
    for r in merged.itertuples(index=False):
        pid = str(r.player_id)
        bat_ctrl_pct = round(100.0 * r.bat_ctrl_ok / r.bat_ctrl_n, 1) if r.bat_ctrl_n >= 10 else None
        bat_att_pct = round(100.0 * r.bat_att_n / r.bat_shot_n, 1) if r.bat_shot_n >= 10 else None
        bowl_fs_pct = round(100.0 * r.bowl_fs_n / r.bowl_ctrl_n, 1) if r.bowl_ctrl_n >= 10 else None
        bat_raa_per_100 = round(100.0 * r.bat_raa_sum / r.bat_raa_n, 1) if r.bat_raa_n >= 10 else None
        bowl_raa_per_100 = round(100.0 * r.bowl_raa_sum / r.bowl_raa_n, 1) if r.bowl_raa_n >= 10 else None
        rows.append({
            "player_id": pid,
            "bat_balls": int(r.bat_balls),
            "bat_pitch_balls": int(r.bat_pitch_balls),
            "bat_ctrl_pct": bat_ctrl_pct,
            "bat_att_pct": bat_att_pct,
            "bat_raa_per_100": bat_raa_per_100,
            "wagon_json": json.dumps(wagon_map.get(pid, {}), separators=(",", ":")),
            "shots_json": json.dumps(shot_map.get(pid, []), separators=(",", ":")),
            "bat_zone_shots_json": json.dumps(dict(zshot_map.get(pid, {})), separators=(",", ":")),
            "bowl_balls": int(r.bowl_balls),
            "bowl_pitch_balls": int(r.bowl_pitch_balls),
            "bowl_fs_pct": bowl_fs_pct,
            "bowl_raa_per_100": bowl_raa_per_100,
            "pitch_json": json.dumps(bowl_legacy_map.get(pid, {}), separators=(",", ":")),
            "bowl_pitch_fmt_json": json.dumps(dict(bowl_fmt_map.get(pid, {})), separators=(",", ":")),
            "bat_pitch_fmt_json": json.dumps(dict(bat_fmt_map.get(pid, {})), separators=(",", ":")),
            "bowl_pitch_matchup_json": json.dumps(dict(bowl_mu_map.get(pid, {})), separators=(",", ":")),
            "bat_pitch_matchup_json": json.dumps(dict(bat_mu_map.get(pid, {})), separators=(",", ":")),
        })

    return pd.DataFrame(rows)


def build_zone_baselines(con: duckdb.DuckDBPyConnection) -> dict:
    """Compute league-wide Hawkeye length x line baselines per role, format, and matchup.

    Output schema (compact JSON ~8-12 KB):
      {
        "batting": { "ALL": { "LEN|LINE": [balls, raa_100, sr, fs_pct, bnd_pct] }, "TEST": ..., "ALL|PACE": ..., ... },
        "bowling": { "ALL": { "LEN|LINE": [balls, raa_100, econ, fs_pct, wkt_pct] }, "TEST": ..., "ALL|RHB": ..., ... }
      }
    """
    out: dict[str, dict[str, dict[str, list]]] = {"batting": defaultdict(dict), "bowling": defaultdict(dict)}

    def _pack(role: str, b: int, r: int, w: int, f4: int, s6: int, fs: int, cn: int, raa_sum: float | None, raa_n: int) -> list:
        raa100 = round(100.0 * raa_sum / raa_n, 2) if (raa_n >= 20 and raa_sum is not None) else None
        rate = round((6.0 * r / b) if role == "bowling" else (100.0 * r / b), 2) if b > 0 else None
        fs_pct = round(100.0 * fs / cn, 2) if cn >= 20 else None
        extra = round((100.0 * w / b) if role == "bowling" else (100.0 * (f4 + s6) / b), 2) if b > 0 else None
        return [int(b), raa100, rate, fs_pct, extra]

    # Batting baselines (legal non-wide balls faced)
    bat_rows = con.execute("""
        SELECT
            fmt,
            COALESCE(bowler_cat, '') AS mu,
            pitch_length,
            pitch_line,
            COUNT(*)::INTEGER AS b,
            SUM(runs_batter)::INTEGER AS r,
            COUNT(*) FILTER (WHERE is_wicket AND wicket_kind NOT IN ('run out','retired out','retired hurt','retired not out','obstructing the field','timed out','handled the ball'))::INTEGER AS w,
            COUNT(*) FILTER (WHERE is_four)::INTEGER AS f4,
            COUNT(*) FILTER (WHERE is_six)::INTEGER AS s6,
            COUNT(*) FILTER (WHERE shot_control = 2)::INTEGER AS fs,
            COUNT(*) FILTER (WHERE shot_control IN (1, 2))::INTEGER AS cn,
            SUM(raa) FILTER (WHERE raa IS NOT NULL)::DOUBLE AS raa_sum,
            COUNT(*) FILTER (WHERE raa IS NOT NULL)::INTEGER AS raa_n
        FROM _hk_balls
        WHERE wides = 0
          AND pitch_length IN ('SHORT','SHORT_OF_A_GOOD_LENGTH','GOOD_LENGTH','FULL','YORKER','FULL_TOSS')
          AND pitch_line IN ('WIDE_OUTSIDE_OFFSTUMP','OUTSIDE_OFFSTUMP','ON_THE_STUMPS','DOWN_LEG','WIDE_DOWN_LEG')
        GROUP BY 1, 2, 3, 4
    """).fetchall()

    bat_acc: dict[str, dict[str, list]] = defaultdict(lambda: defaultdict(lambda: [0, 0, 0, 0, 0, 0, 0, 0.0, 0]))
    for fmt, mu, plen, plin, b, r, w, f4, s6, fs, cn, rsum, rn in bat_rows:
        zkey = f"{plen}|{plin}"
        slices = ["ALL"]
        if fmt in ("TEST", "ODI", "T20"):
            slices.append(fmt)
        if mu in ("PACE", "SPIN"):
            slices.append(f"ALL|{mu}")
            if fmt in ("TEST", "ODI", "T20"):
                slices.append(f"{fmt}|{mu}")
        for sk in slices:
            a = bat_acc[sk][zkey]
            a[0] += int(b); a[1] += int(r); a[2] += int(w); a[3] += int(f4); a[4] += int(s6)
            a[5] += int(fs); a[6] += int(cn); a[7] += float(rsum or 0.0); a[8] += int(rn)

    for sk, zmap in bat_acc.items():
        for zkey, a in zmap.items():
            if a[0] >= 20:
                out["batting"][sk][zkey] = _pack("batting", *a)

    # Bowling baselines (bowler RAA = -raa)
    bowl_rows = con.execute("""
        SELECT
            fmt,
            COALESCE(batter_hand, '') AS mu,
            pitch_length,
            pitch_line,
            COUNT(*)::INTEGER AS b,
            SUM(runs_total)::INTEGER AS r,
            COUNT(*) FILTER (WHERE is_wicket AND wicket_kind NOT IN ('run out','retired out','retired hurt','retired not out','obstructing the field','timed out','handled the ball'))::INTEGER AS w,
            COUNT(*) FILTER (WHERE is_four)::INTEGER AS f4,
            COUNT(*) FILTER (WHERE is_six)::INTEGER AS s6,
            COUNT(*) FILTER (WHERE wides = 0 AND shot_control = 2)::INTEGER AS fs,
            COUNT(*) FILTER (WHERE wides = 0 AND shot_control IN (1, 2))::INTEGER AS cn,
            SUM(-raa) FILTER (WHERE raa IS NOT NULL)::DOUBLE AS raa_sum,
            COUNT(*) FILTER (WHERE raa IS NOT NULL)::INTEGER AS raa_n
        FROM _hk_balls
        WHERE pitch_length IN ('SHORT','SHORT_OF_A_GOOD_LENGTH','GOOD_LENGTH','FULL','YORKER','FULL_TOSS')
          AND pitch_line IN ('WIDE_OUTSIDE_OFFSTUMP','OUTSIDE_OFFSTUMP','ON_THE_STUMPS','DOWN_LEG','WIDE_DOWN_LEG')
        GROUP BY 1, 2, 3, 4
    """).fetchall()

    bowl_acc: dict[str, dict[str, list]] = defaultdict(lambda: defaultdict(lambda: [0, 0, 0, 0, 0, 0, 0, 0.0, 0]))
    for fmt, mu, plen, plin, b, r, w, f4, s6, fs, cn, rsum, rn in bowl_rows:
        zkey = f"{plen}|{plin}"
        slices = ["ALL"]
        if fmt in ("TEST", "ODI", "T20"):
            slices.append(fmt)
        if mu in ("RHB", "LHB"):
            slices.append(f"ALL|{mu}")
            if fmt in ("TEST", "ODI", "T20"):
                slices.append(f"{fmt}|{mu}")
        for sk in slices:
            a = bowl_acc[sk][zkey]
            a[0] += int(b); a[1] += int(r); a[2] += int(w); a[3] += int(f4); a[4] += int(s6)
            a[5] += int(fs); a[6] += int(cn); a[7] += float(rsum or 0.0); a[8] += int(rn)

    for sk, zmap in bowl_acc.items():
        for zkey, a in zmap.items():
            if a[0] >= 20:
                out["bowling"][sk][zkey] = _pack("bowling", *a)

    # Batting per-shot baselines (career + per length|line zone) so Shot Value Profile compares vs peers playing that EXACT shot
    shot_rows = con.execute("""
        SELECT
            shot_type,
            COUNT(*)::INTEGER AS b,
            SUM(runs_batter)::INTEGER AS r,
            COUNT(*) FILTER (WHERE shot_control = 2)::INTEGER AS fs,
            COUNT(*) FILTER (WHERE shot_control IN (1, 2))::INTEGER AS cn,
            SUM(raa) FILTER (WHERE raa IS NOT NULL)::DOUBLE AS raa_sum,
            COUNT(*) FILTER (WHERE raa IS NOT NULL)::INTEGER AS raa_n
        FROM _hk_balls
        WHERE wides = 0
          AND shot_type IS NOT NULL AND shot_type <> ''
        GROUP BY 1
        HAVING COUNT(*) >= 30
    """).fetchall()
    shots_base: dict[str, list] = {}
    for st, b, r, fs, cn, rsum, rn in shot_rows:
        raa100 = round(100.0 * rsum / rn, 2) if (rn >= 20 and rsum is not None) else None
        sr = round(100.0 * r / b, 2) if b > 0 else None
        fs_pct = round(100.0 * fs / cn, 2) if cn >= 20 else None
        shots_base[str(st)] = [int(b), raa100, sr, fs_pct]

    zshot_rows = con.execute("""
        SELECT
            pitch_length || '|' || pitch_line AS zkey,
            shot_type,
            COUNT(*)::INTEGER AS b,
            SUM(runs_batter)::INTEGER AS r,
            SUM(raa) FILTER (WHERE raa IS NOT NULL)::DOUBLE AS raa_sum,
            COUNT(*) FILTER (WHERE raa IS NOT NULL)::INTEGER AS raa_n
        FROM _hk_balls
        WHERE wides = 0
          AND shot_type IS NOT NULL AND shot_type <> ''
          AND pitch_length IN ('SHORT','SHORT_OF_A_GOOD_LENGTH','GOOD_LENGTH','FULL','YORKER','FULL_TOSS')
          AND pitch_line IN ('WIDE_OUTSIDE_OFFSTUMP','OUTSIDE_OFFSTUMP','ON_THE_STUMPS','DOWN_LEG','WIDE_DOWN_LEG')
        GROUP BY 1, 2
        HAVING COUNT(*) >= 30
    """).fetchall()
    zone_shots_base: dict[str, dict[str, list]] = defaultdict(dict)
    for zkey, st, b, r, rsum, rn in zshot_rows:
        raa100 = round(100.0 * rsum / rn, 2) if (rn >= 20 and rsum is not None) else None
        sr = round(100.0 * r / b, 2) if b > 0 else None
        zone_shots_base[str(zkey)][str(st)] = [int(b), raa100, sr]

    return {
        "batting": dict(out["batting"]),
        "bowling": dict(out["bowling"]),
        "shots": shots_base,
        "zone_shots": dict(zone_shots_base),
    }


def main() -> None:
    ap = argparse.ArgumentParser(description="Build per-player Hawkeye pitchmaps & visual profiles (player-hawkeye.parquet)")
    ap.add_argument("--unified-db", default="bouncer.duckdb", help="Path to DuckDB containing cricinfo_unified.deliveries (pass '' to use --hawkeye-dir)")
    ap.add_argument("--hawkeye-dir", default="", help="Fallback directory containing cricinfo_balls_*.parquet")
    ap.add_argument("--espn-dir", default="espn_playbyplay/combined", help="Directory containing espn_balls_*.parquet for ESPN player ID join")
    ap.add_argument("--out", default="blog/player-hawkeye.parquet", help="Output SNAPPY parquet path")
    ap.add_argument("--baselines-out", default="", help="Output path for league zone baselines JSON (defaults to sibling hawkeye-zone-baselines.json)")
    ap.add_argument("--oof-parquet", default="", help="Optional per-delivery OOF physics predictions parquet from build_hawkeye_skill.py")
    ap.add_argument("--min-balls", type=int, default=15, help="Minimum Hawkeye batting or bowling balls to include player")
    args = ap.parse_args()

    t0 = time.time()
    udb = Path(args.unified_db) if (args.unified_db and str(args.unified_db).strip()) else None
    oof_p = Path(args.oof_parquet) if (args.oof_parquet and str(args.oof_parquet).strip()) else None
    if udb is not None and udb.exists():
        con = _load_from_duckdb(udb, oof_path=oof_p)
    else:
        hw_dir = Path(args.hawkeye_dir)
        espn_dir = Path(args.espn_dir)
        con = _load_from_parquets(hw_dir, espn_dir, oof_path=oof_p)

    try:
        n_balls = con.execute("SELECT COUNT(*) FROM _hk_balls").fetchone()[0]
        n_pitch = con.execute("SELECT COUNT(*) FROM _hk_balls WHERE pitch_line IS NOT NULL AND pitch_length IS NOT NULL").fetchone()[0]
        df = build_profiles(con, min_balls=args.min_balls)
        baselines = build_zone_baselines(con)
    finally:
        con.close()

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(df, preserve_index=False)
    # 128-row groups so hyparquet range-requests only ~25-40 KB per player lookup
    pq.write_table(table, out_path, compression="snappy", row_group_size=128)
    size_kb = out_path.stat().st_size / 1024.0
    print(
        f"Wrote {out_path} ({len(df):,} players from {n_balls:,} Hawkeye balls / {n_pitch:,} pitchmap balls | "
        f"{size_kb:.1f} KB SNAPPY, row_group_size=128) in {time.time() - t0:.1f}s"
    )

    base_path = Path(args.baselines_out) if args.baselines_out else (out_path.parent / "hawkeye-zone-baselines.json")
    has_raa = any(
        cell[1] is not None
        for role_map in baselines.values()
        for slice_map in role_map.values()
        for cell in slice_map.values()
    )
    if has_raa or not base_path.exists():
        base_path.write_text(json.dumps(baselines, separators=(",", ":")), encoding="utf-8")
        print(f"Wrote {base_path} ({base_path.stat().st_size / 1024.0:.1f} KB, has_raa={has_raa})")
    else:
        print(f"Skipped overwriting {base_path} (no RAA column in parquet-only mode)")


if __name__ == "__main__":
    main()
