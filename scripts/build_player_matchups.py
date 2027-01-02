#!/usr/bin/env python3
"""
Build Batter vs Bowler Matchup Parquets for inthegame.blog/cricket/matchups.html:
  1. player-matchups.parquet (sorted by batter_id, row_group_size=512)
       - Full Cricsheet H2H stats + per-format breakdown + Hawkeye 6x5 Pitch Map & Shots + OOF xR/xW
       - Includes every (batter, bowler) pair with >= min_cs_balls (default 18) OR >= min_hk_balls (default 6)
  2. player-matchups-by-bowler.parquet (sorted by bowler_id, row_group_size=512)
       - Compact index without heavy JSON cells so Bowler-first browsing range-fetches ~25 KB
  3. player-matchups-index.parquet (~150 KB)
       - Distinct players with matchup counts + top-250 featured Hawkeye rivalries JSON

Strictly respects --max-date (default 2026-12-31 frozen holdout guardrail).

Usage:
    python scripts/build_player_matchups.py \
        --bouncer-db bouncer.duckdb \
        --unified-db espn_playbyplay/unified_cricinfo.duckdb \
        --oof-parquet r2_cache/out/hawkeye_oof_phys.parquet \
        --out-dir r2_cache/out
"""

from __future__ import annotations

import argparse
import json
import re
import time
from collections import defaultdict
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

BOWLER_DISMISSALS = {
    "bowled", "caught", "caught and bowled", "lbw", "stumped", "hit wicket",
}

LINE_CANON = {
    "WIDE_OUTSIDE_OFFSTUMP": "WIDE_OFF",
    "OUTSIDE_OFFSTUMP": "OUTSIDE_OFF",
    "ON_THE_STUMPS": "STUMPS",
    "DOWN_LEG": "LEG",
    "WIDE_DOWN_LEG": "WIDE_LEG",
}
LEN_CANON = {
    "FULL_TOSS": "FULL_TOSS",
    "YORKER": "YORKER",
    "FULL": "FULL",
    "GOOD_LENGTH": "GOOD",
    "SHORT_OF_A_GOOD_LENGTH": "BACK_OF_LEN",
    "SHORT": "SHORT",
}


def norm_fmt(mt: str | None) -> str:
    s = str(mt or "").strip().upper()
    if s in ("T20", "IT20"):
        return "T20"
    if s in ("ODI", "ODM"):
        return "ODI"
    if s in ("TEST", "MDM"):
        return "TEST"
    return "OTHER"


def norm_shot(raw: str | None) -> str:
    if not isinstance(raw, str) or not raw.strip():
        return ""
    s = re.sub(r"[^A-Za-z0-9]+", " ", raw).strip().title()
    return s


def build_matchups(
    bouncer_db: Path,
    unified_db: Path,
    oof_parquet: Path,
    out_dir: Path,
    max_date: str = "2026-12-31",
    min_cs_balls: int = 18,
    min_hk_balls: int = 6,
) -> dict:
    t0 = time.time()
    con = duckdb.connect(str(bouncer_db), read_only=True)
    con.execute(f"ATTACH '{unified_db.as_posix()}' AS udb (READ_ONLY)")

    # 1. Load player metadata (prefer udb.cricinfo_unified.players + cricsheet.players)
    print("Loading player directory...")
    players_df = con.execute("""
        WITH u AS (
            SELECT
                CAST(player_id AS VARCHAR) AS player_id,
                COALESCE(player_name, full_name, CAST(player_id AS VARCHAR)) AS player_name,
                COALESCE(country, '') AS country,
                COALESCE(batting_style, '') AS batting_style,
                COALESCE(bowling_style, '') AS bowling_style
            FROM udb.cricinfo_unified.players
            WHERE player_id IS NOT NULL
        ),
        c AS (
            SELECT
                CAST(player_id AS VARCHAR) AS player_id,
                COALESCE(player_name, CAST(player_id AS VARCHAR)) AS player_name,
                COALESCE(country, '') AS country,
                '' AS batting_style,
                '' AS bowling_style
            FROM cricsheet.players
            WHERE player_id IS NOT NULL
        )
        SELECT
            COALESCE(u.player_id, c.player_id) AS player_id,
            COALESCE(NULLIF(u.player_name, ''), NULLIF(c.player_name, ''), COALESCE(u.player_id, c.player_id)) AS player_name,
            COALESCE(NULLIF(u.country, ''), NULLIF(c.country, ''), '') AS country,
            COALESCE(u.batting_style, '') AS batting_style,
            COALESCE(u.bowling_style, '') AS bowling_style
        FROM u
        FULL OUTER JOIN c ON u.player_id = c.player_id
    """).df()
    p_map = {
        r.player_id: (r.player_name, r.country, r.batting_style, r.bowling_style)
        for r in players_df.itertuples(index=False)
    }

    # 2. Aggregate full Cricsheet H2H pairs by format (<= max_date)
    print("Aggregating Cricsheet H2H matchups (T20/ODI/Test)...")
    cs_df = con.execute("""
        WITH base AS (
            SELECT
                CAST(d.batter_id AS VARCHAR) AS batter_id,
                CAST(d.bowler_id AS VARCHAR) AS bowler_id,
                CASE
                    WHEN d.match_type IN ('T20', 'IT20') THEN 'T20'
                    WHEN d.match_type IN ('ODI', 'ODM') THEN 'ODI'
                    WHEN d.match_type IN ('Test', 'MDM') THEN 'TEST'
                    ELSE 'OTHER'
                END AS fmt,
                d.match_id,
                d.innings,
                COALESCE(d.wides, 0) AS wides,
                COALESCE(d.runs_batter, 0) AS runs_batter,
                COALESCE(d.is_four, FALSE) AS is_four,
                COALESCE(d.is_six, FALSE) AS is_six,
                CASE
                    WHEN COALESCE(d.is_wicket, FALSE)
                     AND LOWER(COALESCE(d.wicket_kind, '')) IN ('bowled','caught','caught and bowled','lbw','stumped','hit wicket')
                     AND (d.player_out_id IS NULL OR CAST(d.player_out_id AS VARCHAR) = CAST(d.batter_id AS VARCHAR))
                    THEN 1 ELSE 0
                END AS is_bwl_out,
                COALESCE(r.raa, 0.0) AS raa
            FROM cricsheet.deliveries d
            LEFT JOIN main.cricsheet_ball_raa r ON d.delivery_id = r.delivery_id
            WHERE d.match_date <= CAST(? AS DATE)
              AND d.batter_id IS NOT NULL
              AND d.bowler_id IS NOT NULL
              AND d.match_type IN ('T20', 'IT20', 'ODI', 'ODM', 'Test', 'MDM')
        )
        SELECT
            batter_id,
            bowler_id,
            fmt,
            COUNT(DISTINCT match_id) AS matches,
            COUNT(DISTINCT CAST(match_id AS VARCHAR) || '_' || CAST(innings AS VARCHAR)) AS innings,
            SUM(CASE WHEN wides = 0 THEN 1 ELSE 0 END) AS balls,
            SUM(runs_batter) AS runs,
            SUM(is_bwl_out) AS dismissals,
            SUM(CASE WHEN wides = 0 AND runs_batter = 0 THEN 1 ELSE 0 END) AS dots,
            SUM(CASE WHEN is_four THEN 1 ELSE 0 END) AS fours,
            SUM(CASE WHEN is_six THEN 1 ELSE 0 END) AS sixes,
            SUM(raa) AS raa
        FROM base
        GROUP BY 1, 2, 3
    """, [max_date]).df()
    print(f"  Cricsheet pair-format rows: {len(cs_df):,} ({time.time()-t0:.1f}s)")

    # 3. Load Hawkeye deliveries + join OOF xR/xW/xFS + RAA
    print("Loading Hawkeye deliveries + OOF physics predictions...")
    hk_df = con.execute(f"""
        WITH oof AS (
            SELECT
                delivery_id,
                xRuns_phys,
                xRuns_bat_phys,
                xWkt_phys,
                xFS_phys
            FROM read_parquet('{oof_parquet.as_posix()}')
        )
        SELECT
            CAST(d.batter_id AS VARCHAR) AS batter_id,
            CAST(d.bowler_id AS VARCHAR) AS bowler_id,
            CASE
                WHEN d.match_type IN ('T20', 'IT20') THEN 'T20'
                WHEN d.match_type = 'ODI' THEN 'ODI'
                WHEN d.match_type = 'Test' THEN 'TEST'
                ELSE 'OTHER'
            END AS fmt,
            d.pitch_line,
            d.pitch_length,
            d.shot_type,
            d.shot_control,
            COALESCE(d.wides, 0) AS wides,
            COALESCE(d.runs_batter, 0) AS runs_batter,
            COALESCE(d.runs_total, 0) AS runs_total,
            COALESCE(d.is_four, FALSE) AS is_four,
            COALESCE(d.is_six, FALSE) AS is_six,
            CASE
                WHEN COALESCE(d.is_wicket, FALSE)
                 AND LOWER(COALESCE(d.wicket_kind, '')) IN ('bowled','caught','caught and bowled','lbw','stumped','hit wicket')
                THEN 1 ELSE 0
            END AS is_bwl_out,
            COALESCE(r.raa, 0.0) AS raa,
            oof.xRuns_bat_phys,
            oof.xRuns_phys,
            oof.xWkt_phys,
            oof.xFS_phys
        FROM udb.cricinfo_unified.deliveries d
        LEFT JOIN oof ON d.delivery_id = oof.delivery_id
        LEFT JOIN main.cricsheet_ball_raa r ON d.delivery_id = r.delivery_id
        WHERE d.match_date <= CAST(? AS DATE)
          AND d.pitch_line IS NOT NULL
          AND d.pitch_length IS NOT NULL
          AND d.batter_id IS NOT NULL
          AND d.bowler_id IS NOT NULL
          AND d.match_type IN ('T20', 'IT20', 'ODI', 'Test')
    """, [max_date]).df()
    con.close()
    print(f"  Hawkeye deliveries loaded: {len(hk_df):,} ({time.time()-t0:.1f}s)")

    # Filter to legal deliveries for batter-facing Hawkeye pitch maps (exclude wides)
    hk_df["is_wide"] = hk_df["wides"].fillna(0) > 0
    hk_legal = hk_df[~hk_df["is_wide"]].copy()
    hk_legal["line_c"] = hk_legal["pitch_line"].map(LINE_CANON).fillna("")
    hk_legal["len_c"] = hk_legal["pitch_length"].map(LEN_CANON).fillna("")
    hk_legal["cell_k"] = hk_legal["len_c"] + "|" + hk_legal["line_c"]
    sc_num = pd.to_numeric(hk_legal["shot_control"], errors="coerce")
    hk_legal["is_ctrl"] = sc_num.isin([1, 2]).fillna(False).astype(np.int32)
    hk_legal["is_fs"] = (sc_num == 2).fillna(False).astype(np.int32)
    hk_legal["shot_c"] = hk_legal["shot_type"].map(norm_shot)

    # Pair totals from Hawkeye
    hk_pair_totals = hk_legal.groupby(["batter_id", "bowler_id"], as_index=False).agg(
        hk_balls=("runs_batter", "size"),
        hk_runs=("runs_batter", "sum"),
        hk_xr=("xRuns_bat_phys", "sum"),
        hk_wkts=("is_bwl_out", "sum"),
        hk_xw=("xWkt_phys", "sum"),
        hk_fs=("is_fs", "sum"),
        hk_ctrl=("is_ctrl", "sum"),
        hk_xfs=("xFS_phys", "sum"),
    )
    hk_pair_map = {
        (r.batter_id, r.bowler_id): r
        for r in hk_pair_totals.itertuples(index=False)
    }

    # Aggregate Cricsheet pairs across formats
    cs_tot = cs_df.groupby(["batter_id", "bowler_id"], as_index=False).agg(
        matches=("matches", "sum"),
        innings=("innings", "sum"),
        balls=("balls", "sum"),
        runs=("runs", "sum"),
        dismissals=("dismissals", "sum"),
        dots=("dots", "sum"),
        fours=("fours", "sum"),
        sixes=("sixes", "sum"),
        raa=("raa", "sum"),
    )
    cs_tot_map = {
        (r.batter_id, r.bowler_id): r
        for r in cs_tot.itertuples(index=False)
    }

    # Determine qualifying pairs: balls >= min_cs_balls OR hk_balls >= min_hk_balls
    qual_pairs = set()
    for k, r in cs_tot_map.items():
        if r.balls >= min_cs_balls:
            qual_pairs.add(k)
    for k, r in hk_pair_map.items():
        if r.hk_balls >= min_hk_balls:
            qual_pairs.add(k)
    print(f"  Qualifying pairs (>={min_cs_balls}b CS or >={min_hk_balls}b HK): {len(qual_pairs):,}")

    # Build by_fmt_json for qualifying pairs
    cs_qual = cs_df[cs_df.set_index(["batter_id", "bowler_id"]).index.isin(qual_pairs)]
    fmt_dict: dict[tuple[str, str], dict] = defaultdict(dict)
    for r in cs_qual.itertuples(index=False):
        fmt_dict[(r.batter_id, r.bowler_id)][r.fmt] = [
            int(r.matches), int(r.innings), int(r.balls), int(r.runs),
            int(r.dismissals), int(r.dots), int(r.fours), int(r.sixes),
            int(round(float(r.raa) * 10.0)),
        ]

    # Build Hawkeye pitchmap cells & shots per (pair, fmt) for qualifying pairs with hk_balls >= min_hk_balls
    hk_qual_pairs = {k for k in qual_pairs if k in hk_pair_map and hk_pair_map[k].hk_balls >= min_hk_balls}
    hk_sub = hk_legal[hk_legal.set_index(["batter_id", "bowler_id"]).index.isin(hk_qual_pairs)].copy()
    print(f"  Building Pitch Maps & Shots for {len(hk_qual_pairs):,} Hawkeye pairs ({len(hk_sub):,} balls)...")

    hk_payload: dict[tuple[str, str], dict] = defaultdict(dict)

    def _agg_cells_and_shots(sub_df: pd.DataFrame, fmt_key: str) -> None:
        valid_c = sub_df[(sub_df["line_c"] != "") & (sub_df["len_c"] != "")]
        cg = valid_c.groupby(["batter_id", "bowler_id", "cell_k"], as_index=False).agg(
            b=("runs_batter", "size"),
            r=("runs_batter", "sum"),
            w=("is_bwl_out", "sum"),
            fs=("is_fs", "sum"),
            ctrl=("is_ctrl", "sum"),
            f4=("is_four", "sum"),
            f6=("is_six", "sum"),
            raa=("raa", "sum"),
            xr=("xRuns_bat_phys", "sum"),
            xw=("xWkt_phys", "sum"),
        )
        for row in cg.itertuples(index=False):
            pk = (row.batter_id, row.bowler_id)
            bucket = hk_payload[pk].setdefault(fmt_key, {"c": {}, "s": []})
            b = int(row.b)
            raa100 = int(round((float(row.raa) / b) * 100.0)) if b > 0 else 0
            xr10 = int(round(float(row.xr) * 10.0)) if np.isfinite(row.xr) else 0
            xw100 = int(round(float(row.xw) * 100.0)) if np.isfinite(row.xw) else 0
            bucket["c"][row.cell_k] = [
                b, int(row.r), int(row.w), int(row.fs), int(row.ctrl),
                int(row.f4), int(row.f6), raa100, xr10, xw100,
            ]

        valid_s = sub_df[sub_df["shot_c"] != ""]
        sg = valid_s.groupby(["batter_id", "bowler_id", "shot_c"], as_index=False).agg(
            b=("runs_batter", "size"),
            r=("runs_batter", "sum"),
            w=("is_bwl_out", "sum"),
            fs=("is_fs", "sum"),
            ctrl=("is_ctrl", "sum"),
            raa=("raa", "sum"),
            xr=("xRuns_bat_phys", "sum"),
        ).sort_values(["batter_id", "bowler_id", "b"], ascending=[True, True, False])
        for (bat_id, bwl_id), grp in sg.groupby(["batter_id", "bowler_id"], sort=False):
            pk = (bat_id, bwl_id)
            bucket = hk_payload[pk].setdefault(fmt_key, {"c": {}, "s": []})
            top6 = []
            for row in grp.head(6).itertuples(index=False):
                b = int(row.b)
                raa100 = int(round((float(row.raa) / b) * 100.0)) if b > 0 else 0
                xr10 = int(round(float(row.xr) * 10.0)) if np.isfinite(row.xr) else 0
                top6.append([row.shot_c, b, int(row.r), int(row.w), int(row.fs), int(row.ctrl), raa100, xr10])
            bucket["s"] = top6

    _agg_cells_and_shots(hk_sub, "ALL")
    for fmt_k in ("T20", "ODI", "TEST"):
        fsub = hk_sub[hk_sub["fmt"] == fmt_k]
        if not fsub.empty:
            _agg_cells_and_shots(fsub, fmt_k)

    # Assemble final DataFrame
    rows = []
    for bat_id, bwl_id in qual_pairs:
        bn, bc, bhand, _ = p_map.get(bat_id, (bat_id, "", "", ""))
        wn, wc, _, wstyle = p_map.get(bwl_id, (bwl_id, "", "", ""))
        cs = cs_tot_map.get((bat_id, bwl_id))
        hk = hk_pair_map.get((bat_id, bwl_id))

        balls = int(cs.balls) if cs is not None else (int(hk.hk_balls) if hk is not None else 0)
        runs = int(cs.runs) if cs is not None else (int(hk.hk_runs) if hk is not None else 0)
        dismissals = int(cs.dismissals) if cs is not None else (int(hk.hk_wkts) if hk is not None else 0)
        matches = int(cs.matches) if cs is not None else 0
        innings = int(cs.innings) if cs is not None else 0
        dots = int(cs.dots) if cs is not None else 0
        fours = int(cs.fours) if cs is not None else 0
        sixes = int(cs.sixes) if cs is not None else 0
        raa = round(float(cs.raa), 2) if cs is not None else 0.0

        hk_b = int(hk.hk_balls) if hk is not None else 0
        hk_r = int(hk.hk_runs) if hk is not None else 0
        hk_xr = round(float(hk.hk_xr), 1) if (hk is not None and np.isfinite(hk.hk_xr)) else 0.0
        hk_w = int(hk.hk_wkts) if hk is not None else 0
        hk_xw = round(float(hk.hk_xw), 2) if (hk is not None and np.isfinite(hk.hk_xw)) else 0.0
        hk_fs = int(hk.hk_fs) if hk is not None else 0
        hk_xfs = round(float(hk.hk_xfs), 1) if (hk is not None and np.isfinite(hk.hk_xfs)) else 0.0

        f_json = json.dumps(fmt_dict.get((bat_id, bwl_id), {}), separators=(",", ":"))
        h_json = json.dumps(hk_payload.get((bat_id, bwl_id), {}), separators=(",", ":")) if hk_b >= min_hk_balls else ""

        rows.append((
            bat_id, bn, bc, bhand,
            bwl_id, wn, wc, wstyle,
            matches, innings, balls, runs, dismissals, dots, fours, sixes, raa,
            hk_b, hk_r, hk_xr, hk_w, hk_xw, hk_fs, hk_xfs,
            f_json, h_json,
        ))

    cols = [
        "batter_id", "batter_name", "batter_country", "batter_hand",
        "bowler_id", "bowler_name", "bowler_country", "bowler_style",
        "matches", "innings", "balls", "runs", "dismissals", "dots", "fours", "sixes", "raa",
        "hk_balls", "hk_runs", "hk_xr", "hk_wkts", "hk_xw", "hk_fs", "hk_xfs",
        "by_fmt_json", "hk_json",
    ]
    df = pd.DataFrame(rows, columns=cols)
    for c in ("matches", "innings", "balls", "runs", "dismissals", "dots", "fours", "sixes", "hk_balls", "hk_runs", "hk_wkts", "hk_fs"):
        df[c] = df[c].astype("int32")
    for c in ("raa", "hk_xr", "hk_xw", "hk_xfs"):
        df[c] = df[c].astype("float64")

    out_dir.mkdir(parents=True, exist_ok=True)

    # 1. Primary Batter-sorted Parquet (full payload including hk_json)
    df_bat = df.sort_values(["batter_id", "balls"], ascending=[True, False]).reset_index(drop=True)
    p_bat = out_dir / "player-matchups.parquet"
    pq.write_table(pa.Table.from_pandas(df_bat, preserve_index=False), p_bat, compression="snappy", row_group_size=512)

    # 2. Secondary Bowler-sorted Parquet (lightweight — drops hk_json for ~25 KB range fetches)
    bwl_cols = [c for c in cols if c != "hk_json"]
    df_bwl = df[bwl_cols].sort_values(["bowler_id", "balls"], ascending=[True, False]).reset_index(drop=True)
    p_bwl = out_dir / "player-matchups-by-bowler.parquet"
    pq.write_table(pa.Table.from_pandas(df_bwl, preserve_index=False), p_bwl, compression="snappy", row_group_size=512)

    # 3. Compact Player Search Index + Top-200 Featured Hawkeye Rivalries
    bat_idx = df.groupby("batter_id", as_index=False).agg(
        player_name=("batter_name", "first"),
        country=("batter_country", "first"),
        bat_pairs=("bowler_id", "size"),
        bat_balls=("balls", "sum"),
        bat_hk_pairs=("hk_balls", lambda s: int((s >= min_hk_balls).sum())),
    ).rename(columns={"batter_id": "player_id"})
    bwl_idx = df.groupby("bowler_id", as_index=False).agg(
        player_name=("bowler_name", "first"),
        country=("bowler_country", "first"),
        bowl_pairs=("batter_id", "size"),
        bowl_balls=("balls", "sum"),
        bowl_hk_pairs=("hk_balls", lambda s: int((s >= min_hk_balls).sum())),
    ).rename(columns={"bowler_id": "player_id"})
    idx = bat_idx.merge(bwl_idx, on="player_id", how="outer", suffixes=("_bat", "_bwl"))
    idx["player_name"] = idx["player_name_bat"].fillna(idx["player_name_bwl"]).fillna(idx["player_id"])
    idx["country"] = idx["country_bat"].fillna(idx["country_bwl"]).fillna("")
    for c in ("bat_pairs", "bat_balls", "bat_hk_pairs", "bowl_pairs", "bowl_balls", "bowl_hk_pairs"):
        idx[c] = idx[c].fillna(0).astype("int32")
    idx = idx[["player_id", "player_name", "country", "bat_pairs", "bat_balls", "bat_hk_pairs", "bowl_pairs", "bowl_balls", "bowl_hk_pairs"]]
    idx = idx.sort_values(["bat_hk_pairs", "bowl_hk_pairs", "bat_balls"], ascending=[False, False, False]).reset_index(drop=True)
    p_idx = out_dir / "player-matchups-index.parquet"
    pq.write_table(pa.Table.from_pandas(idx, preserve_index=False), p_idx, compression="snappy")

    top_hk = df[df["hk_balls"] >= 30].sort_values("hk_balls", ascending=False).head(250)[bwl_cols].reset_index(drop=True)
    p_top = out_dir / "player-matchups-top.parquet"
    pq.write_table(pa.Table.from_pandas(top_hk, preserve_index=False), p_top, compression="snappy")

    elapsed = time.time() - t0
    print(f"\nDone in {elapsed:.1f}s:")
    print(f"  {p_bat.name}: {len(df_bat):,} rows ({p_bat.stat().st_size/1024/1024:.2f} MB)")
    print(f"  {p_bwl.name}: {len(df_bwl):,} rows ({p_bwl.stat().st_size/1024/1024:.2f} MB)")
    print(f"  {p_idx.name}: {len(idx):,} players ({p_idx.stat().st_size/1024:.1f} KB)")
    print(f"  {p_top.name}: {len(top_hk):,} top rivalries ({p_top.stat().st_size/1024:.1f} KB)")
    return dict(pairs=len(df_bat), hk_pairs=len(hk_qual_pairs), players=len(idx))


def main() -> None:
    ap = argparse.ArgumentParser(description="Build Batter vs Bowler Matchup Parquets for ITG")
    ap.add_argument("--bouncer-db", default="bouncer.duckdb")
    ap.add_argument("--unified-db", default="espn_playbyplay/unified_cricinfo.duckdb")
    ap.add_argument("--oof-parquet", default="r2_cache/out/hawkeye_oof_phys.parquet")
    ap.add_argument("--out-dir", default="r2_cache/out")
    ap.add_argument("--max-date", default="2026-12-31")
    ap.add_argument("--min-cs-balls", type=int, default=18)
    ap.add_argument("--min-hk-balls", type=int, default=6)
    args = ap.parse_args()

    build_matchups(
        bouncer_db=Path(args.bouncer_db),
        unified_db=Path(args.unified_db),
        oof_parquet=Path(args.oof_parquet),
        out_dir=Path(args.out_dir),
        max_date=args.max_date,
        min_cs_balls=args.min_cs_balls,
        min_hk_balls=args.min_hk_balls,
    )


if __name__ == "__main__":
    main()
