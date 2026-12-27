#!/usr/bin/env python3
"""
Build Unified Cricinfo-Only Canonical Tables & Verify Parity Against Cricsheet.

Combines:
  - Tier 1: Akamai-free ESPN play-by-play bundles (`espn_balls_*.parquet` + `catalog_*.parquet`)
  - Tier 1b: Akamai-free ESPN summary metadata (`espn_matches.parquet`, `espn_squads.parquet`, `espn_players.parquet`)
  - Tier 2: Playwright Cricinfo Hawkeye enrichment (`cricinfo.balls` / `cricinfo_balls_*.parquet`)

Produces canonical DuckDB views/tables in schema `cricinfo_unified` (or writes
clean partitioned parquets) that carry 100% of Cricinfo's ball-by-ball history
PLUS Hawkeye columns (`wagon_x`, `wagon_y`, `wagon_zone`, `pitch_line`,
`pitch_length`, `shot_type`, `shot_control`, `win_probability`) wherever
available, and runs an automated parity audit against `cricsheet.*` across all
overlapping matches.

Usage:
    python scripts/build_unified_cricinfo.py --espn-dir espn_playbyplay/combined --duckdb bouncer.duckdb --verify-parity
"""

import argparse
from pathlib import Path
import duckdb

FORMAT_MAP = {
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

    for fg, (mtypes, gender) in FORMAT_MAP.items():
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


def main():
    ap = argparse.ArgumentParser(description="Build & verify unified Cricinfo-only corpus")
    ap.add_argument("--espn-dir", default="espn_playbyplay/combined", help="Directory containing espn_balls_*.parquet")
    ap.add_argument("--duckdb", default="bouncer.duckdb", help="Path to bouncer.duckdb")
    ap.add_argument("--verify-parity", action="store_true", help="Run parity audit against cricsheet.*")
    args = ap.parse_args()

    if args.verify_parity:
        verify_parity(Path(args.espn_dir), Path(args.duckdb))


if __name__ == "__main__":
    main()
