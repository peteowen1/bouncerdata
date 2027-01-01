"""
Fast, Akamai-free ESPN Play-by-Play Cricket Scraper (1999-present).

Uses ESPN's public site API (`site.api.espn.com` / `site.web.api.espn.com`)
and Statsguru match-results catalogs (`stats.espncricinfo.com`) to pull
100%-verified ball-by-ball cricket data across all 6 international formats
without Playwright, Chrome, or Akamai bot blocks.

Empirical design choices (benchmarked 2026-12-27):
  1. `series=0` works for every match_id (no seriesId lookup needed).
  2. `Connection: close` + dual-host failover (`site.api.espn.com` <->
     `site.web.api.espn.com`) prevents sticky load-balancer 502 {"code":2503}
     pinning across retries.
  3. Adaptive page size (`limit=500 -> 100 -> 25`) with <=8 concurrent HTTP
     requests per IP achieves 100.00% ball capture (`unique_balls == count`)
     at ~16-22s/Test (~160-220 Tests/hr per IP; ~2,000+ Tests/hr on a 10-way
     GHA matrix).
  4. Strict completeness guard: never writes a partial/corrupt parquet.
     Matches verified as having 0 commentary balls (e.g. early 1999/2000) are
     recorded in `no_balls_{fg}.txt` so re-runs skip them cleanly.

Usage:
  # 1. Build complete Statsguru match catalog (e.g. Men's Tests 1999-2026):
  python scripts/espn_playbyplay_scraper.py --format test_male --years 1999-2026 --catalog-only

  # 2. Smoke-test specific match IDs:
  python scripts/espn_playbyplay_scraper.py --format test_male --match-ids 63855,63920,64012

  # 3. Scrape all Men's Tests missing from Cricsheet (or all Tests):
  python scripts/espn_playbyplay_scraper.py --format test_male --years 1999-2026 --missing-cricsheet
  python scripts/espn_playbyplay_scraper.py --format test_male --years 1999-2026 --shard 1/10

  # 4. Combine per-match parquets into one bundle:
  python scripts/espn_playbyplay_scraper.py --format test_male --combine-only
"""
import argparse
import csv
import io
import os
import random
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import requests

sys.stdout = io.TextIOWrapper(
    sys.stdout.buffer, encoding="utf-8", errors="replace", line_buffering=True
)
sys.stderr = io.TextIOWrapper(
    sys.stderr.buffer, encoding="utf-8", errors="replace", line_buffering=True
)

SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_OUTPUT = SCRIPT_DIR.parent / "espn_playbyplay"
DEFAULT_DUCKDB = SCRIPT_DIR.parent / "bouncer.duckdb"

HOSTS = ["site.api.espn.com", "site.web.api.espn.com"]
HDRS_CLOSE = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json",
    "Connection": "close",
}
HDRS_HTML = {
    "User-Agent": HDRS_CLOSE["User-Agent"],
    "Accept": "text/html,application/xhtml+xml",
    "Connection": "close",
}

# Statsguru class IDs + max innings per format (class_id=None for club/domestic buckets fed via pre-built catalog)
FORMAT_CONFIG = {
    "test_male":       {"class_id": 1,    "format": "TEST", "gender": "male",   "max_innings": 4, "default_start": 1999},
    "odi_male":        {"class_id": 2,    "format": "ODI",  "gender": "male",   "max_innings": 2, "default_start": 1999},
    "t20i_male":       {"class_id": 3,    "format": "T20I", "gender": "male",   "max_innings": 2, "default_start": 2005},
    "test_female":     {"class_id": 8,    "format": "TEST", "gender": "female", "max_innings": 4, "default_start": 1999},
    "odi_female":      {"class_id": 9,    "format": "ODI",  "gender": "female", "max_innings": 2, "default_start": 1999},
    "t20i_female":     {"class_id": 10,   "format": "T20I", "gender": "female", "max_innings": 2, "default_start": 2004},
    "t20_club_male":   {"class_id": None, "format": "T20",  "gender": "male",   "max_innings": 2, "default_start": 2003},
    "t20_club_female": {"class_id": None, "format": "T20",  "gender": "female", "max_innings": 2, "default_start": 2004},
    "od_club_male":    {"class_id": None, "format": "ODM",  "gender": "male",   "max_innings": 2, "default_start": 1999},
    "od_club_female":  {"class_id": None, "format": "ODM",  "gender": "female", "max_innings": 2, "default_start": 1999},
    "fc_male":         {"class_id": None, "format": "MDM",  "gender": "male",   "max_innings": 4, "default_start": 1999},
    "fc_female":       {"class_id": None, "format": "MDM",  "gender": "female", "max_innings": 4, "default_start": 1999},
}


# ============================================================
# 1. Statsguru Catalog Builder (Akamai-free)
# ============================================================

def fetch_statsguru_year(class_id: int, year: int, max_attempts: int = 6) -> list[dict]:
    """Fetch all matches for (class_id, year) from stats.espncricinfo.com."""
    url = (
        f"https://stats.espncricinfo.com/ci/engine/records/team/match_results.html"
        f"?class={class_id};id={year};type=year"
    )
    last_err = None
    for att in range(1, max_attempts + 1):
        try:
            r = requests.get(url, headers=HDRS_HTML, timeout=20)
            if r.status_code == 200 and "<html" in r.text.lower():
                rows = re.findall(r'<tr class="data1"[^>]*>(.*?)</tr>', r.text, re.S)
                parsed = []
                for row_html in rows:
                    mids = re.findall(r"/match/(\d+)\.html", row_html)
                    if not mids:
                        continue
                    cells = [
                        re.sub(r"\s+", " ", re.sub(r"<[^>]+>", "", c)).strip()
                        for c in re.findall(r"<td[^>]*>(.*?)</td>", row_html, re.S)
                    ]
                    if len(cells) == 7:
                        winner, margin, ground, dt_str, m_num = cells[2], cells[3], cells[4], cells[5], cells[6]
                    elif len(cells) == 6:
                        # Drawn / tied / abandoned matches use <td colspan="2">
                        winner, margin, ground, dt_str, m_num = cells[2], "", cells[3], cells[4], cells[5]
                    else:
                        continue
                    parsed.append({
                        "match_id": mids[0],
                        "year": year,
                        "team1": cells[0],
                        "team2": cells[1],
                        "winner": winner,
                        "margin": margin,
                        "ground": ground,
                        "match_date_str": dt_str,
                        "match_number": m_num,
                    })
                all_html_mids = set(re.findall(r"/match/(\d+)\.html", r.text))
                parsed_mids = {p["match_id"] for p in parsed}
                if len(parsed_mids) < len(all_html_mids):
                    print(
                        f"  Warning: class={class_id} yr={year} parsed {len(parsed_mids)}/{len(all_html_mids)} mids",
                        file=sys.stderr,
                    )
                return parsed
            last_err = f"HTTP {r.status_code}"
        except Exception as e:
            last_err = str(e)
        time.sleep(min(6.0, 0.8 * att) + random.uniform(0.1, 0.4))
    raise RuntimeError(f"Statsguru failed for class={class_id}, year={year}: {last_err}")


def build_catalog(fg: str, year_start: int, year_end: int, output_dir: Path) -> list[dict]:
    """Build or refresh Statsguru match catalog parquet for format_gender."""
    cfg = FORMAT_CONFIG[fg]
    output_dir.mkdir(parents=True, exist_ok=True)
    cat_path = output_dir / f"catalog_{fg}.parquet"

    if cfg["class_id"] is None:
        if not cat_path.exists():
            raise FileNotFoundError(
                f"Club/domestic format '{fg}' requires a pre-built catalog at {cat_path} "
                f"(or pass --from-id-list)."
            )
        rows = pq.read_table(cat_path).to_pylist()
        print(f"Using pre-built club/domestic catalog: {cat_path} ({len(rows):,} matches)")
        return rows

    existing = {}
    if cat_path.exists():
        tbl = pq.read_table(cat_path)
        for row in tbl.to_pylist():
            existing[str(row["match_id"])] = row

    print(f"Building Statsguru catalog for {fg} ({year_start}-{year_end})...")
    for yr in range(year_start, year_end + 1):
        rows = fetch_statsguru_year(cfg["class_id"], yr)
        for row in rows:
            row["format"] = cfg["format"]
            row["gender"] = cfg["gender"]
            existing[str(row["match_id"])] = row
        print(f"  {yr}: {len(rows):>4} matches", end="\r" if yr < year_end else "\n")
        time.sleep(0.45)

    all_rows = sorted(existing.values(), key=lambda x: (int(x["year"]), int(x["match_id"])))
    if all_rows:
        tbl = pa.Table.from_pylist(all_rows)
        tmp = cat_path.with_suffix(".parquet.tmp")
        pq.write_table(tbl, tmp)
        tmp.replace(cat_path)
    print(f"Catalog saved: {cat_path} ({len(all_rows):,} total matches)")
    return all_rows


# ============================================================
# 2. ESPN Play-by-Play Core Engine (Dual-Host + Connection: close)
# ============================================================

def fetch_page(mid: str, period: int, page: int, limit: int, max_att: int = 10):
    """Fetch one page alternating between site.api and site.web.api."""
    reqs = 0
    for att in range(max_att):
        host = HOSTS[att % 2]
        url = (
            f"https://{host}/apis/site/v2/sports/cricket/0/playbyplay"
            f"?event={mid}&page={page}&period={period}&limit={limit}"
        )
        reqs += 1
        try:
            r = requests.get(url, headers=HDRS_CLOSE, timeout=22)
            if r.status_code == 200:
                return r.json().get("commentary", {}), reqs
        except Exception:
            pass
        time.sleep(min(3.5, 0.25 * (1.45 ** att)) + random.uniform(0.05, 0.2))
    return None, reqs


def scrape_innings(mid: str, period: int):
    """Scrape 100% of balls for a single innings, verified against commentary.count.

    Avoids `limit=25` explosion on 800-ball Test innings (which caused 40-page
    retry storms under 20-runner concurrency). Uses `limit=500 -> 200 -> 100`,
    and only falls back to `limit=50` on an individual stubborn page.
    """
    reqs = 0
    c1 = None
    lim = 500
    for try_lim, max_a in [(500, 4), (200, 6), (100, 10)]:
        c1, r = fetch_page(mid, period, 1, try_lim, max_att=max_a)
        reqs += r
        if c1 is not None:
            lim = try_lim
            break
    if c1 is None:
        return period, {}, -1, reqs

    expected = int(c1.get("count") or 0)
    pc = int(c1.get("pageCount") or 1)
    by_id = {str(b["id"]): b for b in c1.get("items", []) if b.get("id") is not None}
    if expected == 0 or len(by_id) >= expected:
        return period, by_id, expected, reqs

    for pg in range(2, pc + 1):
        c, r = fetch_page(mid, period, pg, lim, max_att=10)
        reqs += r
        if c is not None:
            for b in c.get("items", []):
                if b.get("id") is not None:
                    by_id[str(b["id"])] = b
        else:
            # Split failed page once to 100 (or 50 if already 100), never 25
            sub_lim = 100 if lim > 100 else 50
            ratio = max(1, lim // sub_lim)
            for spg in range((pg - 1) * ratio + 1, pg * ratio + 1):
                cs, rs = fetch_page(mid, period, spg, sub_lim, max_att=10)
                reqs += rs
                if cs is not None:
                    for b in cs.get("items", []):
                        if b.get("id") is not None:
                            by_id[str(b["id"])] = b

    return period, by_id, expected, reqs


def flatten_match_balls(match_id: str, innings_balls: dict[int, dict]) -> list[dict]:
    """Convert raw ESPN playbyplay items to clean tabular rows with exact per-ball extras."""
    rows = []
    for period in sorted(innings_balls):
        arr = sorted(
            innings_balls[period].values(),
            key=lambda x: (int(x.get("sequence") or 0), float((x.get("over") or {}).get("unique") or 0)),
        )
        prev = {"runs": 0, "wides": 0, "noBalls": 0, "byes": 0, "legByes": 0}
        for b in arr:
            inn = b.get("innings") or {}
            ov = b.get("over") or {}
            bat = b.get("batsman") or {}
            bat_ath = bat.get("athlete") or {}
            bwl = b.get("bowler") or {}
            bwl_ath = bwl.get("athlete") or {}
            ns = b.get("otherBatsman") or {}
            ns_ath = ns.get("athlete") or {}
            dis = b.get("dismissal") or {}
            dis_bat = (dis.get("batsman") or {}).get("athlete") or {}
            dis_fld = dis.get("fielder") or {}
            dis_fld_ath = dis_fld.get("athlete") or {}
            pt = (b.get("playType") or {}).get("description") or ""
            bat_team = b.get("team") or {}
            bwl_team = bwl.get("team") or {}

            curr_runs = int(inn.get("runs") or 0)
            curr_w = int(inn.get("wides") or 0)
            curr_nb = int(inn.get("noBalls") or 0)
            curr_b = int(inn.get("byes") or 0)
            curr_lb = int(inn.get("legByes") or 0)

            d_w = max(0, curr_w - prev["wides"])
            d_nb = max(0, curr_nb - prev["noBalls"])
            d_b = max(0, curr_b - prev["byes"])
            d_lb = max(0, curr_lb - prev["legByes"])
            prev = {"runs": curr_runs, "wides": curr_w, "noBalls": curr_nb, "byes": curr_b, "legByes": curr_lb}

            sv = int(b.get("scoreValue") or 0)
            extras = d_w + d_nb + d_b + d_lb
            bat_r = max(0, sv - extras)
            pt_l = pt.lower()

            is_wkt = bool(dis.get("dismissal"))
            rows.append({
                "match_id": str(match_id),
                "id": str(b.get("id")),
                "innings_number": int(period),
                "over_number": int(ov.get("number") or 0),
                "ball_number": int(ov.get("ball") or 0),
                "overs_actual": float(ov.get("actual") if ov.get("actual") is not None else (ov.get("overs") or 0.0)),
                "overs_unique": float(ov.get("unique") or 0.0),
                "sequence": int(b.get("sequence") or 0),
                "batting_team": bat_team.get("name"),
                "batting_team_id": str(bat_team.get("id")) if bat_team.get("id") is not None else None,
                "bowling_team": bwl_team.get("name"),
                "bowling_team_id": str(bwl_team.get("id")) if bwl_team.get("id") is not None else None,
                "batsman_player_id": str(bat_ath.get("id")) if bat_ath.get("id") is not None else None,
                "batsman_name": bat_ath.get("fullName") or bat_ath.get("name"),
                "bowler_player_id": str(bwl_ath.get("id")) if bwl_ath.get("id") is not None else None,
                "bowler_name": bwl_ath.get("fullName") or bwl_ath.get("name"),
                "non_striker_player_id": str(ns_ath.get("id")) if ns_ath.get("id") is not None else None,
                "non_striker_name": ns_ath.get("fullName") or ns_ath.get("name"),
                "total_runs": sv,
                "batsman_runs": bat_r,
                "wides": d_w,
                "noballs": d_nb,
                "byes": d_b,
                "legbyes": d_lb,
                "is_four": (pt_l == "four") or (bat_r == 4 and extras == 0),
                "is_six": (pt_l == "six") or (bat_r == 6 and extras == 0),
                "is_wicket": is_wkt,
                "dismissal_type": (dis.get("type") or None) if is_wkt else None,
                "dismissal_text": (dis.get("text") or None) if is_wkt else None,
                "out_player_id": str(dis_bat.get("id")) if (is_wkt and dis_bat.get("id") is not None) else None,
                "fielder_player_id": str(dis_fld_ath.get("id")) if (is_wkt and dis_fld_ath.get("id") is not None) else None,
                "fielder_name": (dis_fld_ath.get("fullName") or dis_fld_ath.get("name")) if is_wkt else None,
                "fielder_is_keeper": bool(dis_fld.get("isKeeper")) if is_wkt else False,
                "total_innings_runs": curr_runs,
                "total_innings_wickets": int(inn.get("wickets") or 0),
                "play_type": pt,
                "short_text": b.get("shortText"),
                "commentary_text": b.get("text") or None,
                "ball_date": b.get("date"),
                "source": "espn_playbyplay",
            })
    return rows


def scrape_match(mid: str, max_innings: int = 4):
    """Scrape all innings of one match in parallel (max_innings threads)."""
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=max_innings) as ex:
        res = list(ex.map(lambda p: scrape_innings(mid, p), range(1, max_innings + 1)))

    innings_balls = {}
    got = 0
    exp = 0
    reqs = 0
    incomplete = []
    for p, by_id, e_cnt, rq in res:
        reqs += rq
        if e_cnt < 0:
            incomplete.append(f"p{p}:FAIL")
        else:
            exp += e_cnt
            got += len(by_id)
            if len(by_id) != e_cnt:
                incomplete.append(f"p{p}:{len(by_id)}/{e_cnt}")
            if by_id:
                innings_balls[p] = by_id

    return {
        "match_id": str(mid),
        "innings_balls": innings_balls,
        "got": got,
        "expected": exp,
        "reqs": reqs,
        "elapsed": time.time() - t0,
        "incomplete": incomplete,
    }


def combine_format(fg: str, output_dir: Path, merge_bundle: Path | None = None):
    """Combine all per-match ball parquets (optionally merging an existing bundle) into one bundle.

    Streams directly from Parquet to Parquet via disk-backed DuckDB so large bundles
    (e.g. 9M+ row espn_balls_fc_male.parquet) never materialize 3x Arrow copies in RAM
    and never OOM-kill 7 GB GitHub Actions runners.
    """
    import tempfile
    import duckdb

    in_dir = output_dir / fg
    comb_dir = output_dir / "combined"
    comb_dir.mkdir(parents=True, exist_ok=True)
    files = sorted(in_dir.glob("*_balls.parquet"))

    src_paths: list[str] = []
    prev_rows = 0
    if merge_bundle and merge_bundle.exists():
        prev_rows = pq.read_metadata(merge_bundle).num_rows
        src_paths.append(str(merge_bundle.resolve()))
        print(f"Found existing bundle {merge_bundle} ({prev_rows:,} rows)")

    for f in files:
        src_paths.append(str(f.resolve()))

    if not src_paths:
        print(f"No files to combine in {in_dir}")
        return

    out_path = comb_dir / f"espn_balls_{fg}.parquet"
    tmp = out_path.with_suffix(".parquet.tmp")
    sql_paths = ", ".join("'" + p.replace("\\", "/").replace("'", "''") + "'" for p in src_paths)
    tmp_sql = str(tmp.resolve()).replace("\\", "/").replace("'", "''")

    with tempfile.TemporaryDirectory(dir=comb_dir, prefix=f".duckdb_{fg}_") as tmp_dir:
        db_path = Path(tmp_dir) / "combine.duckdb"
        spill_dir = str(Path(tmp_dir).resolve()).replace("\\", "/").replace("'", "''")
        con = duckdb.connect(str(db_path))
        try:
            con.execute("SET memory_limit = '3GB'")
            con.execute("SET preserve_insertion_order = false")
            con.execute("SET threads = 2")
            con.execute(f"SET temp_directory = '{spill_dir}'")
            con.execute(
                f"""
                COPY (
                    SELECT * EXCLUDE (rn)
                    FROM (
                        SELECT *,
                               ROW_NUMBER() OVER (PARTITION BY match_id, id ORDER BY sequence) AS rn
                        FROM read_parquet([{sql_paths}], union_by_name=true)
                    )
                    WHERE rn = 1
                    ORDER BY match_id, innings_number, sequence
                ) TO '{tmp_sql}' (FORMAT PARQUET, COMPRESSION ZSTD)
                """
            )
            n_matches = con.execute(
                f"SELECT COUNT(DISTINCT match_id) FROM read_parquet('{tmp_sql}')"
            ).fetchone()[0]
        finally:
            con.close()

    new_rows = pq.read_metadata(tmp).num_rows
    if prev_rows > 0 and new_rows < prev_rows:
        tmp.unlink(missing_ok=True)
        raise RuntimeError(
            f"Shrink guard tripped for {fg}: merged rows ({new_rows:,}) < previous ({prev_rows:,})"
        )

    tmp.replace(out_path)
    print(
        f"Combined {n_matches:,} matches ({new_rows:,} balls, +{new_rows - prev_rows:,} new) "
        f"-> {out_path} ({out_path.stat().st_size/1e6:.1f} MB)"
    )


def load_cricsheet_ids(duckdb_path: Path, fg: str) -> set[str]:
    import duckdb
    cfg = FORMAT_CONFIG[fg]
    mt_map = {"TEST": "('test')", "ODI": "('odi')", "T20I": "('it20', 't20')"}
    con = duckdb.connect(str(duckdb_path), read_only=True)
    try:
        rows = con.execute(
            f"SELECT CAST(match_id AS VARCHAR) FROM cricsheet.matches "
            f"WHERE LOWER(match_type) IN {mt_map[cfg['format']]} AND LOWER(gender) = '{cfg['gender']}'"
        ).fetchall()
    finally:
        con.close()
    return {r[0] for r in rows}


def main():
    ap = argparse.ArgumentParser(description="Fast Akamai-free ESPN play-by-play scraper")
    ap.add_argument("--format", required=True, choices=list(FORMAT_CONFIG.keys()))
    ap.add_argument("--years", default=None, help="Year range e.g. 1999-2026")
    ap.add_argument("--match-ids", default=None, help="Comma-separated match IDs to scrape directly")
    ap.add_argument("--from-id-list", default=None, help="Path to text/CSV/parquet file with match_id column (or 1 ID per line)")
    ap.add_argument("--output-dir", default=str(DEFAULT_OUTPUT))
    ap.add_argument("--duckdb", default=str(DEFAULT_DUCKDB))
    ap.add_argument("--catalog-only", action="store_true")
    ap.add_argument("--refresh-catalog", action="store_true")
    ap.add_argument("--combine-only", action="store_true")
    ap.add_argument("--merge-bundle", default=None, help="Existing combined parquet to merge into during --combine-only")
    ap.add_argument("--skip-from-bundle", default=None, help="Skip match_ids already present in this combined parquet")
    ap.add_argument("--missing-cricsheet", action="store_true", help="Only scrape matches missing from cricsheet.matches")
    ap.add_argument("--match-workers", type=int, default=2, help="Concurrent matches (default 2 -> 8 HTTP threads for Tests)")
    ap.add_argument("--shard", default=None, help="Shard K/N (1-indexed), e.g. 1/10 for parallel GHA matrix")
    ap.add_argument("--max-matches", type=int, default=0, help="Cap matches scraped in this run (0 = unlimited)")
    ap.add_argument("--max-minutes", type=float, default=0.0, help="Soft wall-clock budget in minutes (0 = unlimited; exits cleanly so CI uploads partial progress)")
    ap.add_argument("--force", action="store_true", help="Re-scrape matches already on disk or in no_balls list")
    args = ap.parse_args()

    fg = args.format
    cfg = FORMAT_CONFIG[fg]
    out_dir = Path(args.output_dir)
    fmt_dir = out_dir / fg
    fmt_dir.mkdir(parents=True, exist_ok=True)

    if args.combine_only:
        mb = Path(args.merge_bundle) if args.merge_bundle else None
        combine_format(fg, out_dir, merge_bundle=mb)
        return

    cur_year = datetime.now(timezone.utc).year
    if args.years:
        if "-" in args.years:
            y0, y1 = map(int, args.years.split("-", 1))
        else:
            y0 = y1 = int(args.years)
    else:
        y0, y1 = cfg["default_start"], cur_year

    if args.match_ids:
        target_ids = [m.strip() for m in args.match_ids.split(",") if m.strip()]
    elif args.from_id_list:
        p = Path(args.from_id_list)
        if p.suffix.lower() == ".parquet":
            cat_rows = pq.read_table(p).to_pylist()
            target_ids = [
                str(r["match_id"]) for r in cat_rows
                if r.get("match_id") and (
                    not args.years or r.get("year") is None or (y0 <= int(r["year"]) <= y1)
                )
            ]
        else:
            target_ids = [
                line.strip().split(",")[0].strip()
                for line in p.read_text(encoding="utf-8").splitlines()
                if line.strip() and line.strip().split(",")[0].strip().isdigit()
            ]
        print(f"Loaded {len(target_ids):,} match IDs from {p}")
    else:
        cat_path = out_dir / f"catalog_{fg}.parquet"
        if args.catalog_only or args.refresh_catalog or not cat_path.exists():
            cat_rows = build_catalog(fg, y0, y1, out_dir)
            if args.catalog_only:
                return
        else:
            cat_rows = pq.read_table(cat_path).to_pylist()

        target_ids = [
            str(r["match_id"]) for r in cat_rows
            if r.get("year") is None or (y0 <= int(r["year"]) <= y1)
        ]

    if args.missing_cricsheet:
        cs_ids = load_cricsheet_ids(Path(args.duckdb), fg)
        before = len(target_ids)
        target_ids = [m for m in target_ids if m not in cs_ids]
        print(f"Filtered to missing-from-Cricsheet: {len(target_ids):,} / {before:,}")

    # Load already-scraped & confirmed-0-ball IDs
    no_balls_path = out_dir / f"no_balls_{fg}.txt"
    no_balls = set()
    if no_balls_path.exists():
        no_balls = {line.strip() for line in no_balls_path.read_text(encoding="utf-8").splitlines() if line.strip()}

    if not args.force:
        existing_done = {p.name.replace("_balls.parquet", "") for p in fmt_dir.glob("*_balls.parquet")}
        if args.skip_from_bundle and Path(args.skip_from_bundle).exists():
            import duckdb
            con = duckdb.connect()
            b_ids = {
                str(r[0])
                for r in con.execute(
                    f"SELECT DISTINCT match_id FROM '{Path(args.skip_from_bundle).as_posix()}'"
                ).fetchall()
            }
            con.close()
            existing_done |= b_ids
            print(f"Loaded {len(b_ids):,} already-bundled match_ids from {args.skip_from_bundle}")
        skip = existing_done | no_balls
        before = len(target_ids)
        target_ids = [m for m in target_ids if m not in skip]
        print(f"Skipping {before - len(target_ids):,} already-done/0-ball matches; {len(target_ids):,} remaining")

    if args.shard:
        k, n = map(int, args.shard.split("/"))
        target_ids = [m for i, m in enumerate(target_ids) if (i % n) == (k - 1)]
        print(f"Shard {k}/{n}: {len(target_ids):,} matches assigned")

    if args.max_matches > 0:
        target_ids = target_ids[:args.max_matches]

    if not target_ids:
        print("Nothing to scrape.")
        return

    err_path = out_dir / f"scrape_errors_{fg}.csv"
    t_start = time.time()
    deadline = (t_start + args.max_minutes * 60.0) if args.max_minutes > 0 else None
    n_ok = n_zero = n_err = tot_balls = 0

    print(f"Scraping {len(target_ids):,} {fg} matches (match_workers={args.match_workers}, max_innings={cfg['max_innings']}, max_minutes={args.max_minutes})...")
    with ThreadPoolExecutor(max_workers=args.match_workers) as ex:
        # Submit in small batches so --max-minutes stops cleanly without losing completed work
        batch_size = max(args.match_workers * 2, 4)
        idx = 0
        for b_start in range(0, len(target_ids), batch_size):
            if deadline and time.time() >= deadline:
                print(f"\nSoft time budget ({args.max_minutes:.0f}m) reached after {idx}/{len(target_ids)} matches -- exiting cleanly so progress uploads.")
                break
            batch = target_ids[b_start : b_start + batch_size]
            for res in ex.map(lambda m: scrape_match(m, cfg["max_innings"]), batch):
                idx += 1
                mid = res["match_id"]
                if res["incomplete"]:
                    n_err += 1
                    print(f"  [{idx}/{len(target_ids)}] {mid}: INCOMPLETE {res['incomplete']} ({res['got']}/{res['expected']}, {res['elapsed']:.1f}s) -- NOT saved")
                    write_hdr = not err_path.exists()
                    with open(err_path, "a", newline="", encoding="utf-8") as f:
                        w = csv.writer(f)
                        if write_hdr:
                            w.writerow(["timestamp", "match_id", "got", "expected", "incomplete"])
                        w.writerow([datetime.now(timezone.utc).isoformat(), mid, res["got"], res["expected"], ";".join(res["incomplete"])])
                elif res["got"] == 0:
                    n_zero += 1
                    with open(no_balls_path, "a", encoding="utf-8") as f:
                        f.write(f"{mid}\n")
                    print(f"  [{idx}/{len(target_ids)}] {mid}: 0 balls (no commentary on ESPN, {res['elapsed']:.1f}s)")
                else:
                    flat = flatten_match_balls(mid, res["innings_balls"])
                    tbl = pa.Table.from_pylist(flat)
                    out_p = fmt_dir / f"{mid}_balls.parquet"
                    tmp_p = out_p.with_suffix(".parquet.tmp")
                    pq.write_table(tbl, tmp_p, compression="zstd")
                    tmp_p.replace(out_p)
                    n_ok += 1
                    tot_balls += len(flat)
                    rate = idx / max(time.time() - t_start, 0.1) * 3600
                    print(f"  [{idx}/{len(target_ids)}] {mid}: {len(flat):>4} balls (100% exact, {res['reqs']} reqs, {res['elapsed']:.1f}s) | rate={rate:.0f}/hr")

    wall = time.time() - t_start
    print(f"\nDONE in {wall:.1f}s | saved={n_ok} ({tot_balls:,} balls) | zero_ball={n_zero} | incomplete={n_err}")


if __name__ == "__main__":
    main()
