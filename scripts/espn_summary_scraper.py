#!/usr/bin/env python3
"""
Akamai-free ESPN Cricket Match Summary, Squads & Metadata Scraper.

Fetches rich match metadata (venue, city, country, toss, result, series/event,
officials, Player of the Match) and full Playing XIs / player batting & bowling
styles via ESPN's public site API:
    https://site.api.espn.com/apis/site/v2/sports/cricket/{series_id}/summary?event={match_id}
alternating with site.web.api.espn.com with Connection: close (zero Akamai,
no browser required).

Pairs with espn_playbyplay_scraper.py (Tier 1 universal ball-by-ball) and
cricinfo_scraper.py (Tier 2 Hawkeye enrichment) to provide 100% Cricinfo-native
match, squad, and player metadata without Cricsheet.

Usage:
    # Smoke test a single match
    python scripts/espn_summary_scraper.py --pairs 1223867:1223869 --output-dir espn_playbyplay/summary

    # Backfill from fixtures.parquet with sharding & time budget
    python scripts/espn_summary_scraper.py --from-fixtures cricinfo/fixtures.parquet \
        --skip-from-bundle espn_playbyplay/combined/espn_matches.parquet \
        --shard 1/10 --max-minutes 180 --output-dir espn_playbyplay/summary

    # Combine & deduplicate shards into release bundles
    python scripts/espn_summary_scraper.py --combine-only \
        --merge-dir espn_playbyplay/combined --output-dir espn_playbyplay/summary
"""

import argparse
import re
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import requests

HOSTS = [
    "https://site.api.espn.com",
    "https://site.web.api.espn.com",
]
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "application/json",
    "Connection": "close",
}


def fetch_summary(series_id: str, match_id: str, max_att: int = 8) -> dict | None:
    """Fetch ESPN summary JSON with dual-host failover and Connection: close."""
    path = f"/apis/site/v2/sports/cricket/{series_id}/summary?event={match_id}"
    for att in range(max_att):
        url = HOSTS[att % len(HOSTS)] + path
        try:
            r = requests.get(url, headers=HEADERS, timeout=25)
            if r.status_code == 200:
                return r.json()
            if r.status_code in (400, 404):
                return None
            time.sleep(min(0.4 * (att + 1), 3.0))
        except Exception:
            time.sleep(min(0.5 * (att + 1), 3.0))
    return None


def _parse_toss(notes: list) -> tuple[str | None, str | None, str | None]:
    """Extract raw toss text, toss winner, and toss decision from notes."""
    for n in notes or []:
        txt = (n.get("text") if isinstance(n, dict) else str(n)) or ""
        if "elected to" in txt.lower() or "won the toss" in txt.lower():
            m = re.match(r"^\s*(.+?)(?:,\s*who\s+won\s+the\s+toss|\s+won\s+the\s+toss|\s+elected\s+to)\b", txt, re.I)
            winner = m.group(1).strip(" ,.") if m else None
            tl = txt.lower()
            decision = "bat" if ("bat" in tl and "field" not in tl and "bowl" not in tl) else (
                "field" if ("field" in tl or "bowl" in tl) else None
            )
            return txt.strip(), winner, decision
    return None, None, None


def parse_summary(series_id: str, match_id: str, d: dict, fmt_hint: str | None = None, gender_hint: str | None = None):
    """Parse ESPN summary JSON into (match_row, squad_rows, player_rows)."""
    header = d.get("header") or {}
    comps = header.get("competitions") or []
    comp = comps[0] if comps else {}
    cls = comp.get("class") or {}
    status = comp.get("status") or {}
    status_type = status.get("type") or {}
    leagues = header.get("leagues") or []
    league = leagues[0] if leagues else {}

    game_info = d.get("gameInfo") or {}
    venue = game_info.get("venue") or {}
    addr = venue.get("address") or {}
    officials = game_info.get("officials") or []

    competitors = comp.get("competitors") or []
    t1 = competitors[0] if len(competitors) >= 1 else {}
    t2 = competitors[1] if len(competitors) >= 2 else {}
    t1_team = t1.get("team") or {}
    t2_team = t2.get("team") or {}

    winner_id = None
    winner_name = None
    for c in competitors:
        if str(c.get("winner", "")).lower() == "true":
            ct = c.get("team") or {}
            winner_id = str(ct.get("id")) if ct.get("id") is not None else None
            winner_name = ct.get("name") or ct.get("displayName")

    # Officials (umpires / referee)
    ump1 = officials[0].get("displayName") if len(officials) >= 1 else None
    ump2 = officials[1].get("displayName") if len(officials) >= 2 else None
    tv_ump = officials[2].get("displayName") if len(officials) >= 3 else None
    referee = officials[3].get("displayName") if len(officials) >= 4 else None

    # Player of the Match
    potm_id = None
    potm_name = None
    for fa in status.get("featuredAthletes") or []:
        ath = fa.get("athlete") or {}
        if ath.get("id"):
            potm_id = str(ath["id"])
            potm_name = ath.get("fullName") or ath.get("displayName") or ath.get("name")
            break

    notes = d.get("notes") or comp.get("notes") or []
    toss_text, toss_winner, toss_decision = _parse_toss(notes)

    start_date_raw = comp.get("date") or ""
    start_date = start_date_raw.split("T")[0] if "T" in start_date_raw else (start_date_raw[:10] or None)
    end_date_raw = comp.get("endDate") or ""
    end_date = end_date_raw.split("T")[0] if "T" in end_date_raw else (end_date_raw[:10] or None)

    match_row = {
        "match_id": str(match_id),
        "series_id": str(series_id),
        "series_name": league.get("name") or league.get("shortName") or header.get("name"),
        "season": str((header.get("season") or {}).get("year") or "") or None,
        "format": cls.get("eventType") or cls.get("generalClassCard") or fmt_hint,
        "class_name": cls.get("name"),
        "international_class_id": str(cls.get("internationalClassId")) if cls.get("internationalClassId") is not None else None,
        "general_class_id": str(cls.get("generalClassId")) if cls.get("generalClassId") is not None else None,
        "gender": gender_hint,
        "description": comp.get("description"),
        "start_date": start_date,
        "end_date": end_date,
        "neutral_site": bool(comp.get("neutralSite")),
        "limited_overs": bool(comp.get("limitedOvers")),
        "status_state": status_type.get("state"),
        "status_desc": status_type.get("description") or status.get("summary"),
        "status_detail": status_type.get("detail") or status.get("summary"),
        "venue_id": str(venue.get("id")) if venue.get("id") is not None else None,
        "venue_name": venue.get("fullName") or venue.get("shortName"),
        "city": addr.get("city"),
        "country": addr.get("country"),
        "team1_id": str(t1_team.get("id")) if t1_team.get("id") is not None else None,
        "team1_name": t1_team.get("name") or t1_team.get("displayName"),
        "team1_home_away": t1.get("homeAway"),
        "team2_id": str(t2_team.get("id")) if t2_team.get("id") is not None else None,
        "team2_name": t2_team.get("name") or t2_team.get("displayName"),
        "team2_home_away": t2.get("homeAway"),
        "winner_team_id": winner_id,
        "winner_team_name": winner_name,
        "toss_text": toss_text,
        "toss_winner": toss_winner,
        "toss_decision": toss_decision,
        "umpire1": ump1,
        "umpire2": ump2,
        "tv_umpire": tv_ump,
        "match_referee": referee,
        "potm_player_id": potm_id,
        "potm_player_name": potm_name,
        "source": "espn_summary",
    }

    squad_rows = []
    player_rows = []
    for ros in d.get("rosters") or []:
        rteam = ros.get("team") or {}
        tid = str(rteam.get("id")) if rteam.get("id") is not None else None
        tname = rteam.get("name") or rteam.get("displayName")
        for idx, entry in enumerate(ros.get("roster") or [], start=1):
            ath = entry.get("athlete") or {}
            pid = str(ath.get("id")) if ath.get("id") is not None else None
            if not pid:
                continue
            bat_style = None
            bowl_style = None
            for st in ath.get("style") or []:
                st_type = (st.get("type") or "").lower()
                st_desc = st.get("description") or st.get("shortDescription")
                if "bat" in st_type:
                    bat_style = st_desc
                elif "bowl" in st_type:
                    bowl_style = st_desc
            squad_rows.append({
                "match_id": str(match_id),
                "team_id": tid,
                "team_name": tname,
                "player_id": pid,
                "player_name": ath.get("fullName") or ath.get("displayName") or ath.get("name"),
                "short_name": ath.get("shortName") or ath.get("displayName"),
                "is_captain": bool(entry.get("captain")),
                "is_keeper": bool(entry.get("keeper") or entry.get("isKeeper")),
                "is_starter": bool(entry.get("starter", True)),
                "batting_order_hint": idx,
            })
            player_rows.append({
                "player_id": pid,
                "full_name": ath.get("fullName") or ath.get("name"),
                "display_name": ath.get("displayName") or ath.get("name"),
                "short_name": ath.get("shortName"),
                "batting_style": bat_style,
                "bowling_style": bowl_style,
                "country_team": tname,
            })

    return match_row, squad_rows, player_rows


def combine_summaries(out_dir: Path, merge_dir: Path | None = None):
    """Deduplicate and merge match, squad, and player summary parquets."""
    import duckdb

    comb_dir = merge_dir or (out_dir / "combined")
    comb_dir.mkdir(parents=True, exist_ok=True)

    specs = [
        ("espn_matches", "*_matches.parquet", "match_id", "match_id"),
        ("espn_squads", "*_squads.parquet", "match_id, player_id", "match_id, team_id, batting_order_hint"),
        ("espn_players", "*_players.parquet", "player_id", "player_id"),
    ]
    for stem, pattern, pk, order_by in specs:
        shard_files = sorted(out_dir.glob(pattern))
        prev_file = comb_dir / f"{stem}.parquet"
        tables = []
        prev_rows = 0
        if prev_file.exists():
            t_prev = pq.read_table(prev_file)
            prev_rows = t_prev.num_rows
            tables.append(t_prev)
        for sf in shard_files:
            tables.append(pq.read_table(sf))
        if not tables:
            print(f"{stem}: nothing to combine")
            continue
        combined = pa.concat_tables(tables, promote_options="permissive")
        con = duckdb.connect()
        con.register("raw_tbl", combined)
        dedup = con.execute(f"""
            SELECT * EXCLUDE (rn)
            FROM (
                SELECT *, ROW_NUMBER() OVER (PARTITION BY {pk} ORDER BY {order_by}) AS rn
                FROM raw_tbl
            )
            WHERE rn = 1
            ORDER BY {order_by}
        """).to_arrow_table()
        con.close()
        if prev_rows > 0 and dedup.num_rows < prev_rows:
            raise RuntimeError(f"Shrink guard tripped on {stem}: {dedup.num_rows:,} < {prev_rows:,}")
        out_p = comb_dir / f"{stem}.parquet"
        tmp_p = out_p.with_suffix(".parquet.tmp")
        pq.write_table(dedup, tmp_p, compression="zstd")
        tmp_p.replace(out_p)
        print(f"Combined {stem}: {dedup.num_rows:,} rows ({out_p.stat().st_size / 1e6:.2f} MB) -> {out_p}")


def main():
    ap = argparse.ArgumentParser(description="Akamai-free ESPN match summary & squads scraper")
    ap.add_argument("--pairs", default=None, help="Comma-separated series_id:match_id pairs (smoke test)")
    ap.add_argument("--from-fixtures", default=None, help="Path to fixtures.parquet with series_id, match_id")
    ap.add_argument("--days", type=int, default=0, help="Only scrape finished fixtures within last N days (0 = all)")
    ap.add_argument("--skip-from-bundle", default=None, help="Existing espn_matches.parquet to skip already-scraped match_ids")
    ap.add_argument("--shard", default=None, help="Shard K/N (1-indexed)")
    ap.add_argument("--workers", type=int, default=6, help="Concurrent HTTP workers (default 6)")
    ap.add_argument("--max-minutes", type=float, default=0.0, help="Soft wall-clock budget in minutes")
    ap.add_argument("--shard-tag", default="shard", help="Output filename prefix for this shard")
    ap.add_argument("--output-dir", default="espn_playbyplay/summary", help="Output directory")
    ap.add_argument("--combine-only", action="store_true", help="Combine shards into final bundles")
    ap.add_argument("--merge-dir", default=None, help="Directory holding existing combined bundles to merge into")
    args = ap.parse_args()

    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    if args.combine_only:
        combine_summaries(out_dir, Path(args.merge_dir) if args.merge_dir else None)
        return

    targets = []  # list of (series_id, match_id, fmt, gender)
    if args.pairs:
        for item in args.pairs.split(","):
            sid, mid = item.strip().split(":", 1)
            targets.append((sid.strip(), mid.strip(), None, None))
    elif args.from_fixtures:
        import duckdb
        con = duckdb.connect()
        date_cond = ""
        if args.days > 0:
            date_cond = f"AND TRY_CAST(SUBSTR(CAST(start_date AS VARCHAR), 1, 10) AS DATE) >= CURRENT_DATE - INTERVAL '{args.days}' DAY"
        rows = con.execute(f"""
            SELECT DISTINCT CAST(series_id AS VARCHAR), CAST(match_id AS VARCHAR),
                   CAST(format AS VARCHAR), CAST(gender AS VARCHAR)
            FROM read_parquet('{Path(args.from_fixtures).as_posix()}')
            WHERE series_id IS NOT NULL AND match_id IS NOT NULL
              AND UPPER(COALESCE(status, '')) IN ('POST', 'FINISHED', 'RESULT', 'COMPLETE')
              {date_cond}
            ORDER BY 2
        """).fetchall()
        con.close()
        targets = [(str(r[0]), str(r[1]), r[2], r[3]) for r in rows]
        print(f"Loaded {len(targets):,} finished fixture pairs from {args.from_fixtures}")

    if args.skip_from_bundle and Path(args.skip_from_bundle).exists():
        import duckdb
        con = duckdb.connect()
        done = {str(r[0]) for r in con.execute(f"SELECT DISTINCT match_id FROM read_parquet('{Path(args.skip_from_bundle).as_posix()}')").fetchall()}
        con.close()
        before = len(targets)
        targets = [t for t in targets if t[1] not in done]
        print(f"Skipped {before - len(targets):,} already-bundled matches; {len(targets):,} remaining")

    if args.shard:
        k, n = map(int, args.shard.split("/"))
        targets = [t for i, t in enumerate(targets) if (i % n) == (k - 1)]
        args.shard_tag = f"s{k}_of_{n}"
        print(f"Shard {k}/{n}: {len(targets):,} matches assigned")

    if not targets:
        print("Nothing to scrape.")
        return

    t0 = time.time()
    deadline = (t0 + args.max_minutes * 60.0) if args.max_minutes > 0 else None
    matches_out, squads_out, players_out = [], [], []
    n_ok = n_fail = 0

    def _work(t):
        sid, mid, fmt, gnd = t
        d = fetch_summary(sid, mid)
        if d is None:
            return None
        return parse_summary(sid, mid, d, fmt, gnd)

    batch_size = max(args.workers * 4, 20)
    with ThreadPoolExecutor(max_workers=args.workers) as ex:
        for i in range(0, len(targets), batch_size):
            if deadline and time.time() >= deadline:
                print(f"Soft budget ({args.max_minutes:.0f}m) reached after {i}/{len(targets)} -- saving progress.")
                break
            batch = targets[i : i + batch_size]
            for res in ex.map(_work, batch):
                if res is None:
                    n_fail += 1
                else:
                    m_row, sq_rows, pl_rows = res
                    matches_out.append(m_row)
                    squads_out.extend(sq_rows)
                    players_out.extend(pl_rows)
                    n_ok += 1
            if (i + len(batch)) % 100 == 0 or (i + len(batch)) >= len(targets):
                rate = (n_ok + n_fail) / max(time.time() - t0, 0.1) * 3600
                print(f"  [{i + len(batch)}/{len(targets)}] ok={n_ok} fail={n_fail} squads={len(squads_out):,} | {rate:.0f}/hr")

    if matches_out:
        pq.write_table(pa.Table.from_pylist(matches_out), out_dir / f"{args.shard_tag}_matches.parquet", compression="zstd")
    if squads_out:
        pq.write_table(pa.Table.from_pylist(squads_out), out_dir / f"{args.shard_tag}_squads.parquet", compression="zstd")
    if players_out:
        pq.write_table(pa.Table.from_pylist(players_out), out_dir / f"{args.shard_tag}_players.parquet", compression="zstd")
    print(f"DONE in {time.time() - t0:.1f}s | matches={n_ok:,} squads={len(squads_out):,} fail={n_fail:,}")


if __name__ == "__main__":
    main()
