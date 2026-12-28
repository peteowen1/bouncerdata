#!/usr/bin/env python3
"""
Akamai-Free Daily ESPN Cricket Match Discovery via Scoreboard Header API.

Queries ESPN's public scoreboard header endpoint across the last N days:
    https://site.web.api.espn.com/apis/v2/scoreboard/header?sport=cricket&lang=en&region=us&dates=YYYYMMDD
Zero browser, zero Akamai, zero dependency on Playwright-scraped fixtures.parquet.

Outputs:
  - A unified `recent_fixtures.parquet` compatible with espn_summary_scraper.py
    (--from-fixtures) carrying (series_id, match_id, series_name, format, gender,
    bucket, status, start_date).
  - Per-bucket ID lists (`recent_ids_{bucket}.txt`) for espn_playbyplay_scraper.py
    (--from-id-list).

Usage:
    python scripts/espn_scoreboard_discover.py --days 14 --output-dir espn_playbyplay/recent
"""

import argparse
import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import requests

URL = "https://site.web.api.espn.com/apis/v2/scoreboard/header"
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "application/json",
    "Connection": "close",
}
WOMEN_RE = re.compile(r"\b(women'?s?|wpl|wbbl|wt20|wodi|wtest|ladies|girls|under-19 women)\b", re.I)


def classify_event(lg: dict, ev: dict) -> tuple[str, str, str]:
    """Return (canonical_format, gender, bucket) for an ESPN scoreboard event."""
    lg_name = lg.get("name") or ""
    ev_name = ev.get("name") or ""
    cls = ev.get("class") or {}
    intl_id = str(cls.get("internationalClassId") or "")
    ev_type = (cls.get("eventType") or cls.get("generalClassCard") or ev.get("eventType") or "").lower()
    cls_name = (cls.get("name") or "").lower()

    # Exact international class IDs from ESPN/Cricinfo
    if intl_id == "1":
        return "test", "male", "test_male"
    if intl_id == "2":
        return "odi", "male", "odi_male"
    if intl_id == "3":
        return "t20i", "male", "t20i_male"
    if intl_id == "8":
        return "test", "female", "test_female"
    if intl_id == "9":
        return "odi", "female", "odi_female"
    if intl_id == "10":
        return "t20i", "female", "t20i_female"

    # Non-international / franchise / domestic classification
    gender = "female" if (WOMEN_RE.search(lg_name) or WOMEN_RE.search(ev_name) or "women" in cls_name) else "male"
    comb = f"{ev_type} {cls_name} {lg_name}".lower()
    if any(k in comb for k in ("t20", "twenty20", "hundred", "t10", "big bash", "premier league", "super smash", "blast", "sa20", "psl", "cpl", "mlc", "ilt20")):
        return "t20", gender, f"t20_club_{gender}"
    if any(k in comb for k in ("first-class", "fc", "4-day", "four-day", "ranji", "sheffield", "plunket", "county championship", "test", "mdm", "quaid-e-azam", "logan", "elite cup")):
        return "fc", gender, f"fc_{gender}"
    return "od", gender, f"od_club_{gender}"


def main():
    ap = argparse.ArgumentParser(description="Discover recent finished cricket matches via Akamai-free ESPN API")
    ap.add_argument("--days", type=int, default=14, help="Number of days back to scan (default 14)")
    ap.add_argument("--output-dir", default="espn_playbyplay/recent", help="Output directory")
    ap.add_argument("--include-live", action="store_true", help="Include in-progress matches too (default: post only)")
    args = ap.parse_args()

    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    today = datetime.now(timezone.utc).date()
    by_mid = {}

    for delta in range(args.days + 1):
        dt = today - timedelta(days=delta)
        dstr = dt.strftime("%Y%m%d")
        data = None
        for att in range(4):
            try:
                r = requests.get(
                    URL,
                    params={"sport": "cricket", "lang": "en", "region": "us", "dates": dstr},
                    headers=HEADERS,
                    timeout=20,
                )
                if r.status_code == 200:
                    data = r.json()
                    break
            except Exception:
                pass
            time.sleep(0.5 * (att + 1))
        if not data:
            continue
        sports = data.get("sports") or []
        leagues = sports[0].get("leagues") or [] if sports else []
        for lg in leagues:
            sid = str(lg.get("id") or "")
            sname = lg.get("name") or ""
            for ev in lg.get("events") or []:
                mid = str(ev.get("id") or "")
                if not mid or not mid.isdigit():
                    continue
                st = (ev.get("status") or "").lower()
                if not args.include_live and st != "post":
                    continue
                fmt, gnd, bucket = classify_event(lg, ev)
                sdate = (ev.get("date") or "")[:10]
                by_mid[mid] = {
                    "series_id": sid,
                    "match_id": mid,
                    "series_name": sname,
                    "format": fmt,
                    "gender": gnd,
                    "bucket": bucket,
                    "status": "POST" if st == "post" else st.upper(),
                    "start_date": sdate,
                    "play_by_play_available": bool(ev.get("playByPlayAvailable", True)),
                }

    rows = sorted(by_mid.values(), key=lambda x: (x["start_date"], x["match_id"]))
    print(f"Discovered {len(rows):,} finished matches across last {args.days} days (Akamai-free ESPN API)")

    schema = pa.schema([
        ("series_id", pa.string()),
        ("match_id", pa.string()),
        ("series_name", pa.string()),
        ("format", pa.string()),
        ("gender", pa.string()),
        ("bucket", pa.string()),
        ("status", pa.string()),
        ("start_date", pa.string()),
        ("play_by_play_available", pa.bool_()),
    ])
    tbl = pa.Table.from_pylist(rows, schema=schema) if rows else pa.Table.from_pydict({f.name: [] for f in schema}, schema=schema)
    pq.write_table(tbl, out_dir / "recent_fixtures.parquet", compression="zstd")

    by_bucket: dict[str, list[str]] = {}
    for r in rows:
        by_bucket.setdefault(r["bucket"], []).append(r["match_id"])
    for bkt, mids in sorted(by_bucket.items()):
        (out_dir / f"recent_ids_{bkt}.txt").write_text("\n".join(sorted(set(mids))) + "\n", encoding="utf-8")
        print(f"  {bkt:<18}: {len(set(mids)):>3} matches")


if __name__ == "__main__":
    main()
