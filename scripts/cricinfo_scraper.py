"""
Cricinfo Ball-by-Ball Scraper using Playwright + Stealth.

Extracts three tables per match:
1. **Balls** (_balls.parquet): Full ball-by-ball data with Hawkeye fields
   - Wagon wheel (wagonX, wagonY, wagonZone)
   - Pitch map (pitchLine, pitchLength)
   - Shot analysis (shotType, shotControl)
   - Win probability (predictions.score, predictions.winProbability)
   - Player IDs, running totals, commentary text
2. **Match** (_match.parquet): Match-level metadata
   - Venue, toss, result, dates, umpires, officials, format, teams, captains, POTM
3. **Innings** (_innings.parquet): Batting scorecards with player details
   - Per-batsman per-innings rows with DOB, batting/bowling style, playing role

Output structure: cricinfo/{format}_{gender}/{match_id}_{table}.parquet

Strategy:
1. Launch Chrome (headed via Xvfb in CI, or system Chrome locally) with playwright-stealth
2. Navigate to ball-by-ball commentary page
3. Extract SSR data from __NEXT_DATA__ (first ~20 balls + match metadata + innings)
4. Scroll up/down to trigger IntersectionObserver pagination
5. Capture API responses via page.on('response')
6. Switch innings via dropdown and repeat
7. Combine SSR + API data, deduplicate, save as parquet

Usage:
  # CI (uses Playwright's bundled Chromium, run under xvfb-run):
  xvfb-run --auto-servernum python cricinfo_scraper.py --max-matches 50

  # Local Windows/Mac (uses system Chrome):
  python cricinfo_scraper.py --system-chrome --series 1502138 --max-matches 5

  # Override paths:
  python cricinfo_scraper.py --output-dir /tmp/cricinfo --series-list my_series.csv

Chrome Process Cleanup:
  On exit (normal, SIGINT, SIGTERM), the scraper kills its Chrome process tree
  to prevent orphaned browser instances from accumulating.
"""
import sys
import io
import os
import time
import json
import argparse
import csv
import signal
import atexit
import subprocess

sys.stdout = io.TextIOWrapper(
    sys.stdout.buffer, encoding="utf-8", errors="replace", line_buffering=True
)
sys.stderr = io.TextIOWrapper(
    sys.stderr.buffer, encoding="utf-8", errors="replace", line_buffering=True
)

from playwright.sync_api import sync_playwright
from playwright_stealth import Stealth
from pathlib import Path

from series_cache import (
    build_series_list, normalize_format, infer_gender,
    CLASS_ID_MAP, FORMAT_STRING_MAP, FEMALE_KEYWORDS,
)

# ============================================================
# Configuration — portable defaults relative to script location
# ============================================================
SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_OUTPUT = SCRIPT_DIR.parent / "cricinfo"
DEFAULT_SERIES_LIST = SCRIPT_DIR / "series_list.csv"

stealth = Stealth()

# ============================================================
# Ad / tracker / heavy-asset blocking (reduces RAM + prevents "Aw, Snap!")
# Never touches cricinfo.com / espncricinfo.com / espn.com site scripts.
# ============================================================
_BLOCKED_AD_DOMAINS = (
    "doubleclick.net", "googlesyndication.com", "googleadservices.com",
    "googletagservices.com", "googletagmanager.com", "google-analytics.com",
    "taboola.com", "rubiconproject.com", "advertising.com", "trustx.org",
    "pubmatic.com", "criteo.com", "openx.net", "amazon-adsystem.com",
    "adnxs.com", "casalemedia.com", "smartadserver.com", "outbrain.com",
    "clevertap", "wzrk", "scorecardresearch.com", "quantserve.com",
    "facebook.net", "chartbeat", "hotjar", "moatads", "onesignal",
)
_BLOCKED_RESOURCE_TYPES = {"image", "media", "font"}


def _attach_ad_blocker(context, enabled=True):
    """Abort third-party ad/tracker domains and heavy media/image/font assets."""
    if not enabled:
        return

    def _route_filter(route):
        req = route.request
        if req.resource_type in _BLOCKED_RESOURCE_TYPES:
            route.abort()
            return
        url_l = req.url.lower()
        if any(dom in url_l for dom in _BLOCKED_AD_DOMAINS):
            route.abort()
            return
        route.continue_()

    context.route("**/*", _route_filter)


# ============================================================
# Chrome process cleanup — prevents orphaned browser instances
# ============================================================
# Global reference so signal/atexit handlers can close the browser
_browser_ref = None
_pidfile_path = None


def _cleanup_browser():
    """Kill the Playwright browser and remove PID file. Safe to call multiple times."""
    global _browser_ref, _pidfile_path
    browser = _browser_ref
    _browser_ref = None  # Prevent re-entry

    if browser is not None:
        try:
            browser.close()
        except Exception as e:
            print(f"  Cleanup: browser.close() failed: {e}", file=sys.stderr)
        # Kill the Chrome process tree directly as fallback
        try:
            pid = browser.process.pid if hasattr(browser, 'process') and browser.process else None
            if pid:
                if sys.platform == "win32":
                    # /F = force, /T = kill child process tree
                    subprocess.run(
                        ["taskkill", "/F", "/T", "/PID", str(pid)],
                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                    )
                else:
                    os.kill(pid, signal.SIGKILL)
        except Exception as e:
            print(f"  Cleanup: Chrome process kill failed: {e}", file=sys.stderr)

    # Remove PID file
    if _pidfile_path:
        try:
            Path(_pidfile_path).unlink(missing_ok=True)
        except Exception as e:
            print(f"  Cleanup: PID file removal failed: {e}", file=sys.stderr)
        _pidfile_path = None


def _signal_handler(signum, frame):
    """Handle SIGINT/SIGTERM by cleaning up browser then exiting."""
    print(f"\nReceived signal {signum}, cleaning up browser...")
    _cleanup_browser()
    sys.exit(128 + signum)


def _register_browser(browser, pidfile_dir=None):
    """Register a browser for automatic cleanup on exit."""
    global _browser_ref, _pidfile_path
    _browser_ref = browser

    # Write PID file so external tools can find and kill our Chrome
    if pidfile_dir:
        _pidfile_path = str(Path(pidfile_dir) / f".cricinfo_scraper_{os.getpid()}.pid")
        try:
            chrome_pid = browser.process.pid if hasattr(browser, 'process') and browser.process else "unknown"
            with open(_pidfile_path, "w") as f:
                f.write(f"python_pid={os.getpid()}\nchrome_pid={chrome_pid}\n")
        except Exception as e:
            print(f"  Warning: Could not write PID file {_pidfile_path}: {e}", file=sys.stderr)

    # Register cleanup handlers
    atexit.register(_cleanup_browser)
    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

# Page health check timeout (ms) — if a page.evaluate takes longer than this,
# the page is likely crashed ("Aw, Snap!") or hung.
PAGE_HEALTH_TIMEOUT_MS = 5000


def _page_is_alive(page):
    """Quick check if the page is responsive (not crashed/hung)."""
    try:
        page.wait_for_function("() => true", timeout=PAGE_HEALTH_TIMEOUT_MS)
        return True
    except Exception:
        return False


def _recover_page(page, url=None):
    """Attempt to recover a crashed/hung page via reload.

    Returns True if recovery succeeded, False otherwise.
    """
    try:
        print("      Page unresponsive, attempting reload...")
        page.reload(wait_until="domcontentloaded", timeout=30000)
        time.sleep(2)
        if _page_is_alive(page):
            print("      Page recovered after reload")
            return True
    except Exception as e:
        print(f"      Reload failed: {e}")
    # Last resort: navigate to the URL directly
    if url:
        try:
            print("      Trying direct navigation...")
            page.goto(url, wait_until="domcontentloaded", timeout=30000)
            time.sleep(2)
            if _page_is_alive(page):
                print("      Page recovered after navigation")
                return True
        except Exception as e2:
            print(f"      Direct navigation failed: {e2}")
    return False


ERROR_LOG_COLUMNS = [
    "timestamp", "match_id", "series_id", "series_name", "format",
    "teams", "innings_expected", "innings_scraped", "failed_innings",
    "error_type", "error_message",
]


def log_scrape_error(output_dir, **kwargs):
    """Append one row to cricinfo/scrape_errors.csv."""
    log_path = Path(output_dir) / "scrape_errors.csv"
    write_header = not log_path.exists()
    with open(log_path, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=ERROR_LOG_COLUMNS)
        if write_header:
            writer.writeheader()
        row = {col: kwargs.get(col, "") for col in ERROR_LOG_COLUMNS}
        writer.writerow(row)


def _detect_gender_from_series(series_obj, name=""):
    """Detect gender from series __NEXT_DATA__ object or name.

    Uses the canonical infer_gender() from series_cache.
    Returns 'male', 'female', or None if no strong signal.
    """
    gender_field = series_obj.get("gender", "")
    slug = series_obj.get("slug", "")
    result = infer_gender(name=name, slug=slug, gender_field=gender_field)
    # Return None instead of "male" when there's no positive signal,
    # so callers can fall back to other sources
    if not gender_field and not any(kw in (name + " " + slug).lower() for kw in FEMALE_KEYWORDS):
        return None
    return result


def fetch_fixtures_fast(page, series_url, series_id, series_name="",
                       series_format="", series_gender=""):
    """Fetch fixtures using in-browser fetch() — no page navigation needed.

    Much faster than discover_matches() because it avoids full page rendering.
    Requires the browser to already have valid Akamai cookies (visit any
    Cricinfo page first).

    Returns list of fixture dicts (same schema as discover_matches all_fixtures).
    """
    url = series_url + "/match-schedule-fixtures-and-results"

    # JavaScript that fetches the page HTML and extracts __NEXT_DATA__
    #
    # Fetch the same PATH on the page's own origin. www.espncricinfo.com now
    # redirects to www.cricinfo.com, so after the homepage visit the page sits
    # on cricinfo.com and a fetch() to an espncricinfo.com URL is cross-origin:
    # the browser blocks it with "TypeError: Failed to fetch". Every series
    # failed that way from the day this fast path shipped (issue #74, 450/450
    # series each run). Page navigation follows the redirect, which is why the
    # ball-by-ball scrape kept working.
    JS_FETCH = """
        async (url) => {
            try {
                const target = new URL(url);
                const sameOrigin = new URL(target.pathname + target.search, window.location.origin);
                const resp = await fetch(sameOrigin.href);
                if (!resp.ok) return { error: resp.status };
                const html = await resp.text();
                const match = html.match(/<script id="__NEXT_DATA__"[^>]*>([\\s\\S]*?)<\\/script>/);
                if (!match) return { error: 'no_next_data' };
                const nd = JSON.parse(match[1]);
                const data = nd?.props?.appPageProps?.data || {};
                if (data.statusCode === 404) return { error: 404 };
                const matches = data?.content?.matches || [];
                const series = data?.series || {};
                return {
                    matches: matches.map(m => ({
                        id: String(m.objectId || m.id || ''),
                        state: m.state || '',
                        title: m.title || '',
                        startDate: m.startDate || '',
                        startTime: m.startTime || '',
                        statusText: m.statusText || '',
                        teams: (m.teams || []).map(t => ({
                            name: t.team?.longName || '',
                            abbrev: t.team?.abbreviation || ''
                        })),
                        ground: m.ground?.name || '',
                        country: m.ground?.country?.name || '',
                        winnerId: m.winnerTeamId ? String(m.winnerTeamId) : ''
                    })),
                    seriesName: series.longName || series.name || '',
                    seriesSlug: series.slug || '',
                    ok: true
                };
            } catch (e) {
                return { error: e.message };
            }
        }
    """

    try:
        result = page.evaluate(JS_FETCH, url)
    except Exception as e:
        print(f"  Warning: fetch_fixtures_fast failed for {url}: {e}", file=sys.stderr)
        return []

    if not result or not result.get("ok"):
        error_detail = result.get("error", "unknown") if result else "null_result"
        print(f"  Warning: fetch_fixtures_fast error for series: {error_detail}", file=sys.stderr)
        return []

    # Detect gender from page data using canonical function
    page_name = result.get("seriesName", "")
    page_slug = result.get("seriesSlug", "")
    s_name = series_name or page_name
    s_gender = series_gender
    if not s_gender or s_gender == "male":
        detected = infer_gender(name=page_name, slug=page_slug)
        if detected == "female":
            s_gender = "female"
    s_gender = s_gender or "male"

    fixtures = []
    for m in result["matches"]:
        if not m["id"]:
            continue
        teams = m.get("teams", [])
        team1 = teams[0] if len(teams) > 0 else {}
        team2 = teams[1] if len(teams) > 1 else {}
        fixtures.append({
            "match_id": m["id"],
            "series_id": str(series_id),
            "series_name": s_name,
            "format": series_format,
            "gender": s_gender,
            "status": m["state"],
            "start_date": m.get("startDate", ""),
            "start_time": m.get("startTime", ""),
            "title": m.get("title", ""),
            "team1": team1.get("name", ""),
            "team1_abbrev": team1.get("abbrev", ""),
            "team2": team2.get("name", ""),
            "team2_abbrev": team2.get("abbrev", ""),
            "venue": m.get("ground", ""),
            "country": m.get("country", ""),
            "status_text": m.get("statusText", ""),
            "winner_team_id": m.get("winnerId", ""),
        })

    return fixtures


def discover_matches(page, series_id, series_url=None, series_name=None,
                     series_format=None, series_gender=None):
    """Discover all matches in a series from the schedule page.

    Returns (finished_matches, all_fixtures):
        finished_matches: list of dicts for scraping (FINISHED/POST only)
        all_fixtures: list of dicts for fixtures table (all states including UPCOMING)
    """
    # Slug URL is required — ID-only URLs return empty stub pages.
    if not series_url:
        series_url = f"https://www.espncricinfo.com/series/{series_id}"
    url = series_url + "/match-schedule-fixtures-and-results"

    nd = None
    try:
        page.goto(url, wait_until="domcontentloaded", timeout=30000)
        time.sleep(1.5)

        # Recover if page crashed during navigation
        if not _page_is_alive(page):
            if not _recover_page(page, url):
                return [], []
            time.sleep(1.5)

        nd_text = page.evaluate(
            """
            () => {
                const el = document.getElementById('__NEXT_DATA__');
                return el ? el.textContent : null;
            }
        """
        )
        if nd_text:
            nd = json.loads(nd_text)
            # Check if the page actually has series data (not a stub)
            data_check = nd.get("props", {}).get("appPageProps", {}).get("data", {})
            if "content" not in data_check:
                nd = None  # Stub page
    except Exception as e:
        err_msg = str(e)
        # Navigation interrupted = redirect, try waiting for final page
        if "interrupted" in err_msg.lower():
            try:
                page.wait_for_load_state("domcontentloaded", timeout=10000)
                time.sleep(1.5)
                nd_text = page.evaluate("""
                    () => {
                        const el = document.getElementById('__NEXT_DATA__');
                        return el ? el.textContent : null;
                    }
                """)
                if nd_text:
                    nd = json.loads(nd_text)
                    data_check = nd.get("props", {}).get("appPageProps", {}).get("data", {})
                    if "content" not in data_check:
                        nd = None
            except Exception as inner_e:
                print(f"    Error recovering from redirect: {inner_e} (original: {e})", file=sys.stderr)
        else:
            print(f"    Error loading schedule page: {e}")

    if nd is None:
        print(f"    No schedule data found")
        return [], []

    try:
        data = nd.get("props", {}).get("appPageProps", {}).get("data", {})
        content = data.get("content", {})
        series_obj = data.get("series", {})
        matches_raw = content.get("matches", [])

        series_slug = series_obj.get("slug", "")
        # Use series-level metadata, with page data as override
        s_name = series_name or series_obj.get("longName") or series_obj.get("name") or ""
        s_format = series_format or ""
        # Detect gender from page data (more reliable than CSV)
        page_gender = _detect_gender_from_series(series_obj, s_name)
        s_gender = page_gender or series_gender or "male"

        finished_matches = []
        all_fixtures = []

        for m in matches_raw:
            match_id = m.get("objectId") or m.get("id")
            if not match_id:
                continue
            match_id = str(match_id)
            state = m.get("state", "")
            slug = m.get("slug", "")

            teams_raw = m.get("teams", [])
            team1 = teams_raw[0].get("team", {}) if len(teams_raw) > 0 else {}
            team2 = teams_raw[1].get("team", {}) if len(teams_raw) > 1 else {}

            ground = m.get("ground") or {}
            country = ground.get("country") or {}

            # Build fixture entry (all states)
            fixture = {
                "match_id": match_id,
                "series_id": str(series_id),
                "series_name": s_name,
                "format": s_format,
                "gender": s_gender,
                "status": state,
                "start_date": m.get("startDate", ""),
                "start_time": m.get("startTime", ""),
                "title": m.get("title", ""),
                "team1": team1.get("longName", ""),
                "team1_abbrev": team1.get("abbreviation", ""),
                "team2": team2.get("longName", ""),
                "team2_abbrev": team2.get("abbreviation", ""),
                "venue": ground.get("name", ""),
                "country": country.get("name", ""),
                "status_text": m.get("statusText", ""),
                "winner_team_id": str(m.get("winnerTeamId", "")) if m.get("winnerTeamId") else "",
            }
            all_fixtures.append(fixture)

            # Build scraping entry (finished only)
            if state in ("FINISHED", "POST"):
                finished_matches.append({
                    "match_id": match_id,
                    "slug": slug,
                    "series_slug": series_slug,
                    "series_id": str(series_id),
                    "title": m.get("title", ""),
                    "teams": [
                        t.get("team", {}).get("abbreviation", "?")
                        for t in teams_raw
                    ],
                })

        return finished_matches, all_fixtures
    except Exception as e:
        print(f"    Error parsing schedule: {e}")
        return [], []


def scrape_match_commentary(browser, context, page, match_url, max_innings=2,
                            use_fast_api=True, block_ads=True):
    """Scrape all ball-by-ball data for a match (fast direct API with scroll fallback).

    Returns dict with:
        balls: list of ball dicts (hawkeye or basic)
        has_hawkeye: bool - whether wagonX/predictions data is available
        match_meta: dict - match-level metadata (venue, toss, result, etc.)
        innings_data: list of dicts - batting scorecards with player details
        scorecard: dict - scorecard data if available (fallback when no ball-by-ball data)
        detected_format: str or None - auto-detected format from page data
        detected_gender: str or None - auto-detected gender from page data
        innings_expected: int - number of available innings from dropdown
        innings_scraped: int - number of innings with captured ball data
        innings_failures: list of dicts - details of innings that failed to scrape
    """

    # Set up response + request-header interceptors
    api_responses = []
    captured_api = {"origin": None, "headers": {}}

    def on_request(request):
        if "hs-consumer-api" in request.url and "/comments" in request.url:
            if not captured_api["origin"] and "/v1/" in request.url:
                captured_api["origin"] = request.url.split("/v1/")[0]
                captured_api["headers"] = dict(request.headers)

    def on_response(response):
        if "hs-consumer-api" in response.url and "/comments" in response.url:
            try:
                body = response.json()
                api_responses.append(body)
            except Exception as exc:
                print(
                    f"  Warning: Failed to parse API response: {exc}", file=sys.stderr
                )

    page.on("request", on_request)
    page.on("response", on_response)

    full_url = match_url + "/ball-by-ball-commentary"
    try:
        page.goto(full_url, wait_until="domcontentloaded", timeout=30000)
        time.sleep(1.5)
    except Exception as e:
        # Page may have crashed — try recovery before giving up
        if _recover_page(page, full_url):
            time.sleep(1.5)
        else:
            page.remove_listener("request", on_request)
            page.remove_listener("response", on_response)
            raise e

    # Check page is alive before reading title (crash screen has no useful title)
    if not _page_is_alive(page):
        if not _recover_page(page, full_url):
            page.remove_listener("request", on_request)
            page.remove_listener("response", on_response)
            raise Exception("Page crashed and could not be recovered")
        time.sleep(1.5)

    title = page.title()
    if "access denied" in title.lower():
        page.remove_listener("request", on_request)
        page.remove_listener("response", on_response)
        # Retry once with a fresh context
        print(f"      Akamai block detected, retrying with fresh context...")
        context2 = None
        try:
            context2 = browser.new_context(
                viewport={"width": 1280, "height": 900},
                locale="en-US",
            )
            stealth.apply_stealth_sync(context2)
            _attach_ad_blocker(context2, enabled=block_ads)
            page2 = context2.new_page()

            api_responses2 = []
            captured_api2 = {"origin": None, "headers": {}}

            def on_request2(request):
                if "hs-consumer-api" in request.url and "/comments" in request.url:
                    if not captured_api2["origin"] and "/v1/" in request.url:
                        captured_api2["origin"] = request.url.split("/v1/")[0]
                        captured_api2["headers"] = dict(request.headers)

            def on_response2(response):
                if "hs-consumer-api" in response.url and "/comments" in response.url:
                    try:
                        body = response.json()
                        api_responses2.append(body)
                    except Exception as exc:
                        print(
                            f"  Warning: Failed to parse API response: {exc}",
                            file=sys.stderr,
                        )

            page2.on("request", on_request2)
            page2.on("response", on_response2)

            time.sleep(3)  # Wait before retry
            page2.goto(
                match_url + "/ball-by-ball-commentary",
                wait_until="domcontentloaded",
                timeout=30000,
            )
            time.sleep(1.5)

            title2 = page2.title()
            if "access denied" in title2.lower():
                raise Exception("Blocked by Akamai (retry also failed)")

            # Continue scraping with the new page/context
            result = _scrape_innings_loop(
                page2, api_responses2, max_innings,
                captured_api=captured_api2, use_fast_api=use_fast_api,
            )
            return result
        except Exception as retry_err:
            raise Exception(f"Blocked by Akamai: {retry_err}")
        finally:
            if context2:
                try:
                    context2.close()
                except Exception:
                    pass

    result = _scrape_innings_loop(
        page, api_responses, max_innings,
        captured_api=captured_api, use_fast_api=use_fast_api,
    )
    page.remove_listener("request", on_request)
    page.remove_listener("response", on_response)
    return result


def _try_direct_api_innings(page, captured_api, initial_check, max_innings):
    """Fetch all innings directly via in-browser fetch() using captured session headers.

    Triggers 1-2 natural End scrolls if headers haven't been observed yet, then
    paginates `fromInningOver` across all innings without DOM scrolling or
    fragile `.tippy-box` dropdown clicks. Returns list of ball dicts on full
    success, or None to trigger transparent fallback to the scroll loop.
    """
    series_id = initial_check.get("seriesId")
    match_id = initial_check.get("matchId")
    innings_nums = initial_check.get("inningsNumbers") or list(range(1, max_innings + 1))
    if not series_id or not match_id or not innings_nums:
        return None

    # Trigger up to 3 natural scrolls to let the page fire its first /comments request
    _dismiss_overlays(page)
    for _ in range(3):
        if captured_api.get("origin"):
            break
        try:
            page.keyboard.press("End")
        except Exception:
            return None
        time.sleep(0.8)

    api_origin = captured_api.get("origin")
    if not api_origin:
        return None

    # Keep only safe custom/accept headers (browser supplies cookies/origin/referer)
    clean_hdrs = {
        k: v for k, v in (captured_api.get("headers") or {}).items()
        if k.lower().startswith("x-") or k.lower() == "accept"
    }

    try:
        res = page.evaluate(
            """
            async ({ apiOrigin, seriesId, matchId, inningsNums, hdrs }) => {
                const allBalls = [];
                const perInnings = {};
                let failed = false;
                for (const inn of inningsNums) {
                    const seen = new Map();
                    let fromOver = null;
                    let pages = 0;
                    let ok = true;
                    while (pages < 120) {
                        const params = new URLSearchParams({
                            lang: 'en',
                            seriesId: String(seriesId),
                            matchId: String(matchId),
                            inningNumber: String(inn),
                            commentType: 'ALL',
                            sortDirection: 'DESC',
                        });
                        if (fromOver !== null) params.set('fromInningOver', String(fromOver));
                        const url = `${apiOrigin}/v1/pages/match/comments?${params.toString()}`;
                        const resp = await fetch(url, { headers: hdrs, credentials: 'include' });
                        if (!resp.ok) {
                            ok = false;
                            perInnings[inn] = { status: resp.status, balls: seen.size, pages };
                            break;
                        }
                        const j = await resp.json();
                        for (const c of (j.comments || [])) {
                            if (c.overNumber != null && c.id != null) seen.set(c.id, c);
                        }
                        pages++;
                        if (j.nextInningOver == null || j.nextInningOver === fromOver) break;
                        fromOver = j.nextInningOver;
                        await new Promise(r => setTimeout(r, 120));
                    }
                    if (!ok) {
                        failed = true;
                        break;
                    }
                    const arr = [...seen.values()].sort(
                        (a, b) => (a.overNumber - b.overNumber) || (a.ballNumber - b.ballNumber)
                    );
                    perInnings[inn] = { status: 200, balls: arr.length, pages };
                    for (const b of arr) allBalls.push(b);
                }
                return { failed, allBalls, perInnings };
            }
            """,
            {
                "apiOrigin": api_origin,
                "seriesId": series_id,
                "matchId": match_id,
                "inningsNums": innings_nums,
                "hdrs": clean_hdrs,
            },
        )
    except Exception as e:
        print(f"      Fast API fetch error ({e}), falling back to scroll loop")
        return None

    if not res or res.get("failed") or not res.get("allBalls"):
        print(f"      Fast API incomplete ({(res or {}).get('perInnings')}), falling back to scroll loop")
        return None

    per_inn = res.get("perInnings") or {}
    summary = ", ".join(f"inn{k}={v['balls']}b/{v['pages']}p" for k, v in sorted(per_inn.items()))
    print(f"      Fast API direct fetch: {len(res['allBalls'])} balls ({summary})")
    return res["allBalls"]


def _scrape_innings_loop(page, api_responses, max_innings,
                         captured_api=None, use_fast_api=True):
    """Core innings scraping loop, shared by initial attempt and retry."""

    # Early check: does this match have rich ball-by-ball data?
    # Also extract match format for auto-classification
    initial_check = page.evaluate(
        """
        () => {
            try {
                const nd = JSON.parse(document.getElementById('__NEXT_DATA__').textContent);
                const data = nd.props.appPageProps.data;
                const content = data.content;
                const match = data.match || {};
                const comments = content.comments || [];
                const hasRich = comments.some(c => c.wagonX != null || c.predictions != null);
                const hasBalls = comments.some(c => c.overNumber != null);
                const inningsNumbers = (content.innings || [])
                    .map(i => i.inningNumber)
                    .filter(n => n != null);
                return {
                    hasRich, hasBalls, commentCount: comments.length,
                    matchFormat: match.format,
                    internationalClassId: match.internationalClassId,
                    gender: match.gender,
                    slug: match.slug || '',
                    seriesId: (match.series || {}).objectId || null,
                    matchId: match.objectId || null,
                    inningsNumbers,
                    teams: (match.teams || []).map(t => t.team?.abbreviation || ''),
                };
            } catch(e) {
                return { error: e.message };
            }
        }
    """
    )

    has_hawkeye = initial_check.get("hasRich", False)
    has_balls = initial_check.get("hasBalls", False)
    detected_format = _detect_format(initial_check)
    detected_gender = _detect_gender(initial_check)

    # Extract match metadata and innings data (zero extra network calls)
    match_meta = extract_match_metadata(page)
    innings_data = extract_innings_data(page)

    if not has_balls:
        scorecard = _extract_scorecard(page)
        return {"balls": [], "has_hawkeye": False, "scorecard": scorecard,
                "match_meta": match_meta, "innings_data": innings_data,
                "detected_format": detected_format, "detected_gender": detected_gender}

    if not has_hawkeye:
        print(f"      (no rich data - scraping basic ball-by-ball)")

    # Fast path: direct in-browser API pagination across all innings (no 200-scroll loop)
    if use_fast_api and captured_api is not None:
        fast_balls = _try_direct_api_innings(page, captured_api, initial_check, max_innings)
        if fast_balls:
            innings_expected = len(initial_check.get("inningsNumbers") or []) or max_innings
            innings_scraped = len(set(b.get("inningNumber") for b in fast_balls))
            return {
                "balls": fast_balls, "has_hawkeye": has_hawkeye, "scorecard": None,
                "match_meta": match_meta, "innings_data": innings_data,
                "detected_format": detected_format, "detected_gender": detected_gender,
                "innings_expected": innings_expected, "innings_scraped": innings_scraped,
                "innings_failures": [],
            }

    # Discover available innings from the dropdown
    available_innings = _discover_innings(page)
    if not available_innings:
        available_innings = [
            {"title": f"Innings {i+1}", "index": i} for i in range(max_innings)
        ]

    all_balls = []
    innings_failures = []

    for innings_idx, innings_item in enumerate(available_innings):
        if innings_idx > 0:
            api_responses.clear()
            try:
                _switch_to_innings(page, innings_item["title"])
                time.sleep(2)
            except Exception as e:
                print(f"      Innings switch to '{innings_item['title']}' failed: {e}")
                innings_failures.append({
                    "innings": innings_idx + 1,
                    "title": innings_item["title"],
                    "error_type": "innings_switch_timeout",
                    "error_message": str(e),
                })
                continue

        # Get initial data for current innings
        ssr_balls = []
        inn_num = innings_idx + 1

        if innings_idx == 0:
            ssr_data = page.evaluate(
                """
                () => {
                    try {
                        const nd = JSON.parse(document.getElementById('__NEXT_DATA__').textContent);
                        const content = nd.props.appPageProps.data.content;
                        return {
                            comments: content.comments || [],
                            nextInningOver: content.nextInningOver,
                            currentInningNumber: content.currentInningNumber,
                        };
                    } catch(e) {
                        return { error: e.message };
                    }
                }
            """
            )
            if ssr_data.get("error") or not ssr_data.get("comments"):
                err_detail = ssr_data.get('error', 'empty')
                print(
                    f"      Innings {innings_idx+1}: No SSR data ({err_detail})"
                )
                innings_failures.append({
                    "innings": innings_idx + 1,
                    "title": innings_item["title"],
                    "error_type": "no_ssr_data",
                    "error_message": err_detail,
                })
                continue
            ssr_balls = [
                c for c in ssr_data["comments"] if c.get("overNumber") is not None
            ]
            inn_num = ssr_data.get("currentInningNumber", innings_idx + 1)

        # Clear api_responses before scrolling
        api_responses.clear()

        # Dismiss overlays and trigger pagination via scrolling
        _dismiss_overlays(page)

        # Scroll pagination: keyboard End/Home triggers IntersectionObserver
        prev_count = 0
        stale_rounds = 0
        max_scrolls = 200

        for i in range(max_scrolls):
            try:
                if i % 2 == 0:
                    page.keyboard.press("End")
                else:
                    page.keyboard.press("Home")
                    time.sleep(0.1)
                    page.keyboard.press("End")
            except Exception:
                # Page likely crashed — attempt recovery
                if _recover_page(page):
                    stale_rounds += 1  # Count as stale, pagination state is lost
                    continue
                else:
                    print("      Page unrecoverable, aborting innings")
                    break

            time.sleep(0.7)

            if i % 15 == 14:
                _dismiss_overlays(page)

            curr_count = len(api_responses)
            if curr_count > prev_count:
                prev_count = curr_count
                stale_rounds = 0
                last = api_responses[-1]
                if last.get("nextInningOver") is None:
                    break
            else:
                stale_rounds += 1
                if stale_rounds >= 5:
                    break

        # Combine SSR + API balls, deduplicate by id
        seen_ids = set()
        innings_balls = []
        for ball in ssr_balls:
            bid = ball.get("id")
            if bid and bid not in seen_ids:
                seen_ids.add(bid)
                innings_balls.append(ball)
        for resp in api_responses:
            for ball in resp.get("comments", []):
                if ball.get("overNumber") is not None:
                    bid = ball.get("id")
                    if bid and bid not in seen_ids:
                        seen_ids.add(bid)
                        innings_balls.append(ball)

        innings_balls.sort(
            key=lambda b: (b.get("overNumber", 0), b.get("ballNumber", 0))
        )

        if innings_balls and innings_idx > 0:
            inn_num = innings_balls[0].get("inningNumber", innings_idx + 1)

        rich_count = sum(1 for b in innings_balls if b.get("wagonX") is not None)
        overs = sorted(set(b.get("overNumber") for b in innings_balls))
        if not innings_balls:
            if innings_idx > 0:
                print(f"      Innings switch: no ball data captured")
                innings_failures.append({
                    "innings": innings_idx + 1,
                    "title": innings_item["title"],
                    "error_type": "no_ball_data",
                    "error_message": "Innings switch succeeded but no balls captured",
                })
            continue

        over_range = f"{min(overs)}-{max(overs)}" if overs else "none"
        print(
            f"      Innings {inn_num}: {len(innings_balls)} balls, overs {over_range}, rich={rich_count}/{len(innings_balls)}, pages={len(api_responses)}"
        )

        all_balls.extend(innings_balls)

    innings_scraped = len(set(b.get("inningNumber") for b in all_balls)) if all_balls else 0
    return {"balls": all_balls, "has_hawkeye": has_hawkeye, "scorecard": None,
            "match_meta": match_meta, "innings_data": innings_data,
            "detected_format": detected_format, "detected_gender": detected_gender,
            "innings_expected": len(available_innings), "innings_scraped": innings_scraped,
            "innings_failures": innings_failures}


def _detect_format(initial_check):
    """Detect match format from __NEXT_DATA__ metadata.
    Returns 't20i', 'odi', 'test', or None if undetectable.

    Uses the canonical normalize_format() from series_cache.
    """
    return normalize_format(
        fmt_str=initial_check.get("matchFormat"),
        class_id=initial_check.get("internationalClassId"),
    )


def _detect_gender(initial_check):
    """Detect match gender from __NEXT_DATA__ metadata.
    Returns 'male', 'female', or None if undetectable.

    Delegates to canonical infer_gender() from series_cache for field/slug
    detection, with team-abbreviation heuristic (-W suffix) as an
    additional signal before falling back.
    """
    gender_field = initial_check.get("gender", "")
    slug = initial_check.get("slug", "")

    # Canonical detection covers gender_field + slug keywords
    result = infer_gender(slug=slug, gender_field=gender_field)

    # If canonical returned "female", trust it
    if result == "female":
        return result

    # Team abbreviation heuristic (e.g. IND-W, AUS-W) — match-level signal
    # not available at series level, so not in canonical function
    teams = initial_check.get("teams", [])
    if teams and all(t.endswith("-W") for t in teams if t):
        return "female"

    # If we had a direct gender_field, trust the canonical "male" result
    if gender_field:
        return result

    # No strong signal — return None so callers can fall back
    return None


def extract_match_metadata(page):
    """Extract match-level metadata from __NEXT_DATA__.

    Returns a flat dict suitable for a single-row parquet table, or None on failure.
    Fields come from data.match + data.content.supportInfo.
    """
    raw = page.evaluate(
        """
        () => {
            try {
                const nd = JSON.parse(document.getElementById('__NEXT_DATA__').textContent);
                const data = nd.props.appPageProps.data;
                const match = data.match || {};
                const support = (data.content || {}).supportInfo || {};
                const teams = match.teams || [];
                const umpires = match.umpires || [];
                const tvUmpires = match.tvUmpires || [];
                const matchReferees = match.matchReferees || [];
                const potm = (support.playersOfTheMatch || [])[0] || {};
                const ground = match.ground || {};
                const t0 = teams[0] || {};
                const t1 = teams[1] || {};

                return {
                    match_id: match.objectId,
                    title: match.title,
                    series_id: (match.series || {}).objectId,
                    series_name: (match.series || {}).longName,
                    format: match.format,
                    international_class_id: match.internationalClassId,
                    gender: match.gender,
                    start_date: match.startDate,
                    end_date: match.endDate,
                    start_time: match.startTime,
                    status: match.status,
                    status_text: match.statusText,
                    slug: match.slug,
                    ground_id: ground.objectId,
                    ground_name: ground.name,
                    ground_long_name: ground.longName,
                    country_name: (ground.country || {}).name,
                    city_name: (ground.town || {}).name,
                    toss_winner_team_id: match.tossWinnerTeamId,
                    toss_winner_choice: match.tossWinnerChoice,
                    winner_team_id: match.winnerTeamId,
                    scheduled_overs: match.scheduledOvers,
                    hawkeye_source: match.hawkeyeSource,
                    ball_by_ball_source: match.ballByBallSource,
                    team1_id: (t0.team || {}).objectId,
                    team1_name: (t0.team || {}).longName,
                    team1_abbreviation: (t0.team || {}).abbreviation,
                    team1_captain_id: (t0.captain || {}).objectId,
                    team1_is_home: t0.isHome,
                    team2_id: (t1.team || {}).objectId,
                    team2_name: (t1.team || {}).longName,
                    team2_abbreviation: (t1.team || {}).abbreviation,
                    team2_captain_id: (t1.captain || {}).objectId,
                    team2_is_home: t1.isHome,
                    umpire1_id: (umpires[0] || {}).objectId,
                    umpire1_name: (umpires[0] || {}).longName,
                    umpire2_id: (umpires[1] || {}).objectId,
                    umpire2_name: (umpires[1] || {}).longName,
                    tv_umpire_id: (tvUmpires[0] || {}).objectId,
                    tv_umpire_name: (tvUmpires[0] || {}).longName,
                    match_referee_id: (matchReferees[0] || {}).objectId,
                    match_referee_name: (matchReferees[0] || {}).longName,
                    potm_player_id: (potm.player || {}).objectId,
                    potm_player_name: (potm.player || {}).longName,
                };
            } catch(e) {
                return { __error: e.message };
            }
        }
    """
    )
    if isinstance(raw, dict) and raw.get("__error"):
        print(f"    Warning: match metadata extraction failed: {raw['__error']}", file=sys.stderr)
        return None
    return raw


def extract_innings_data(page):
    """Extract innings summaries with batting scorecards and player details.

    Returns a list of dicts (one row per batsman per innings), or empty list on failure.
    Fields come from data.content.innings[].inningBatsmen[].
    """
    raw = page.evaluate(
        """
        () => {
            try {
                const nd = JSON.parse(document.getElementById('__NEXT_DATA__').textContent);
                const data = nd.props.appPageProps.data;
                const innings = (data.content || {}).innings || [];
                const rows = [];

                for (const inn of innings) {
                    const team = inn.team || {};
                    const batsmen = inn.inningBatsmen || [];

                    for (const bat of batsmen) {
                        const player = bat.player || {};
                        rows.push({
                            innings_number: inn.inningNumber,
                            team_id: team.objectId,
                            team_name: team.longName,
                            total_runs: inn.runs,
                            total_wickets: inn.wickets,
                            total_overs: inn.overs,
                            player_id: player.objectId,
                            player_name: player.longName,
                            player_dob: player.dateOfBirth,
                            batting_style: (player.battingStyles || [])[0] || null,
                            bowling_style: (player.bowlingStyles || [])[0] || null,
                            playing_role: player.playingRole,
                            runs: bat.runs,
                            balls_faced: bat.ballsFaced,
                            fours: bat.fours,
                            sixes: bat.sixes,
                            strike_rate: bat.strikerate || bat.strikeRate,
                            is_not_out: bat.isNotOut,
                            batting_position: bat.battingPosition,
                        });
                    }
                }
                return rows;
            } catch(e) {
                return { __error: e.message };
            }
        }
    """
    )
    if isinstance(raw, dict) and raw.get("__error"):
        print(f"    Warning: innings data extraction failed: {raw['__error']}", file=sys.stderr)
        return []
    return raw if isinstance(raw, list) else []


def _extract_scorecard(page):
    """Extract scorecard/metadata from __NEXT_DATA__ when no ball-by-ball data is available."""
    return page.evaluate(
        """
        () => {
            try {
                const nd = JSON.parse(document.getElementById('__NEXT_DATA__').textContent);
                const data = nd.props.appPageProps.data;
                const match = data.match || {};
                const content = data.content || {};

                return {
                    matchId: match.objectId,
                    title: match.title,
                    status: match.statusText,
                    teams: (match.teams || []).map(t => ({
                        id: t.team?.objectId,
                        name: t.team?.longName,
                        abbreviation: t.team?.abbreviation,
                    })),
                    innings: (match.innings || []).map(i => ({
                        inningNumber: i.inningNumber,
                        team: i.team?.abbreviation,
                        runs: i.runs,
                        wickets: i.wickets,
                        overs: i.overs,
                    })),
                    ground: match.ground ? {
                        name: match.ground.name,
                        country: match.ground.country?.name,
                    } : null,
                    startDate: match.startDate,
                    format: match.format,
                };
            } catch(e) {
                return { error: e.message };
            }
        }
    """
    )


def _dismiss_overlays(page):
    """Remove marketing overlays (CleverTap, cookie banners, ads) that block clicks."""
    page.evaluate(
        """
        () => {
            // CleverTap overlays
            const overlays = document.querySelectorAll('.wzrk-overlay, #wzrk_wrapper, [class*="wzrk"]');
            for (const el of overlays) el.remove();
            // Cookie/consent banners
            const banners = document.querySelectorAll('[class*="cookie"], [class*="consent"], [id*="cookie"]');
            for (const el of banners) el.style.display = 'none';
            // Google DFP/GPT ad iframes and containers
            const ads = document.querySelectorAll(
                'iframe[id^="google_ads"], iframe[src*="doubleclick"], ' +
                '[id^="div-gpt-ad"], [class*="ad-slot"], [class*="ad-container"], ' +
                '[data-ad-slot], [class*="sticky-ad"], [class*="adhesion"], ' +
                '[class*="billboard"], [id*="adhesion"]'
            );
            for (const el of ads) el.style.display = 'none';
        }
    """
    )


def _find_and_click_innings_button(page):
    """Find the innings/team filter button and click it via JS (avoids ad misclicks).
    T20I/ODI pages have a short team abbrev button (e.g. 'PAK').
    Test pages have a full innings label (e.g. 'AUS 2nd Innings').
    Returns button info dict with text/style, or None if not found."""
    return page.evaluate(
        """
        () => {
            const buttons = document.querySelectorAll('button');
            for (const btn of buttons) {
                const text = btn.innerText.trim();
                if (text.includes('Innings')) {
                    const rect = btn.getBoundingClientRect();
                    if (rect.height > 10 && rect.width > 30) {
                        btn.click();
                        return { text, style: 'test' };
                    }
                }
            }
            for (const btn of buttons) {
                const text = btn.innerText.trim();
                if (/^[A-Z][A-Z0-9-]{1,7}$/.test(text)) {
                    const rect = btn.getBoundingClientRect();
                    if (rect.height > 15 && rect.width > 30) {
                        btn.click();
                        return { text, style: 'limited' };
                    }
                }
            }
            return null;
        }
    """
    )


def _discover_innings(page):
    """Discover all available innings from the dropdown."""
    try:
        _dismiss_overlays(page)
        page.evaluate("window.scrollTo(0, 500)")
        time.sleep(0.5)

        btn_info = _find_and_click_innings_button(page)
        if not btn_info:
            return []

        time.sleep(1.0)

        tippy = page.locator(".tippy-box")
        if not tippy.count():
            return []

        items = tippy.locator("li[title]").all()
        result = []
        current_title = btn_info["text"]
        for li in items:
            title = (li.get_attribute("title") or "").strip()
            if title:
                result.append({"title": title})

        page.keyboard.press("Escape")
        time.sleep(0.3)

        # Reorder: put the currently-displayed innings first
        reordered = []
        rest = []
        for item in result:
            if item["title"] == current_title:
                reordered.insert(0, item)
            else:
                rest.append(item)
        reordered.extend(rest)

        return reordered
    except Exception as e:
        print(f"  Warning: Innings discovery failed, using fallback: {e}", file=sys.stderr)
        try:
            page.keyboard.press("Escape")
        except Exception:
            pass
        return []


def _switch_to_innings(page, target_title):
    """Switch to a specific innings by clicking its dropdown item."""
    for attempt in range(3):
        _dismiss_overlays(page)

        page.evaluate("window.scrollTo(0, 0)")
        time.sleep(0.5)
        page.evaluate("window.scrollTo(0, 500)")
        time.sleep(0.5)

        btn_info = _find_and_click_innings_button(page)
        if not btn_info:
            if attempt < 2:
                time.sleep(1)
                continue
            raise Exception("Could not find innings dropdown button")

        time.sleep(1.0)

        tippy = page.locator(".tippy-box")
        if not tippy.count():
            if attempt < 2:
                page.evaluate("window.scrollTo(0, 0)")
                time.sleep(0.3)
                page.evaluate("window.scrollTo(0, 400)")
                time.sleep(0.5)
                btn_info2 = _find_and_click_innings_button(page)
                if btn_info2:
                    time.sleep(1.0)
                    if page.locator(".tippy-box").count():
                        tippy = page.locator(".tippy-box")
                    else:
                        continue
                else:
                    continue
            else:
                raise Exception("Tippy dropdown did not appear")

        # Click the target innings item via JS (Playwright locator clicks
        # are unreliable here — the tippy can close during locator resolution)
        clicked = page.evaluate(
            """
            (target) => {
                const tippy = document.querySelector('.tippy-box');
                if (!tippy) return 'no_tippy';
                const items = tippy.querySelectorAll('li[title]');
                for (const li of items) {
                    const title = (li.getAttribute('title') || '').trim();
                    if (title === target || title.includes(target) || target.includes(title)) {
                        const div = li.querySelector('div');
                        if (div) div.click();
                        else li.click();
                        return 'ok';
                    }
                }
                return 'not_found';
            }
        """,
            target_title,
        )

        if clicked == "ok":
            return target_title
        elif clicked == "no_tippy":
            if attempt < 2:
                continue
            raise Exception("Tippy dropdown closed before click")
        else:
            page.keyboard.press("Escape")
            raise Exception(f"Could not find '{target_title}' in dropdown")

    raise Exception(f"Failed to switch to '{target_title}' after 3 attempts")


def flatten_ball(ball):
    """Flatten a ball dict for tabular output."""
    pred = ball.get("predictions") or {}

    # Extract dismissal text (structured string)
    dismissal_text_obj = ball.get("dismissalText") or {}
    dismissal_text = dismissal_text_obj.get("long") if isinstance(dismissal_text_obj, dict) else None

    # Extract first event (DRS reviews, dropped catches, etc.)
    events = ball.get("events") or []
    first_event = events[0] if events else {}
    event_type = first_event.get("type")  # e.g. "DRS_REVIEW", "DROPPED_CATCH"

    return {
        "id": ball.get("id"),
        "inningNumber": ball.get("inningNumber"),
        "overNumber": ball.get("overNumber"),
        "ballNumber": ball.get("ballNumber"),
        "oversActual": ball.get("oversActual"),
        "oversUnique": ball.get("oversUnique"),
        "totalRuns": ball.get("totalRuns"),
        "batsmanRuns": ball.get("batsmanRuns"),
        "isFour": ball.get("isFour"),
        "isSix": ball.get("isSix"),
        "isWicket": ball.get("isWicket"),
        "dismissalType": ball.get("dismissalType"),
        "dismissalText": dismissal_text,
        "wides": ball.get("wides"),
        "noballs": ball.get("noballs"),
        "byes": ball.get("byes"),
        "legbyes": ball.get("legbyes"),
        "penalties": ball.get("penalties"),
        "wagonX": ball.get("wagonX"),
        "wagonY": ball.get("wagonY"),
        "wagonZone": ball.get("wagonZone"),
        "pitchLine": ball.get("pitchLine"),
        "pitchLength": ball.get("pitchLength"),
        "shotType": ball.get("shotType"),
        "shotControl": ball.get("shotControl"),
        "batsmanPlayerId": ball.get("batsmanPlayerId"),
        "bowlerPlayerId": ball.get("bowlerPlayerId"),
        "nonStrikerPlayerId": ball.get("nonStrikerPlayerId"),
        "outPlayerId": ball.get("outPlayerId"),
        "totalInningRuns": ball.get("totalInningRuns"),
        "totalInningWickets": ball.get("totalInningWickets"),
        "predicted_score": pred.get("score"),
        "win_probability": pred.get("winProbability"),
        "event_type": event_type,
        "drs_successful": first_event.get("isSuccessful") if event_type == "DRS_REVIEW" else None,
        "title": ball.get("title"),
        "timestamp": ball.get("timestamp"),
    }


def save_all_tables(balls, match_meta, innings_data, match_id, format_dir, output_dir):
    """Save balls, match, and innings tables as separate parquets.

    Returns dict with paths of saved files.
    """
    outdir = Path(output_dir) / format_dir
    outdir.mkdir(parents=True, exist_ok=True)
    saved = {}

    import pyarrow as pa
    import pyarrow.parquet as pq

    # Balls table
    if balls:
        flat = [flatten_ball(b) for b in balls]
        table = pa.Table.from_pylist(flat)
        outpath = outdir / f"{match_id}_balls.parquet"
        tmppath = outpath.with_suffix(".parquet.tmp")
        pq.write_table(table, tmppath)
        tmppath.replace(outpath)
        saved["balls"] = str(outpath)

    # Match metadata table (single row)
    if match_meta:
        table = pa.Table.from_pylist([match_meta])
        outpath = outdir / f"{match_id}_match.parquet"
        tmppath = outpath.with_suffix(".parquet.tmp")
        pq.write_table(table, tmppath)
        tmppath.replace(outpath)
        saved["match"] = str(outpath)

    # Innings table (one row per batsman per innings)
    if innings_data:
        for row in innings_data:
            row["match_id"] = match_id
        table = pa.Table.from_pylist(innings_data)
        outpath = outdir / f"{match_id}_innings.parquet"
        tmppath = outpath.with_suffix(".parquet.tmp")
        pq.write_table(table, tmppath)
        tmppath.replace(outpath)
        saved["innings"] = str(outpath)

    return saved


# ============================================================
# Fixtures table
# ============================================================

FIXTURE_COLUMNS = [
    "match_id", "series_id", "series_name", "format", "gender",
    "status", "start_date", "start_time", "title",
    "team1", "team1_abbrev", "team2", "team2_abbrev",
    "venue", "country", "status_text", "winner_team_id",
    "has_ball_by_ball",
]


def _load_known_series(output_dir, fixtures_file=None):
    """Load set of series_ids already present in fixtures.parquet."""
    import pyarrow.parquet as pq
    outpath = Path(fixtures_file) if fixtures_file else Path(output_dir) / "fixtures.parquet"
    if not outpath.exists():
        return set()
    try:
        col = pq.read_table(outpath, columns=["series_id"]).column("series_id")
        return {str(v.as_py()) for v in col}
    except Exception as e:
        print(f"  Warning: Could not read fixtures for known series (will re-discover all): {e}", file=sys.stderr)
        return set()


FORMAT_GENDER_DIRS = ["t20i_male", "t20i_female", "odi_male", "odi_female", "test_male", "test_female"]


def _load_bundled_ball_ids(output_dir):
    """Match IDs already in the combined balls bundles (output_dir/combined/).

    Since 2026-11-05 the daily workflow no longer uploads a per-match file once
    its match is in the uploaded bundle, so the next run restores no
    {match_id}_balls.parquet for it. The bundle is then the only record that the
    match was scraped; without this check every bundled match would be scraped
    again each run. Unreadable bundles raise: silently treating them as empty
    would re-scrape everything.
    """
    import pyarrow.parquet as pq
    ids = set()
    combined = Path(output_dir) / "combined"
    for fg in FORMAT_GENDER_DIRS:
        f = combined / f"cricinfo_balls_{fg}.parquet"
        if f.exists():
            col = pq.read_table(f, columns=["match_id"]).column("match_id")
            ids.update(str(v) for v in col.to_pylist() if v is not None)
    return ids


def _get_scraped_match_ids(output_dir):
    """Match IDs that already have ball-by-ball data: a per-match _balls.parquet
    file on disk, or a row in a combined balls bundle."""
    scraped = _load_bundled_ball_ids(output_dir)
    for fmt_dir in ["t20i_male", "t20i_female", "odi_male", "odi_female", "test_male", "test_female"]:
        d = Path(output_dir) / fmt_dir
        if d.exists():
            for f in d.glob("*_balls.parquet"):
                match_id = f.stem.replace("_balls", "")
                scraped.add(match_id)
    return scraped


def load_unscraped_fixtures(output_dir, format_filter=None, fixtures_file=None):
    """Load completed fixtures that need ball-by-ball scraping.

    Reads fixtures.parquet, filters for completed matches without ball-by-ball
    data (checking both the fixtures flag and filesystem), groups by series.

    Returns dict of series_id -> {series_name, format, gender, match_ids: [str]}
    """
    import pyarrow.parquet as pq

    outpath = Path(fixtures_file) if fixtures_file else Path(output_dir) / "fixtures.parquet"
    if not outpath.exists():
        return {}

    try:
        table = pq.read_table(outpath)
    except Exception as e:
        print(f"Error reading fixtures.parquet: {e}", file=sys.stderr)
        return {}

    # Check filesystem for matches already scraped (handles stale has_ball_by_ball flags)
    fs_scraped = _get_scraped_match_ids(output_dir)

    series_matches = {}
    for i in range(table.num_rows):
        row = {col: table.column(col)[i].as_py() for col in table.column_names}

        # Only completed matches
        if row.get("status") not in ("FINISHED", "POST"):
            continue

        # Skip if already has ball-by-ball (fixture flag or filesystem)
        if row.get("has_ball_by_ball"):
            continue
        match_id = str(row.get("match_id", ""))
        if match_id in fs_scraped:
            continue

        # Format filter
        if format_filter and row.get("format") != format_filter:
            continue

        series_id = str(row.get("series_id", ""))
        if not series_id:
            continue

        if series_id not in series_matches:
            series_matches[series_id] = {
                "series_name": row.get("series_name", ""),
                "format": row.get("format", ""),
                "gender": row.get("gender", "male"),
                "match_ids": [],
            }
        series_matches[series_id]["match_ids"].append(match_id)

    return series_matches


def save_fixtures(all_fixtures, output_dir, fixtures_file=None):
    """Save/update fixtures.parquet with all discovered matches.

    Merges new fixtures with any existing file, deduplicating by match_id
    (latest status wins for updated matches).
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    outpath = Path(fixtures_file) if fixtures_file else Path(output_dir) / "fixtures.parquet"

    # Normalize fixtures to consistent schema
    normalized = []
    for f in all_fixtures:
        row = {col: f.get(col, "") for col in FIXTURE_COLUMNS}
        # has_ball_by_ball defaults to False, will be updated later
        if row["has_ball_by_ball"] == "":
            row["has_ball_by_ball"] = False
        normalized.append(row)

    if not normalized:
        return

    # Load existing fixtures if present
    existing = {}
    if outpath.exists():
        try:
            old_table = pq.read_table(outpath)
            for i in range(old_table.num_rows):
                mid = str(old_table.column("match_id")[i].as_py())
                row = {}
                for col in old_table.column_names:
                    row[col] = old_table.column(col)[i].as_py()
                existing[mid] = row
        except Exception as e:
            print(f"  Warning: Could not read existing fixtures.parquet: {e}", file=sys.stderr)
            print(f"  SKIPPING save to avoid data loss (file may be locked by sync)", file=sys.stderr)
            return None  # Don't overwrite with partial data

    # Merge: new fixtures overwrite existing (by match_id)
    for row in normalized:
        mid = row["match_id"]
        if mid in existing:
            # Preserve has_ball_by_ball from existing if new doesn't set it
            old = existing[mid]
            if old.get("has_ball_by_ball") and not row.get("has_ball_by_ball"):
                row["has_ball_by_ball"] = old["has_ball_by_ball"]
        existing[mid] = row

    # Write merged fixtures
    all_rows = list(existing.values())
    # Ensure all rows have all columns
    for row in all_rows:
        for col in FIXTURE_COLUMNS:
            if col not in row:
                row[col] = False if col == "has_ball_by_ball" else ""

    try:
        table = pa.Table.from_pylist(all_rows)
        Path(output_dir).mkdir(parents=True, exist_ok=True)
        # Atomic write: write to temp file then rename to avoid corruption
        tmppath = outpath.with_suffix(".parquet.tmp")
        pq.write_table(table, tmppath)
        tmppath.replace(outpath)
        return str(outpath)
    except Exception as e:
        print(f"  Warning: Failed to write fixtures.parquet: {e}", file=sys.stderr)
        return None


def mark_fixtures_scraped(output_dir, match_ids, fixtures_file=None):
    """Update has_ball_by_ball=True for scraped match IDs in fixtures.parquet."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    outpath = Path(fixtures_file) if fixtures_file else Path(output_dir) / "fixtures.parquet"
    if not outpath.exists() or not match_ids:
        return

    try:
        table = pq.read_table(outpath)
        rows = []
        scraped_set = set(str(mid) for mid in match_ids)
        for i in range(table.num_rows):
            row = {}
            for col in table.column_names:
                row[col] = table.column(col)[i].as_py()
            if str(row.get("match_id")) in scraped_set:
                row["has_ball_by_ball"] = True
            rows.append(row)
        # Atomic write: temp file then rename to avoid corruption on crash
        tmppath = outpath.with_suffix(".parquet.tmp")
        pq.write_table(pa.Table.from_pylist(rows), tmppath)
        tmppath.replace(outpath)
    except Exception as e:
        print(f"  Warning: Failed to update fixtures with scraped status: {e}", file=sys.stderr)


def _infer_gender(name):
    """Infer gender from series name.

    Delegates to the canonical infer_gender() from series_cache.
    """
    return infer_gender(name=name)


def load_series_list(series_list_path, format_filter=None, max_series=10):
    """Load series from series_list.csv, filtered by format."""
    series = []
    with open(series_list_path, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            if format_filter and row.get("format") != format_filter:
                continue
            # Infer gender if not in CSV
            if not row.get("gender"):
                row["gender"] = _infer_gender(row.get("name", ""))
            series.append(row)

    # Most recent first (higher series_id = newer)
    series.sort(key=lambda s: int(s.get("series_id", 0)), reverse=True)
    return series[:max_series]


def main():
    parser = argparse.ArgumentParser(description="Cricinfo Ball-by-Ball Scraper")
    parser.add_argument("--series", type=int, nargs="*", help="Specific series IDs")
    parser.add_argument(
        "--format", choices=["t20i", "odi", "test"], help="Filter by format"
    )
    parser.add_argument(
        "--max-series", type=int, default=3, help="Max series per format"
    )
    parser.add_argument(
        "--max-matches", type=int, default=50, help="Max matches per series"
    )
    parser.add_argument(
        "--output-dir",
        type=str,
        default=os.environ.get("CRICINFO_OUTPUT_DIR", str(DEFAULT_OUTPUT)),
        help="Output directory for scraped data (default: ../cricinfo relative to script)",
    )
    parser.add_argument(
        "--series-list",
        type=str,
        default=os.environ.get("CRICINFO_SERIES_LIST", str(DEFAULT_SERIES_LIST)),
        help="Path to series_list.csv",
    )
    parser.add_argument(
        "--system-chrome",
        action="store_true",
        help="Use system Chrome instead of Playwright's bundled Chromium",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Re-scrape matches even if output files already exist",
    )
    parser.add_argument(
        "--skip-metadata-only",
        action="store_true",
        help="Skip matches that have _match.parquet but no _balls.parquet (already visited, no ball data)",
    )
    parser.add_argument(
        "--skip-known",
        action="store_true",
        help="Skip series already present in fixtures.parquet",
    )
    parser.add_argument(
        "--scan-parquets",
        action="store_true",
        help="Use build_series_list() to auto-discover series from parquets + CSV",
    )
    parser.add_argument(
        "--fixtures-only",
        action="store_true",
        help="Fast fixture discovery only (no ball-by-ball scraping). Uses in-browser "
             "fetch() for ~4x speedup over full page navigation.",
    )
    parser.add_argument(
        "--from-fixtures",
        action="store_true",
        help="Scrape matches identified as unscraped in fixtures.parquet. "
             "Only visits series that have completed matches without ball-by-ball data, "
             "skipping everything else. Run --fixtures-only first to populate the table.",
    )
    parser.add_argument(
        "--fixtures-file",
        type=str,
        default=None,
        help="Custom path to fixtures parquet file (default: {output_dir}/fixtures.parquet). "
             "Useful for running parallel scrapers per format without write conflicts.",
    )
    parser.add_argument(
        "--no-fast-api",
        action="store_true",
        help="Disable direct in-browser API pagination and use legacy scroll loop only.",
    )
    parser.add_argument(
        "--no-block-ads",
        action="store_true",
        help="Disable 3rd-party ad/tracker/media request blocking.",
    )
    args = parser.parse_args()

    output_dir = Path(args.output_dir)
    series_list_path = Path(args.series_list)
    fixtures_file = args.fixtures_file

    target_match_ids = None  # Set by --from-fixtures to filter within series

    # Determine which series to scrape
    if args.from_fixtures:
        # Smart mode: only visit series with unscraped completed matches
        unscraped = load_unscraped_fixtures(
            output_dir, format_filter=args.format, fixtures_file=fixtures_file
        )
        if not unscraped:
            print("No unscraped fixtures found in fixtures.parquet")
            print("Run with --fixtures-only first to populate the fixtures table")
            return

        total_target = sum(len(info["match_ids"]) for info in unscraped.values())
        print(f"From fixtures: {total_target} unscraped matches across {len(unscraped)} series")

        # Look up series URLs from CSV for reliable navigation
        merged = build_series_list(
            csv_path=str(series_list_path),
            cricinfo_dir=str(output_dir),
        )

        target_series = []
        target_match_ids = {}
        for sid, info in sorted(unscraped.items(),
                                key=lambda x: int(x[0]), reverse=True):
            csv_info = merged.get(sid, {})
            target_series.append({
                "series_id": sid,
                "name": info["series_name"] or csv_info.get("name", f"Series {sid}"),
                "format": info["format"] or csv_info.get("format", ""),
                "gender": info["gender"] or csv_info.get("gender", "male"),
                "url": csv_info.get("url", ""),
            })
            target_match_ids[sid] = set(info["match_ids"])
    elif args.series:
        # Explicit series IDs: look up in merged series list
        merged = build_series_list(
            csv_path=str(series_list_path),
            cricinfo_dir=str(output_dir) if args.scan_parquets else None,
        )
        target_series = []
        for sid in args.series:
            sid_str = str(sid)
            if sid_str in merged:
                target_series.append(merged[sid_str])
            else:
                fallback_fmt = args.format or "t20i"
                if not args.format:
                    print(f"  WARNING: Series {sid} not in CSV and no --format specified, defaulting to '{fallback_fmt}'")
                target_series.append(
                    {
                        "series_id": sid_str,
                        "format": fallback_fmt,
                        "name": f"Series {sid}",
                        "url": "",
                        "gender": "male",
                    }
                )
    elif args.scan_parquets:
        # Auto-discover: use build_series_list with parquet scanning
        merged = build_series_list(
            csv_path=str(series_list_path),
            cricinfo_dir=str(output_dir),
        )
        all_entries = sorted(merged.values(),
                             key=lambda s: int(s.get("series_id", 0)), reverse=True)
        if args.format:
            all_entries = [s for s in all_entries if s.get("format") == args.format]
            target_series = all_entries[:args.max_series]
        else:
            target_series = []
            for fmt in ["t20i", "odi", "test"]:
                fmt_entries = [s for s in all_entries if s.get("format") == fmt]
                target_series.extend(fmt_entries[:args.max_series])
    elif args.format:
        target_series = load_series_list(
            series_list_path, format_filter=args.format, max_series=args.max_series
        )
    else:
        target_series = []
        for fmt in ["t20i", "odi", "test"]:
            target_series.extend(
                load_series_list(
                    series_list_path, format_filter=fmt, max_series=args.max_series
                )
            )

    # Skip series already in fixtures.parquet (if --skip-known)
    if args.skip_known:
        known_series = _load_known_series(output_dir)
        before = len(target_series)
        target_series = [s for s in target_series if s["series_id"] not in known_series]
        skipped = before - len(target_series)
        print(f"Skip-known: {skipped} series already in fixtures, {len(target_series)} remaining")

    print(f"Target: {len(target_series)} series")
    if len(target_series) <= 20:
        for s in target_series:
            suffix = ""
            if target_match_ids and s['series_id'] in target_match_ids:
                suffix = f" [{len(target_match_ids[s['series_id']])} matches]"
            print(f"  {s['series_id']}: {s['name']} ({s['format']}){suffix}")
    else:
        for s in target_series[:10]:
            suffix = ""
            if target_match_ids and s['series_id'] in target_match_ids:
                suffix = f" [{len(target_match_ids[s['series_id']])} matches]"
            print(f"  {s['series_id']}: {s['name']} ({s['format']}){suffix}")
        print(f"  ... and {len(target_series) - 10} more")
    print()

    if not target_series:
        print("No series to process")
        return

    # Browser launch options
    launch_opts = {
        "headless": False,
        "args": ["--disable-blink-features=AutomationControlled"],
    }
    if args.system_chrome:
        launch_opts["channel"] = "chrome"

    all_fixtures = []  # Collect fixtures across all series
    scraped_match_ids = []  # Track successfully scraped matches
    # Matches already in the combined balls bundles count as scraped (see
    # _load_bundled_ball_ids). Loaded once: the bundles are not rebuilt mid-run.
    bundled_ball_ids = set() if args.force else _load_bundled_ball_ids(output_dir)
    print(f"Combined bundles already hold ball-by-ball for {len(bundled_ball_ids):,} matches")

    with sync_playwright() as p:
        browser = p.chromium.launch(**launch_opts)
        _register_browser(browser, pidfile_dir=str(output_dir))
        context = browser.new_context(
            viewport={"width": 1280, "height": 900},
            locale="en-US",
        )
        stealth.apply_stealth_sync(context)
        _attach_ad_blocker(context, enabled=not args.no_block_ads)

        page = context.new_page()

        # --fixtures-only: fast path using in-browser fetch()
        if args.fixtures_only:
            # Visit Cricinfo once to establish Akamai cookies
            page.goto("https://www.espncricinfo.com/", wait_until="domcontentloaded", timeout=30000)
            time.sleep(3)
            print("Browser session established, starting fast fixture discovery...\n")

            success = 0
            errors = 0
            total_fixtures_count = 0
            start_time = time.time()
            pending_fixtures = []  # Batch for periodic save

            for i, series_info in enumerate(target_series):
                series_id = series_info["series_id"]
                fmt = series_info.get("format", "t20i")
                gender = series_info.get("gender", "male")
                name = series_info.get("name", "")
                url = series_info.get("url") or f"https://www.espncricinfo.com/series/{series_id}"

                fixtures = fetch_fixtures_fast(
                    page, url, series_id,
                    series_name=name, series_format=fmt, series_gender=gender,
                )

                if fixtures:
                    success += 1
                    total_fixtures_count += len(fixtures)
                    all_fixtures.extend(fixtures)
                    pending_fixtures.extend(fixtures)
                    upcoming = sum(1 for f in fixtures if f["status"] not in ("FINISHED", "POST"))
                    print(f"  [{i+1}/{len(target_series)}] {series_id}: {name[:55]} -> {len(fixtures)} ({upcoming} upcoming)")
                else:
                    errors += 1
                    if errors <= 20:  # Only print first 20 errors
                        print(f"  [{i+1}/{len(target_series)}] {series_id}: {name[:55]} -> no data")

                # Batch save every 50 series (reduces I/O overhead)
                if (i + 1) % 50 == 0:
                    if pending_fixtures:
                        save_fixtures(pending_fixtures, output_dir, fixtures_file=fixtures_file)
                        pending_fixtures = []
                    elapsed = time.time() - start_time
                    rate = (i + 1) / elapsed
                    print(f"\n  --- Progress: {i+1}/{len(target_series)} ({rate:.1f}/sec), "
                          f"{success} ok, {errors} empty, {total_fixtures_count} fixtures ---\n")
                    time.sleep(0.3)

            # Final save for any remaining
            if pending_fixtures:
                save_fixtures(pending_fixtures, output_dir, fixtures_file=fixtures_file)

            elapsed = time.time() - start_time
            print(f"\n{'='*60}")
            print(f"FIXTURES DONE: {success} series, {total_fixtures_count} fixtures in {elapsed:.0f}s")
            print(f"({errors} series returned no data)")
            print(f"{'='*60}")

            context.close()
            _cleanup_browser()

            # A refresh that fetched NOTHING is a systemic failure -- Akamai
            # blocking every request, or a __NEXT_DATA__ shape change -- not an
            # empty result. fetch_fixtures_fast() catches every error internally
            # and returns [], so without this the process exits 0 having
            # refreshed zero of the series it visited, and the workflow step
            # calling it (continue-on-error, by design) reports success. That is
            # precisely the silently-stuck-state failure this feature exists to
            # fix, recreated one layer up.
            #
            # Only the zero case fails. Partial degradation (say 300 of 450
            # erroring) is reported to the step summary instead, because there is
            # no measured baseline error rate here to set a threshold against and
            # an invented cutoff would just trade silence for false alarms.
            if target_series and success == 0:
                print(
                    f"::error::--fixtures-only visited {len(target_series)} series and got zero "
                    f"successful fetches. That is bot detection or a site format change, not an "
                    f"empty result. Failing so the caller's exit status is truthful.",
                    file=sys.stderr,
                )
                sys.exit(1)
            return

        total_matches = 0
        total_balls = 0
        total_rich = 0
        series_since_recycle = 0
        RECYCLE_EVERY = 20  # Recycle browser context every N series to free RAM

        for series_info in target_series:
            # Periodically recycle context to prevent Chrome memory bloat
            series_since_recycle += 1
            if series_since_recycle > RECYCLE_EVERY:
                try:
                    context.close()
                except Exception as e:
                    print(f"  Warning: context.close() failed during recycling: {e}", file=sys.stderr)
                context = browser.new_context(
                    viewport={"width": 1280, "height": 900},
                    locale="en-US",
                )
                stealth.apply_stealth_sync(context)
                _attach_ad_blocker(context, enabled=not args.no_block_ads)
                page = context.new_page()
                series_since_recycle = 0

            series_id = series_info["series_id"]
            fmt = series_info.get("format", "t20i")
            gender = series_info.get("gender", "male")
            max_innings = int(
                series_info.get("max_innings", 4 if fmt == "test" else 2)
            )
            print(f"\n{'='*60}")
            print(f"Series: {series_info['name']} (id={series_id}, format={fmt}, gender={gender})")
            print(f"{'='*60}")

            finished_matches, series_fixtures = discover_matches(
                page, series_id,
                series_url=series_info.get("url") or None,
                series_name=series_info.get("name"),
                series_format=fmt,
                series_gender=gender,
            )

            # Save fixtures incrementally (survives crashes/timeouts)
            if series_fixtures:
                all_fixtures.extend(series_fixtures)
                upcoming_count = sum(1 for f in series_fixtures if f["status"] not in ("FINISHED", "POST"))
                print(f"  Fixtures: {len(series_fixtures)} total ({upcoming_count} upcoming)")
                save_fixtures(series_fixtures, output_dir, fixtures_file=fixtures_file)

            # In --from-fixtures mode, only scrape the specific target matches
            if target_match_ids and series_id in target_match_ids:
                target_ids = target_match_ids[series_id]
                finished_matches = [m for m in finished_matches if m["match_id"] in target_ids]

            if not finished_matches:
                print(f"  No completed matches to scrape")
                time.sleep(0.5)  # Throttle between series to avoid rate limiting
                continue

            print(f"  Found {len(finished_matches)} completed matches")
            finished_matches = finished_matches[: args.max_matches]

            for match in finished_matches:
                match_id = match["match_id"]
                teams = " vs ".join(match["teams"][:2])
                print(f"\n  Match {match_id}: {teams}")

                # Skip if already scraped in ANY format dir (unless --force)
                if not args.force:
                    already_scraped = str(match_id) in bundled_ball_ids
                    has_metadata = False
                    for check_fmt in ["t20i_male", "t20i_female", "odi_male", "odi_female", "test_male", "test_female"]:
                        check_dir = output_dir / check_fmt
                        if check_dir.exists():
                            if list(check_dir.glob(f"{match_id}_balls.*")):
                                already_scraped = True
                                break
                            if list(check_dir.glob(f"{match_id}_match.*")):
                                has_metadata = True
                    if already_scraped:
                        print(f"    Already scraped, skipping")
                        scraped_match_ids.append(match_id)  # Already has ball-by-ball
                        continue
                    if has_metadata and args.skip_metadata_only:
                        print(f"    Metadata only (no balls), skipping")
                        continue

                match_url = f"https://www.espncricinfo.com/series/{match['series_slug']}/{match['slug']}-{match_id}"

                try:
                    t0 = time.time()
                    result = scrape_match_commentary(
                        browser, context, page, match_url, max_innings=max_innings,
                        use_fast_api=not args.no_fast_api,
                        block_ads=not args.no_block_ads,
                    )
                    elapsed = time.time() - t0

                    # Use detected format/gender, fall back to CSV values
                    save_fmt = result.get("detected_format") or fmt
                    save_gender = result.get("detected_gender") or gender
                    if not save_gender:
                        save_gender = "male"
                        print(f"    WARNING: Could not detect gender, defaulting to 'male'")
                    format_dir = f"{save_fmt}_{save_gender}"

                    if result.get("detected_format") and result["detected_format"] != fmt:
                        print(f"    (auto-detected format: {result['detected_format']}, CSV said: {fmt})")

                    balls = result["balls"]
                    match_meta = result.get("match_meta")
                    innings_data = result.get("innings_data")

                    if balls or match_meta or innings_data:
                        saved = save_all_tables(
                            balls, match_meta, innings_data,
                            match_id, format_dir, output_dir
                        )
                        tables_saved = list(saved.keys())
                        if balls:
                            rich = sum(
                                1 for b in balls if b.get("wagonX") is not None
                            )
                            label = "hawkeye" if result["has_hawkeye"] else "basic"
                            print(
                                f"    -> Saved {len(balls)} balls ({rich} {label}) + tables {tables_saved} to {format_dir}/ [{elapsed:.0f}s]"
                            )
                            total_matches += 1
                            total_balls += len(balls)
                            total_rich += rich
                            scraped_match_ids.append(match_id)
                        else:
                            print(
                                f"    -> Saved metadata only (tables {tables_saved}) to {format_dir}/ [{elapsed:.0f}s]"
                            )
                    elif result.get("scorecard"):
                        sc = result["scorecard"]
                        print(
                            f"    -> Scorecard only: {sc.get('title', 'unknown')} [{elapsed:.0f}s]"
                        )
                    else:
                        print(f"    No data found [{elapsed:.0f}s]")

                    # Log any innings failures to CSV
                    for fail in result.get("innings_failures", []):
                        log_scrape_error(
                            output_dir,
                            timestamp=time.strftime("%Y-%m-%dT%H:%M:%S"),
                            match_id=match_id,
                            series_id=series_id,
                            series_name=series_info.get("name", ""),
                            format=result.get("detected_format") or fmt,
                            teams=teams,
                            innings_expected=result.get("innings_expected", ""),
                            innings_scraped=result.get("innings_scraped", ""),
                            failed_innings=fail["innings"],
                            error_type=fail["error_type"],
                            error_message=fail["error_message"][:200],
                        )
                except Exception as e:
                    print(f"    ERROR: {e}")
                    log_scrape_error(
                        output_dir,
                        timestamp=time.strftime("%Y-%m-%dT%H:%M:%S"),
                        match_id=match_id,
                        series_id=series_id,
                        series_name=series_info.get("name", ""),
                        format=fmt,
                        teams=teams,
                        error_type="match_error",
                        error_message=str(e)[:200],
                    )

                time.sleep(1)

        _cleanup_browser()

    # Mark scraped matches in fixtures + print summary
    if scraped_match_ids:
        mark_fixtures_scraped(output_dir, scraped_match_ids, fixtures_file=fixtures_file)
    if all_fixtures:
        fixture_upcoming = sum(1 for f in all_fixtures if f["status"] not in ("FINISHED", "POST"))
        fx_path = fixtures_file or f"{output_dir}/fixtures.parquet"
        print(f"\nFixtures: {len(all_fixtures)} total ({fixture_upcoming} upcoming) saved incrementally to {fx_path}")

    print(f"\n{'='*60}")
    print(f"DONE: {total_matches} matches, {total_balls} balls, {total_rich} rich")
    print(f"{'='*60}")


if __name__ == "__main__":
    main()
