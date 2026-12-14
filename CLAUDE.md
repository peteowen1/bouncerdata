# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Docs

Git workflow (branch, PR-to-main) is in the global and parent CLAUDE.md, not restated here. Large data files are gitignored — distributed via GitHub Releases (see "Directory Structure" below). Verse-level docs (reviews, plans, decision log, work queue) live in the parent's `bouncerverse/docs/` — start at `../docs/HOME.md`.

## Directory Structure

Workflows live in `.github/workflows/`, local scripts in `scripts/` (R/Python/shell — run `ls scripts/` for the current list). Data directories: `bouncer.duckdb` (main DB), `models/`, `cricinfo/` (`{format}_{gender}/` per-match tables + `_archive/`), `fox_cricket/`, `json_files/`, `parquet/`, `source/`, `blog/`, `manifests/`, `checkpoints/`, `temp_*/`.

**Gitignored (large/regenerable):** `*.duckdb`, `models/*.ubj`, `models/*.rds`, `cricinfo/`, `fox_cricket/`, `json_files/`, `temp_*/`
These files are distributed via GitHub Releases, not tracked in git.

## Release Tags

| Tag | Content | Source |
|-----|---------|--------|
| `cricsheet` | Cricsheet parquet files + manifest.json | Automated daily |
| `foxsports` | Fox Sports combined parquets per format | Automated daily |
| `cricinfo` | Cricinfo per-match tables (balls, match metadata, innings scorecards) | Automated daily |
| `player_rating` | Per-delivery player skill indices for all formats (~530MB) | After pipeline run |
| `team_rating` | Per-delivery team skill indices for all formats (~530MB) | After pipeline run |
| `venue_rating` | Per-delivery venue skill indices for all formats (~350MB) | After pipeline run |
| `core` | Full database exports (matches, deliveries, players) | Manual |
| `predictions-cache` | Cached pipeline aggregates (~50MB) for GHA predictions | Uploaded from bouncer |

## Local Scripts

```bash
# Export DuckDB tables to parquet (run from bouncerdata/)
Rscript scripts/export_parquets.R

# Upload parquets to a release
Rscript scripts/upload_to_release.R
Rscript scripts/upload_core_release.R     # Full core release (matches, deliveries, players)

# Create release assets (parquets + manifest)
Rscript scripts/create_release_assets.R
Rscript scripts/full_export_and_upload.R  # End-to-end export + upload

# Download and classify Cricsheet JSON
Rscript scripts/sync_cricsheet.R

# Check for new data
Rscript scripts/check_updates.R

# Build player data for blog/website
Rscript scripts/build_player_details.R   # Player detail pages
Rscript scripts/build_player_lookup.R    # Player search/lookup data

# Discover new Cricinfo series (uses Playwright + stealth)
python scripts/discover_series.py --system-chrome --dry-run   # Preview only
python scripts/discover_series.py --system-chrome --update     # Append to CSV
```

## Automated Data Scraping (GitHub Actions)

Workflows live in THIS repo (`.github/workflows/`) so `GITHUB_TOKEN` has release upload permission.

| Workflow | Schedule | Purpose |
|----------|----------|---------|
| `cricsheet-daily.yml` | 7 AM UTC | Incremental Cricsheet sync |
| `foxsports-daily.yml` | 10 AM UTC | Fox Sports scraping with headless Chrome |
| `cricinfo-daily.yml` | 12 PM UTC | ESPN Cricinfo ball-by-ball Hawkeye data via Playwright |
| `build-blog-data.yml` | Manual dispatch + after `predictions-complete`/Cricinfo Scrape | Aggregate skill data → Cloudflare R2 for blog/website |

**Build Blog Data:**
- Downloads from releases: `player_rating`, `team_rating`, `venue_rating` (skill parquets), `player-rating-v2`, `player-rating-tsa`, `cricsheet` (`players.parquet`), `player_details`, `cricinfo` (combined ball bundles) and `predictions-latest` (`predictions.parquet`)
- Aggregates with `scripts/build_blog_data.R` into compact parquets in `blog/`: the original 16 (12 leaderboard [batting/bowling/teams/venues × format] + 3 ball-by-ball [balls-{t20i,odi,test}] + player-names.parquet) plus `player-ratings-v2`, `player-values-v2`, `player-rating-tsa`, `player-rating-history-{bucket}` and `player-rating-top10-history`. By default the script does NOT write the `{fmt}-teams`, `{fmt}-venues`, `player-values-v2` or `player-rating-top10-history` parquets, because the bouncer v3/v4 R2 export pipeline owns those files and a daily run would clobber them; they are written only when `WRITE_LEGACY_TEAM_VENUE=1` (teams/venues), `WRITE_LEGACY_PLAYER_VALUES_V2=1` or `WRITE_LEGACY_TOP10_HISTORY=1` is set. The upload step sends every `blog/*.parquet`, so the script and workflow are the source of truth for the set
- Uploads to Cloudflare R2 bucket `inthegame-data` via `wrangler`
- Trigger: `gh workflow run build-blog-data.yml --repo peteowen1/bouncerdata --ref dev`

**Cricsheet Daily:**
- Downloads `recently_added_7_json.zip`, parses new matches, merges with existing parquets
- Uploads to release tag `cricsheet`
- Uses `piggyback` R package for GitHub release uploads
- Workaround: Forces `jsonlite` parser (RcppSimdJson has array simplification issues)

**Fox Sports Daily:**
- Uses `browser-actions/setup-chrome` + `chromote` for headless browser automation
- Extracts userkey from Fox Sports API via browser network intercept
- Scrapes formats: BBL, WBBL, TEST, T20I, WT20I, ODI, WODI
- Uploads combined parquets to release tag `foxsports`

**Cricinfo Daily:**
- Auto-discovers new series via `discover_series.py` pre-step (`continue-on-error: true`)
- Uses Playwright + stealth in headed mode (via Xvfb) to scrape ESPN Cricinfo
- Produces 3 tables per match: `_balls` (Hawkeye), `_match` (metadata), `_innings` (scorecards)
- Output: `cricinfo/{format}_{gender}/{match_id}_{table}.parquet`
- Uploads per-match assets AND 18 "combined" bundle assets (`cricinfo_{table}_{format}_{gender}.parquet`) to release tag `cricinfo`
- A guard step fails the job before any scraping if the release has >= 950/1000 assets (GitHub's per-release cap) — see "Cricinfo asset cap" below
- Any per-match or bundle asset upload failure now fails the job (previously warn-only)

**Cricinfo asset cap (emergency guard added 2026-07-10; incident detail in `../docs/reviews/FABLE-REVIEW.md` H7):**
- GitHub caps releases at 1000 assets; per-match uploads (3 assets/match, never pruned) are what threaten it. `cricinfo-daily.yml` has an early "Check cricinfo release asset-count headroom" step that fails loudly (pointing back to this section) once the release hits 950 assets, and per-file upload failures fail the job instead of warning.
- **Only the 18 combined bundle assets + `fixtures.parquet` are ever read remotely** (`bouncer::load_cricinfo_remote()`); per-match assets exist solely so the next day's run can restore local "already scraped" state. This means old per-match assets are safe to delete once their `match_id` is verified present in the matching bundle.
- **When the guard trips**, use the `consolidate-cricinfo-assets` skill — it dedupes old per-match assets against the combined bundles to reclaim release headroom (dry-run → review → execute, never automated, never run by CI). The skill carries the full runbook: classification logic, safety checks, and the `--min-age-hours` protection against racing a concurrent scrape.
- **Growth stopped 2026-11-05:** the scraper now counts a match in a combined balls bundle as already scraped (`_load_bundled_ball_ids` in `cricinfo_scraper.py`, both the fixtures path and the series path; series discovery reads the match bundles too), and the upload step uploads the bundles first and then skips any per-match file whose match is in a bundle that uploaded cleanly (if any bundle fails, nothing is skipped). Before this, deleting per-match files made the series path re-scrape those matches: 100 of the 195 files uploaded on 2026-11-05 re-created files the consolidation had just deleted. What still accumulates: `_match`/`_innings` files for matches with no ball-by-ball (bundles exclude those by design, `combine_cricinfo_parquets.py:197-202`); 532 such files for 340 matches on 2026-11-05. They are what the consolidation script reports as UNSAFE: not matches missing from the bundles, but the only copy of metadata for matches without ball-by-ball, so keep them.

**Manual Triggers:**
```bash
# Trigger Cricsheet sync
gh workflow run cricsheet-daily.yml --repo peteowen1/bouncerdata

# Force full rebuild (downloads all_json.zip ~93MB)
gh workflow run cricsheet-daily.yml --repo peteowen1/bouncerdata -f force_full_rebuild=true

# Fox Sports with specific formats/years
gh workflow run foxsports-daily.yml --repo peteowen1/bouncerdata -f formats=BBL,TEST -f years=2024,2025

# Cricinfo scrape (optional: specify series IDs and/or format filter)
gh workflow run cricinfo-daily.yml --repo peteowen1/bouncerdata -f series_ids=1455609 -f format=test
```

**Troubleshooting:**
```bash
gh run list --workflow=cricsheet-daily.yml --repo peteowen1/bouncerdata
gh run view <run_id> --log --repo peteowen1/bouncerdata
```
Failed runs auto-create GitHub issues with labels `workflow-failure` + `cricsheet`/`foxsports`

## Parquet File Naming

Deliveries and matches are partitioned by `{match_type}_{gender}`:
- `deliveries_T20_male.parquet`, `deliveries_Test_female.parquet`
- `matches_ODI_male.parquet`, etc.

Core tables: `players.parquet`, `team_elo.parquet`, `manifest.json`

## Database Schema (bouncer.duckdb)

Uses DuckDB schemas: `cricsheet.*`, `cricinfo.*`, `main.*`. The table list, column names and delivery ID format are in `bouncer/CLAUDE.md` (Database Schema); `cricsheet.deliveries` is partitioned by match_type/gender in the parquet exports.

The live 3-way ELO tables are `main.{gender}_{format}_3way_elo` (e.g. `mens_t20_3way_elo`). The unprefixed `{format}_3way_elo` names are legacy and unpopulated (bouncerverse#63); do not read them.

## Required Secrets (GitHub Actions)

| Secret | Used By | Purpose |
|--------|---------|---------|
| `GITHUB_TOKEN` | All workflows | Release uploads (auto-provided) |
| `WORKFLOW_PAT` | cricsheet-daily, cricinfo-daily, build-blog-data | Cross-repo release uploads + repository_dispatch; build-blog-data uses it as `GH_TOKEN` to download releases |
| `CLOUDFLARE_R2_TOKEN` | build-blog-data | Cloudflare R2 API token |
| `CLOUDFLARE_ACCOUNT_ID` | build-blog-data | Cloudflare account ID |

## Key R Dependencies

Workflows install from GitHub: `peteowen1/bouncer@dev`

Core packages: `arrow`, `piggyback`, `httr2`, `jsonlite`, `chromote` (Fox Sports only)
