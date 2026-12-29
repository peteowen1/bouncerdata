# CLAUDE.md

Data repo for the bouncer cricket pipeline. Git workflow (branch, PR-to-main) is in the global and parent CLAUDE.md; verse-level docs are in the parent's `bouncerverse/docs/` (start at `../docs/HOME.md`). The table list, column names and delivery ID format are in `../bouncer/CLAUDE.md` and `../bouncer/DATA_DICTIONARY.md`.

Workflows live in `.github/workflows/` in THIS repo so `GITHUB_TOKEN` has release upload permission; local scripts are in `scripts/` (R/Python/shell; `ls scripts/`). **Large data is gitignored and distributed via GitHub Releases** (`*.duckdb`, `models/*.ubj`, `models/*.rds`, `cricinfo/`, `fox_cricket/`, `json_files/`, `temp_*/`); parquets are partitioned by `{match_type}_{gender}` (e.g. `deliveries_T20_male.parquet`).

## Release tags

| Tag | Content | Source |
|-----|---------|--------|
| `cricsheet` | Cricsheet parquet files + manifest.json | Automated daily |
| `foxsports` | Fox Sports combined parquets per format | Automated daily |
| `cricinfo` | Cricinfo per-match tables (balls, match metadata, innings scorecards) | Automated daily |
| `player_rating` | Per-delivery player skill indices, all formats (~530MB) | After pipeline run |
| `team_rating` | Per-delivery team skill indices (~530MB) | After pipeline run |
| `venue_rating` | Per-delivery venue skill indices (~350MB) | After pipeline run |
| `core` | Full database exports (matches, deliveries, players) | Manual |
| `predictions-cache` | Cached pipeline aggregates (~50MB) for GHA predictions | Uploaded from bouncer |

Local export and upload scripts are `scripts/export_parquets.R`, `upload_to_release.R`, `upload_core_release.R`, `create_release_assets.R` and `full_export_and_upload.R`; `scripts/sync_cricsheet.R` downloads and classifies Cricsheet JSON; `scripts/check_updates.R` checks for new data. For new Cricinfo series: `python scripts/discover_series.py --system-chrome --dry-run` previews and `--update` appends to the CSV (Playwright + stealth).

## GitHub Actions

| Workflow | Schedule | Purpose |
|----------|----------|---------|
| `cricsheet-daily.yml` | 7 AM UTC | Incremental Cricsheet sync |
| `foxsports-daily.yml` | 10 AM UTC | Fox Sports scraping with headless Chrome |
| `cricinfo-daily.yml` | 12 PM UTC | ESPN Cricinfo ball-by-ball Hawkeye data via Playwright |
| `build-blog-data.yml` | Manual dispatch + after `predictions-complete` / Cricinfo Scrape | Aggregate skill data to Cloudflare R2 for the blog |

Failed runs auto-create GitHub issues labelled `workflow-failure` + `cricsheet`/`foxsports`. Manual triggers: `gh workflow run <file>.yml --repo peteowen1/bouncerdata` with the inputs below.

- **Cricsheet daily:** downloads `recently_added_7_json.zip`, parses new matches, merges with existing parquets, uploads with `piggyback`. `-f force_full_rebuild=true` downloads `all_json.zip` (~93MB). It forces the `jsonlite` parser because RcppSimdJson has array simplification issues.
- **Fox Sports daily:** `browser-actions/setup-chrome` + `chromote`; extracts the userkey from the Fox Sports API via browser network intercept; scrapes BBL, WBBL, TEST, T20I, WT20I, ODI, WODI (`-f formats=BBL,TEST -f years=2024,2025`).
- **Cricinfo daily:** auto-discovers new series via a `discover_series.py` pre-step (`continue-on-error: true`); Playwright + stealth in headed mode (via Xvfb). Produces 3 tables per match (`_balls` Hawkeye, `_match`, `_innings`) as `cricinfo/{format}_{gender}/{match_id}_{table}.parquet`, uploading per-match assets AND 18 combined bundle assets (`cricinfo_{table}_{format}_{gender}.parquet`) to the `cricinfo` release. Any per-match or bundle upload failure fails the job. Optional inputs: `-f series_ids=1455609 -f format=test`.
- **Build blog data:** downloads `player_rating`, `team_rating`, `venue_rating`, `player-rating-v2`, `player-rating-tsa`, `cricsheet` (`players.parquet`), `player_details`, `cricinfo` (combined ball bundles) and `predictions-latest`; aggregates with `scripts/build_blog_data.R` into `blog/` (skips `{fmt}-teams`, `{fmt}-venues`, `player-values-v2` and `player-rating-top10-history` by default unless `WRITE_LEGACY_TEAM_VENUE=1`, `WRITE_LEGACY_PLAYER_VALUES_V2=1`, or `WRITE_LEGACY_TOP10_HISTORY=1` is set, so bouncer v3/v4 R2 exports are not clobbered); uploads every `blog/*.parquet` to the R2 bucket `inthegame-data` via `wrangler` (the script and workflow are the source of truth for the file set). `gh workflow run build-blog-data.yml --repo peteowen1/bouncerdata --ref dev`.

### Cricinfo asset cap

GitHub caps a release at 1000 assets, and per-match uploads (3 per match, never pruned) are what threaten it. `cricinfo-daily.yml` has an early "Check cricinfo release asset-count headroom" step that fails loudly once the release hits 950 assets (incident detail: `../docs/reviews/FABLE-REVIEW.md` H7).

- **Only the 18 combined bundle assets + `fixtures.parquet` are ever read remotely** (`bouncer::load_cricinfo_remote()`). Per-match assets exist solely so the next day's run can restore local "already scraped" state, so old per-match assets are safe to delete once their `match_id` is verified present in the matching bundle.
- **When the guard trips**, use the `consolidate-cricinfo-assets` skill: it dedupes old per-match assets against the bundles (dry-run, review, execute; never automated, never run by CI), with the `--min-age-hours` protection against racing a concurrent scrape.
- **Growth stopped 2026-11-05:** the scraper now counts a match in a combined balls bundle as already scraped (`_load_bundled_ball_ids` in `cricinfo_scraper.py`, on both the fixtures and the series path), and the upload step uploads bundles first and then skips per-match files whose match is in a bundle that uploaded cleanly (if any bundle fails, nothing is skipped). Before this, deleting per-match files made the series path re-scrape those matches. What still accumulates is `_match`/`_innings` files for matches with no ball-by-ball (bundles exclude those by design, `combine_cricinfo_parquets.py:197-202`). The consolidation script reports them as UNSAFE: they are the only copy of that metadata, so keep them.

## Secrets (GitHub Actions)

| Secret | Used by | Purpose |
|--------|---------|---------|
| `GITHUB_TOKEN` | All workflows | Release uploads (auto-provided) |
| `WORKFLOW_PAT` | cricsheet-daily, cricinfo-daily, build-blog-data | Cross-repo release uploads + repository_dispatch; build-blog-data uses it as `GH_TOKEN` to download releases |
| `CLOUDFLARE_R2_TOKEN` | build-blog-data | Cloudflare R2 API token |
| `CLOUDFLARE_ACCOUNT_ID` | build-blog-data | Cloudflare account ID |

Workflows install `peteowen1/bouncer@dev`.

## Troubleshooting

`gh run list --workflow=cricsheet-daily.yml --repo peteowen1/bouncerdata`; `gh run view <run_id> --log --repo peteowen1/bouncerdata`. The live 3-way ELO tables are `main.{gender}_{format}_3way_elo` (e.g. `mens_t20_3way_elo`); the unprefixed `{format}_3way_elo` names are legacy and unpopulated (bouncerverse#63), so do not read them.
