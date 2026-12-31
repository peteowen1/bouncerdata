# bouncerdata

Open ball-by-ball cricket datasets (**Parquet**) and daily automated data pipelines powering the **[bouncer](https://github.com/peteowen1/bouncer)** R package and **[inthegame.blog/cricket](https://inthegame.blog/cricket/)**.

- **Browse live player ratings, stats, predictions & simulator:** **[inthegame.blog/cricket](https://inthegame.blog/cricket/)**
- **Download Parquet datasets directly:** **[GitHub Releases](https://github.com/peteowen1/bouncerdata/releases)**
- **R package & models:** **[peteowen1/bouncer](https://github.com/peteowen1/bouncer)**

---

## Quick Start: Query Open Cricket Data (No Scraping or API Key)

Every dataset is published as a public Parquet file readable directly over HTTPS in Python, DuckDB, or R.

### Python (DuckDB)

```python
import duckdb

# 1. Query BOUNCER v3 player ratings (T20, ODI, Test — Men's & Women's)
ratings = duckdb.sql("""
    SELECT rank_bat, player, country,
           ROUND(bat_rating, 2) AS bat_rating,
           ROUND(bouncer_rating, 2) AS bouncer_rating,
           matches
    FROM read_parquet('https://data.inthegame.blog/cricket/player-ratings-v3.parquet')
    WHERE bucket = 't20-male' AND NOT provisional AND rank_bat IS NOT NULL
    ORDER BY rank_bat
    LIMIT 10
""").df()

# 2. Query ESPNcricinfo ball-by-ball archive (1999–present, 37k+ matches, 18.4M deliveries)
espn_test = duckdb.sql("""
    SELECT *
    FROM read_parquet('https://github.com/peteowen1/bouncerdata/releases/download/espn-playbyplay/espn_balls_test_male.parquet')
    LIMIT 1000
""").df()

# 3. Query Cricsheet ball-by-ball parquets (23.5k+ matches, 11.9M deliveries)
t20_balls = duckdb.sql("""
    SELECT *
    FROM read_parquet('https://github.com/peteowen1/bouncerdata/releases/download/cricsheet/deliveries_T20_male.parquet')
    LIMIT 1000
""").df()
```

### R (`bouncer` Package)

```r
# remotes::install_github("peteowen1/bouncer")
library(bouncer)

# Zero-setup remote loading from GitHub Releases
get_remote_tables()
matches <- load_matches(match_type = "T20", gender = "male", source = "remote")
balls   <- load_deliveries(match_type = "T20", gender = "male", source = "remote")
players <- load_players(source = "remote")

# Or build a full local DuckDB database from Cricsheet
install_all_bouncer_data()
```

---

## Available Datasets

### GitHub Releases ([`peteowen1/bouncerdata/releases`](https://github.com/peteowen1/bouncerdata/releases))

| Release Tag | Coverage | Key Assets | Updated |
|-------------|----------|------------|---------|
| **[`espn-playbyplay`](https://github.com/peteowen1/bouncerdata/releases/tag/espn-playbyplay)** | **37,100+ matches · 18.4M deliveries** (1999–present) | `espn_balls_{test,odi,t20i,t20_club,fc,od_club}_{male,female}.parquet`, `espn_matches.parquet`, `espn_players.parquet`, `espn_squads.parquet`, `fielding-ratings.parquet`, `hawkeye-skill.parquet` | Daily (automated) |
| **[`cricsheet`](https://github.com/peteowen1/bouncerdata/releases/tag/cricsheet)** | **23,500+ matches · 11.9M deliveries** ([Cricsheet](https://cricsheet.org)) | `deliveries_{T20,ODI,Test,IT20,ODM,MDM}_{male,female}.parquet`, `matches.parquet`, `players.parquet`, `match_innings.parquet`, `innings_powerplays.parquet` | Automated |
| **[`cricinfo`](https://github.com/peteowen1/bouncerdata/releases/tag/cricinfo)** | Hawkeye tracking bundles | Per-format Hawkeye pitch/wagon/shot-control parquets | Daily (automated) |
| **[`foxsports`](https://github.com/peteowen1/bouncerdata/releases/tag/foxsports)** | Australian domestic | BBL / WBBL / Sheffield Shield ball-by-ball parquets | Daily (automated) |
| **[`predictions-latest`](https://github.com/peteowen1/bouncerdata/releases/tag/predictions-latest)** | Upcoming fixtures | `predictions.parquet` / `.csv`, `t20_props_predictions.parquet` / `.csv` | Daily (automated) |
| **[`player-rating-v2`](https://github.com/peteowen1/bouncerdata/releases/tag/player-rating-v2)** | Historical ratings | `player_rating_v2.parquet`, `player_value_v2.parquet`, `player_rating_history.parquet` | Pipeline release |
| **[`causal-ball-onnx-v1`](https://github.com/peteowen1/bouncerdata/releases/tag/causal-ball-onnx-v1)** | Ball outcome ONNX | `bouncer_causal_ball_v1.onnx` + metadata | Model release |

### Pre-Computed Analytics Parquets (`data.inthegame.blog/cricket/`)

The live web app at **[inthegame.blog/cricket](https://inthegame.blog/cricket/)** reads directly from public Cloudflare R2 Parquet files, which you can also query with DuckDB, Polars, Pandas, or Arrow:

- [`player-ratings-v3.parquet`](https://data.inthegame.blog/cricket/player-ratings-v3.parquet) — BOUNCER v3 opponent- & competition-adjusted ratings across 6 pools (Men's & Women's T20, ODI, Test)
- [`impact-ratings.parquet`](https://data.inthegame.blog/cricket/impact-ratings.parquet) — Causal ball-level RAA/WAA & phase splits
- [`fielding-ratings.parquet`](https://data.inthegame.blog/cricket/fielding-ratings.parquet) — `xCatch` catching & ground-fielding runs saved (1999–present)
- [`hawkeye-skill.parquet`](https://data.inthegame.blog/cricket/hawkeye-skill.parquet) — Dual-track Hawkeye *Stuff+* (`Location+`, `Beat+`, `Control+`, `Shot-Making+`)
- [`t20-teams.parquet`](https://data.inthegame.blog/cricket/t20-teams.parquet), [`odi-teams.parquet`](https://data.inthegame.blog/cricket/odi-teams.parquet), [`test-teams.parquet`](https://data.inthegame.blog/cricket/test-teams.parquet) — Team BOUNCER ratings & components
- [`t20-venues.parquet`](https://data.inthegame.blog/cricket/t20-venues.parquet), [`odi-venues.parquet`](https://data.inthegame.blog/cricket/odi-venues.parquet), [`test-venues.parquet`](https://data.inthegame.blog/cricket/test-venues.parquet) — Venue scoring indices
- [`predictions.parquet`](https://data.inthegame.blog/cricket/predictions.parquet), [`t20_props_predictions.parquet`](https://data.inthegame.blog/cricket/t20_props_predictions.parquet) — Daily match & T20 player prop forecasts

---

## Automated Pipelines

GitHub Actions workflows keep the datasets fresh automatically:

| Workflow | Purpose |
|----------|---------|
| `espn-daily.yml` | Daily ESPNcricinfo ball-by-ball sync, plus weekly `xCatch` fielding & Hawkeye *Stuff+* refreshes |
| `cricinfo-daily.yml` | Daily Hawkeye ball-by-ball scraping |
| `foxsports-daily.yml` | Daily Fox Sports Australian domestic scraping |
| `build-blog-data.yml` | Aggregates ratings, stats, and predictions and syncs public Parquets to Cloudflare R2 |

## Data Sources

- **ESPNcricinfo** play-by-ball archives (1999–present) & Hawkeye tracking
- **[Cricsheet](https://cricsheet.org)** — Open cricket data under ODC-BY license
- **Fox Sports** — Australian domestic competitions

## Related

- **[inthegame.blog/cricket](https://inthegame.blog/cricket/)** — Live player ratings, impact ratings, match predictions & simulator
- **[peteowen1/bouncer](https://github.com/peteowen1/bouncer)** — Cricket analytics R package
- **[Package Documentation](https://peteowen1.github.io/bouncer/)** — Function reference & vignettes
