# home-data-platform

A small, free home data platform: household data pulled in daily, stored as Parquet, queried with DuckDB. Built in public as part of the **AI at home** and **Home Data Platform** series on [sqlTechHead](https://sqltechhead.github.io).

**This repo is code only.** All data (energy readings, weather for my location) is written by GitHub Actions to a separate **private** repo, so nothing personal is ever committed here or printed in the public Actions logs.

```mermaid
flowchart LR
    A[Octopus Energy API<br/>half-hourly kWh] --> I
    B[Open-Meteo<br/>hourly weather] --> I
    I[ingest/ (Python)<br/>GitHub Actions, daily] -->|Parquet, one file per month| D[(private repo<br/>home-data-platform-data)]
    D --> Q[DuckDB<br/>queries, dbt models next]
```

## How it works

| Piece | What it does |
|---|---|
| `ingest/octopus.py` | Half-hourly electricity consumption. Incremental: starts from the latest stored reading minus a 48-hour overlap (smart meter data can arrive late). |
| `ingest/weather.py` | Hourly temperature, rain, wind and cloud from Open-Meteo (no key needed). Keeps observed hours, drops the forecast. |
| `ingest/store.py` | Bronze layer: `bronze/<source>/YYYY-MM.parquet`. Upserts on a key, so re-running a load never creates duplicates. Monthly files keep the daily git diff small. |
| `ingest/run.py` | Runs every source; one failing source doesn't stop the others. Logs counts only, never URLs, keys or meter numbers. |
| `.github/workflows/ingest.yml` | Daily at 06:23 UTC (or on demand): checks out the private data repo, ingests, commits the new Parquet. |
| `.github/workflows/ci.yml` | Runs the tests on every PR. |

## Setup

All values are **Actions secrets** (repo → Settings → Secrets and variables → Actions → *New repository secret*). Secrets are masked in logs, which matters because Actions logs are public on a public repo.

| Secret | Where to get it |
|---|---|
| `DATA_REPO_TOKEN` | A fine-grained personal access token: GitHub → Settings → Developer settings → Fine-grained tokens. Repository access: **only `home-data-platform-data`**. Permissions: **Contents: Read and write**. |
| `OCTOPUS_API_KEY` | Octopus account → Personal details → API access |
| `OCTOPUS_MPAN` | Same page: your electricity meter point number |
| `OCTOPUS_SERIAL` | Same page: your electricity meter serial number |
| `WEATHER_LATITUDE` / `WEATHER_LONGITUDE` | Your location, e.g. from a map (2 decimal places is plenty) |

Any source whose secrets are missing is skipped with a warning, so you can add them one at a time. Run it from **Actions → Daily ingest → Run workflow** (set `backfill_days` up to 90 for the first run).

## Running locally

```bash
python -m venv .venv && . .venv/bin/activate
pip install -e '.[dev]'
python -m pytest -q
# with your own values exported in the shell (never commit them):
python -m ingest.run --data-dir data --backfill-days 30
duckdb -c "SELECT date_trunc('day', interval_start) AS day, round(sum(consumption_kwh), 2) AS kwh FROM 'data/bronze/electricity/*.parquet' GROUP BY 1 ORDER BY 1"
```

## Roadmap

1. ✅ Weather + Octopus ingestion, daily, incremental
2. dbt-duckdb: silver and gold models, tests for freshness, uniqueness and nulls
3. Dashboard published from aggregated data only
4. Tides and bin days; data quality alerts
