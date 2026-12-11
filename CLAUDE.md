# home-data-platform: instructions for Claude

Daniel's home data platform. **Public repo, private data**: code lives here; every byte of
household data lives in the private `sqltechhead/home-data-platform-data` repo, written by
the `Daily ingest` workflow.

## Hard rules
- Never commit data (Parquet, DuckDB files, CSV exports, sample API responses with real values) to this repo.
- Never log or print secrets, meter numbers, request URLs or the location. Logs are public. Log counts and dates only.
- Every personal value is an Actions **secret**, never a plain variable (variables show up in public logs).
- No `pull_request_target` triggers; fork PRs must never see secrets.

## Conventions
- Python 3.12, `requests`, `duckdb`; tests with `pytest` + `responses` (no real network calls in tests).
- Bronze layout: `bronze/<source>/YYYY-MM.parquet`, written via `ingest/store.upsert` so loads are idempotent.
- Incremental loads start from the high watermark minus an overlap; upsert handles the re-read.
- Timestamps stored as naive UTC.
- SQL: put the smaller table first in joins.
- British English in docs and messages.
- Every change: run `python -m pytest -q`, open a PR, never push straight to `master` once it has a first commit.
