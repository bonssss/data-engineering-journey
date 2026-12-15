# ShopCart — Portfolio Summary

A complete medallion-style NYC TLC trip data pipeline, built with Python,
DuckDB and Docker, with an optional Postgres warehouse target.

## What it does

Ingests a monthly Yellow Taxi dataset, enforces a schema contract, builds
Bronze → Silver → Quarantine → Gold layers, applies a quality gate,
loads incrementally with watermarks, produces three Gold models
(daily, payment-type, hourly summaries), serves queries through a
catalog-driven read-only SQL interface, exports a date-partitioned
daily summary, records run history and alerts, and can load everything
into an external Postgres warehouse.

## Stack

- Python 3.12, DuckDB (Parquet in / Parquet out), pytest
- psycopg (Postgres warehouse loader, optional)
- Docker / docker-compose (pipeline, test, warehouse services)
- GitHub Actions (test, Docker build, scheduled pipeline)

## Pipeline stages

1. Ingestion: download with retries, ETag change detection, schema contract
   with additive evolution (extra columns recorded, not fatal).
2. Bronze → Silver → Quarantine, with flag-based DQ indicators and a
   four-ratio quality gate; quarantined rows are preserved for
   investigation.
3. Incremental loading: watermark ledger, lookback window, duplicate-safe
   merge, backfill and full-refresh modes.
4. Gold models: daily, payment-type and hourly summaries with totals and
   key-uniqueness validation.
5. Serving: HTML dashboard + JSON summary, catalog-driven SQL views
   (read-only enforcement, table/csv/json output), partitioned export of
   the daily summary.
6. Observability: run history (last 50 runs), dataset catalog, alerts for
   consecutive failures and quality-gate failures.
7. External warehouse: DuckDB reads the Parquet sources and rows are
   copied into Postgres via `COPY ... FROM STDIN WITH (FORMAT CSV, NULL '')`,
   with DuckDB→Postgres type mapping; idempotent reloads; `--check`
   verifies tables, columns and row counts.

## Commands

```bash
python -m scripts.run_pipeline                 # full/incremental pipeline run
python -m scripts.query --month 2025-01 --list
python -m scripts.query --month 2025-01 --sql "SELECT SUM(total_trips) FROM gold.daily_trip_summary" --format json
python -m scripts.catalog --month 2025-01 --history
python -m scripts.warehouse --month 2025-01   # needs SHOPCART_WAREHOUSE_DSN
python -m pytest -q
```

Docker:

```bash
docker build -t shopcart .
docker compose up pipeline
docker compose --profile test run --rm test
```

## Test results

- 110 tests total: 108 pass unconditionally; the 2 warehouse
  integration tests require `SHOPCART_WAREHOUSE_DSN` and are skipped
  otherwise.

## Verification performed

- Full suite passes locally; image builds and all tests pass inside the
  Docker container.
- Warehouse loader verified against a real Postgres 16 instance: bronze
  (3,475,226 rows), daily (33), payment_type (6), hourly (24) loaded with
  matching row counts and column types; source and warehouse sample rows
  matched.
