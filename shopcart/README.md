
# ShopCart Data Engineering Project

## 1. Overview

ShopCart is a hands-on Data Engineering project built to develop practical skills in data ingestion, transformation, data quality, orchestration, and analytics.

The project currently uses the NYC Yellow Taxi Trip Records dataset to demonstrate a Bronze-Silver-Gold data architecture.

## 2. Project Objectives

- Ingest raw data from external sources.
- Store raw datasets without modifying them.
- Transform data using SQL and DuckDB.
- Identify and document data quality issues.
- Orchestrate data processing using Python.
- Validate pipeline output.
- Build reliable and repeatable ETL workflows.
- Prepare analytical datasets for reporting.

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Python | Pipeline orchestration |
| SQL | Data transformation |
| DuckDB | Analytical database engine |
| Parquet | Columnar data storage |
| Git | Version control |

## 4. Architecture

The project follows a Medallion Architecture:

- Bronze: Original raw data.
- Silver: Cleaned and quality-enriched data.
- Gold: Business-ready analytical datasets.

Current implementation:

Bronze -> Silver -> quality gate -> Quarantine -> Gold

Each month is processed independently:

```text
yellow_tripdata_YYYY-MM.parquet
  -> yellow_tripdata_YYYY-MM_quality.parquet
  -> yellow_tripdata_YYYY-MM_quarantine.parquet  (generated, gitignored)
  -> daily_trip_summary_YYYY-MM.parquet
  -> payment_type_summary_YYYY-MM.parquet
  -> hourly_trip_summary_YYYY-MM.parquet
```

## 5. Current Dataset

Source: NYC Taxi and Limousine Commission (TLC)

Dataset: Yellow Taxi Trip Records

Current file: January 2025

Format: Parquet

Raw records: 3,475,226

## 6. Current Pipeline

The Python pipeline:

1. Checks whether the raw dataset exists (or downloads it with `--ingest`).
2. Executes the Bronze -> Silver SQL transformation for the current slice.
3. Merges the slice into Silver without duplicating existing records.
4. Validates source and Silver record counts.
5. Evaluates the data quality gate and fails the run on regressions.
6. Builds a Quarantine dataset for records needing investigation.
7. Builds and validates three Gold models (daily, payment type, hourly).
8. Advances the watermark in the state ledger only after all checks pass.

## 7. Project Structure

```text
shopcart/
├── data/
│   ├── raw/          # Bronze: one Parquet per month
│   ├── processed/    # Silver: quality-enriched Parquet per month
│   ├── quarantine/   # generated investigation artifacts (gitignored)
│   ├── meta/         # generated state ledger (gitignored)
│   └── gold/         # Gold: three analytical models per month
├── docs/
├── scripts/
│   ├── config.py           # month, path and DQ limit configuration
│   ├── ingest.py           # Bronze download with retries and change detection
│   ├── state.py            # JSON watermark and ingestion ledger
│   ├── incremental.py      # watermark filtering and duplicate-safe merge
│   ├── schema_contract.py  # source schema validation and evolution
│   ├── quality_gate.py     # critical defect-rate checks
│   ├── logging_config.py
│   ├── scheduled_run.py
│   ├── build_report.py       # HTML dashboard + JSON summary
│   ├── catalog.py            # metadata catalog, run history, alerts
│   ├── query.py              # SQL views, query CLI, partitioned export
│   ├── warehouse.py         # load cataloged datasets into Postgres
│   ├── 02_quality_check.sql
│   ├── 03_quarantine.sql
│   └── run_pipeline.py
├── tests/
├── README.md
├── requirements.txt
└── .gitignore
```

## 8. Setup

Clone the repository, create a virtual environment, and install dependencies.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## 9. Run the Pipeline

Download a monthly dataset into the Bronze layer (check the URL and size first
with `--dry-run`):

```bash
python -m scripts.ingest --month 2025-02 --dry-run
python -m scripts.ingest --month 2025-02
```

Run the full Bronze -> Silver -> Gold pipeline for any month. `--ingest`
downloads the raw file first if it is missing:

```bash
python scripts/run_pipeline.py --month 2025-02 --ingest
```

Omitting `--month` defaults to `2025-01`. The SQL templates contain
`__RAW_PATH__`, `__SILVER_PATH__`, `__QUARANTINE_PATH__` and `__GOLD_PATH__`
placeholders that the pipeline renders with absolute, month-specific paths.

Validate the outputs:

```bash
python -m pytest -q
```

## 10. Project Status

- [x] Download January 2025 dataset
- [x] Inspect source schema
- [x] Perform initial data profiling
- [x] Identify data quality issues
- [x] Create Silver transformation
- [x] Add quality flags
- [x] Build Python pipeline orchestration
- [x] Validate source and Silver record counts
- [x] Support multiple monthly datasets
- [x] Implement incremental ingestion
- [x] Build Gold analytical tables
- [x] Add automated tests
- [x] Add pipeline scheduling
- [x] Add a data quality gate and quarantine layer
- [x] Expand Gold models beyond the daily summary
- [x] Add a reporting/BI layer
- [x] Close out the negative-amount and reconciliation investigations
- [x] Add data contracts and schema evolution checks
- [x] Add metadata catalog, run history and alerting
- [x] Add a query interface and partitioned Gold export
- [x] Add Docker and Compose deployment
- [x] Add external warehouse loader (Postgres)

## 11. Scheduling, Logging and CI

All entrypoints accept `--log-level` (`DEBUG`, `INFO`, `WARNING`, `ERROR`) and
emit timestamped structured logs through `scripts/logging_config.py`.

`scripts/scheduled_run.py` is the unattended entrypoint. It downloads the raw
file if needed and runs the full pipeline for the month configured in the
`SHOPCART_SCHEDULED_MONTH` environment variable (default `2025-01`). Use
`--month` for a one-off backfill:

```bash
SHOPCART_SCHEDULED_MONTH=2025-02 python -m scripts.scheduled_run
python -m scripts.scheduled_run --month 2025-03
```

`SHOPCART_DATA_DIR` overrides the project data directory, which is useful when
running the pipeline against scratch storage. Downloads retry transient
failures with exponential backoff (`--retries` on `scripts/ingest.py`).

`.github/workflows/shopcart.yml` provides:

- CI tests on pushes and pull requests touching `shopcart/`.
- A weekly scheduled run (`SHOPCART_SCHEDULED_MONTH` repository variable).
- A manual `workflow_dispatch` run with an optional `month` input.
- Gold Parquet files uploaded as build artifacts.

## 12. Quality Gate and Quarantine

The Silver layer is never filtered in place. Before Gold is built, the pipeline
fails if the rate of invalid timestamps, negative totals, invalid distances or
missing financial components exceeds its limit. Each limit can be overridden:

```bash
SHOPCART_DQ_INVALID_TIME=0.00001 python scripts/run_pipeline.py
```

Records needing investigation are isolated in
`data/quarantine/yellow_tripdata_YYYY-MM_quarantine.parquet` with
`quarantine_reasons` and `quarantine_category` columns. These files are gitignored
because of their size and are regenerated by the pipeline. See
`docs/quarantine_data_dictionary.md`.

## 13. Incremental Ingestion and State

The first run for a month loads the full source. Later runs replay records with
a pickup time after the stored watermark, minus a lookback window that catches
late arrivals (default 7 days). New enriched rows are merged into Silver with
duplicate multiplicity preserved, so a rerun never double-counts:

```bash
python scripts/run_pipeline.py --month 2025-01           # incremental by default
python scripts/run_pipeline.py --month 2025-01 --full-refresh
python scripts/run_pipeline.py --month 2025-01 --backfill-from 2025-01-01T00:00:00
SHOPCART_LOOKBACK_DAYS=3 python scripts/run_pipeline.py
```

State is kept in `data/meta/pipeline_state.json` (gitignored) and records the
watermark, row counts and last run mode per month. `scripts/ingest.py` also
records the source ETag, size, SHA-256 and row count; an unchanged remote file
is skipped on later runs. The watermark advances only after every validation
has passed. `SHOPCART_STATE_FILE` can relocate the ledger for tests or CI.

Gold models and Quarantine are small derived artifacts and are rebuilt from the
full Silver dataset on every run.

## 14. Reporting

`scripts/build_report.py` turns the three Gold tables into a self-contained HTML
dashboard and a JSON summary. It uses only DuckDB and the standard library;
charts are inline SVG and need no CDN or web server.

```bash
python -m scripts.build_report --month 2025-01
```

Outputs are written to `reports/shopcart_YYYY-MM.html` and
`reports/shopcart_YYYY-MM.json` (gitignored). The dashboard shows KPI cards,
daily/payment-type/hourly tables with charts, and the metric caveats. The JSON
summary carries the same KPIs and rows for downstream consumers. Scheduled CI
runs build the report and upload it as an artifact.

## 15. Anomaly Investigation

`scripts/investigate_anomalies.py` regenerates the closed-out diagnostic for a
monthly Silver dataset:

```bash
python -m scripts.investigate_anomalies --month 2025-01
```

It writes `reports/anomalies_YYYY-MM.md` and `.json` (gitignored) and is also
published by scheduled CI. The conclusions are documented in
`docs/data_quality_report.md`:

- Negative totals are reversals/adjustments (multiple components negated
  together, dominated by Dispute, Cash and No-charge).
- Negative fares with nonnegative totals are sign anomalies concentrated in
  payment type 0; the business cause remains unresolved.
- Reconciliation mismatches track inconsistent surcharge treatment in the
  source, so the flag stays diagnostic-only and source `total_amount` is never
  overwritten.
- NULL congestion and Airport fees for payment type 0 are structural, not
  per-row data loss.

## 16. Schema Contract

`scripts/schema_contract.py` checks the raw TLC Parquet before it reaches
Silver. Required columns and types are defined in `EXPECTED_COLUMNS`; safe
numeric widenings (for example INTEGER to BIGINT) are allowed. New columns are
recorded as schema evolution and do not break the run, while missing or
retyped columns fail it before any output is written.

```bash
python -m scripts.schema_contract --month 2025-01
python -m scripts.schema_contract --month 2025-01 --contract my_contract.json
```

Both `ingest.py` and `run_pipeline.py` enforce the contract automatically.
A JSON override can be supplied with `--contract` or the
`SHOPCART_SCHEMA_CONTRACT` environment variable; the file is a plain mapping of
column name to DuckDB type (or `{"columns": {...}}`). Observed schemas and any
new columns are stored in the state ledger.

## 17. Catalog, Run History and Alerts

Every pipeline invocation (including scheduled runs) records an outcome and
regenerates a dataset catalog before logging alerts:

```bash
python -m scripts.catalog --month 2025-01 --history
```

Generated files (gitignored) in `data/meta/`:

- `run_history.json` — last 50 runs with status, duration, mode, row counts,
  DQ failures and error messages.
- `catalog.json` — every dataset for a month with layer, path, row count,
  columns, bytes and modification time.
- `pipeline_state.json` — the watermark and ingestion metadata described
  earlier.

Alerts fire on consecutive failures and on quality-gate failures. Set
`SHOPCART_CATALOG_DIR` to relocate these files for tests or CI. Scheduled CI
uploads them as a metadata artifact.

## 18. Query Layer

`scripts/query.py` registers every cataloged dataset as a DuckDB view, including
a `gold` schema, so consumers can query by name instead of file path. Only
read-only statements are accepted.

```bash
python -m scripts.query --month 2025-01 --list
python -m scripts.query --month 2025-01 \
  --sql "SELECT payment_type, SUM(total_trips) FROM gold.payment_type_summary GROUP BY 1" \
  --format table
python -m scripts.query --month 2025-01 --sql "SELECT * FROM daily LIMIT 5" --format json
```

Available names: `bronze`, `silver`, `quarantine`, `daily_trip_summary`,
`payment_type_summary`, `hourly_trip_summary`, plus short aliases `daily`,
`payment_type` and `hourly`. Output formats are `table`, `csv` and `json`.

The daily summary can also be exported as date-partitioned Parquet:

```bash
python -m scripts.query --month 2025-01 --export-partitioned
```

Output goes to `data/gold_partitioned/daily_trip_summary_YYYY-MM/` with one
`pickup_date=...` directory per day (gitignored).

## 19. Docker

`Dockerfile` builds a small Python 3.12 image with DuckDB and pytest. Data and
reports are excluded from the image and supplied at runtime.

```bash
docker build -t shopcart .
docker compose up pipeline          # scheduled run; SHOPCART_SCHEDULED_MONTH selects the month
docker compose --profile test run --rm test
```

The `pipeline` service uses named volumes for `data/` and `reports/`, so the
first run downloads the raw dataset with `--ingest`. The `test` service mounts
the repository data read-only and runs `pytest`. CI also builds the image on
push and pull requests.

## 20. External Warehouse

`scripts/warehouse.py` loads the cataloged datasets into a Postgres warehouse.
DuckDB reads the Parquet sources and rows are copied with
`COPY ... FROM STDIN WITH (FORMAT CSV, NULL '')`; types are mapped
(INTEGER/BIGINT → BIGINT, DOUBLE → DOUBLE PRECISION, VARCHAR → TEXT,
TIMESTAMP → TIMESTAMP, BOOLEAN → BOOLEAN, anything else → TEXT).

```bash
export SHOPCART_WAREHOUSE_DSN='postgresql://shopcart:shopcart@localhost:55432/shopcart'
python -m scripts.warehouse --month 2025-01
python -m scripts.warehouse --month 2025-01 --include-silver --include-quarantine
python -m scripts.warehouse --month 2025-01 --check
```

Configuration comes from `SHOPCART_WAREHOUSE_DSN` (required) and
`SHOPCART_WAREHOUSE_SCHEMA` (default `shopcart`). Bronze and the Gold models
load by default; Silver and Quarantine are opt-in via `--include-silver` and
`--include-quarantine`. Each dataset is truncated and reloaded, so runs are
idempotent; after loading, `--check` verifies that every table exists, its
columns match the source schema, and its row count matches the source.

`docker-compose.yml` starts a `postgres:16-alpine` service named
`warehouse` and wires the pipeline service DSN to it. Integration tests that
need a live warehouse are skipped unless `SHOPCART_WAREHOUSE_DSN` is set.
