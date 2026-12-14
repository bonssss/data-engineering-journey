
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
2. Executes the Bronze -> Silver SQL transformation.
3. Validates source and Silver record counts.
4. Evaluates the data quality gate and fails the run on regressions.
5. Builds a Quarantine dataset for records needing investigation.
6. Builds and validates three Gold models (daily, payment type, hourly).
7. Reports data quality metrics and confirms successful execution.

## 7. Project Structure

```text
shopcart/
├── data/
│   ├── raw/          # Bronze: one Parquet per month
│   ├── processed/    # Silver: quality-enriched Parquet per month
│   ├── quarantine/   # generated investigation artifacts (gitignored)
│   └── gold/         # Gold: three analytical models per month
├── docs/
├── scripts/
│   ├── config.py           # month, path and DQ limit configuration
│   ├── ingest.py           # Bronze download with retries
│   ├── quality_gate.py     # critical defect-rate checks
│   ├── logging_config.py
│   ├── scheduled_run.py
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
- [ ] Implement incremental ingestion
- [x] Build Gold analytical tables
- [x] Add automated tests
- [x] Add pipeline scheduling
- [x] Add a data quality gate and quarantine layer
- [x] Expand Gold models beyond the daily summary
- [ ] Add a reporting/BI layer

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
