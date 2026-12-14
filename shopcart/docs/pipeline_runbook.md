
# Pipeline Runbook

## 1. Purpose

This document explains how to execute and validate the ShopCart data pipeline.

## 2. Prerequisites

- Python
- DuckDB
- Python virtual environment
- A monthly raw Parquet dataset (or network access for `scripts/ingest.py`)

## 3. Install Dependencies

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## 4. Ingest a Monthly Dataset

From the project root, check the source URL and size without downloading:

```bash
python -m scripts.ingest --month 2025-02 --dry-run
```

Download into `data/raw/`:

```bash
python -m scripts.ingest --month 2025-02
```

The download is validated with DuckDB before a `.part` file is promoted to the
final Bronze filename. An existing file is skipped unless `--force` is passed.

## 5. Run Pipeline

From the project root:

```bash
python scripts/run_pipeline.py --month 2025-02
```

Add `--ingest` to download the raw file first if it is missing:

```bash
python scripts/run_pipeline.py --month 2025-02 --ingest
```

Omitting `--month` defaults to `2025-01`.

## 6. Expected Output

The pipeline should report:

- Source and Silver record counts and file size
- One PASS/FAIL line per data quality check
- Quarantine record count
- Row and trip counts for each of the three Gold models

The report also includes the month, all input/output filenames, and Gold
summary days. Record counts differ by month; for the default `2025-01` dataset
the expected source and Silver count is 3,475,226.

## 7. Manual Validation

Open DuckDB:

```bash
duckdb
```

Run:

```sql
SELECT COUNT(*)
FROM read_parquet(
    'data/processed/yellow_tripdata_2025-01_quality.parquet'
);
```

Expected result:

3,475,226

## 8. Troubleshooting

### Raw file not found

Check:

```bash
ls -lh data/raw/
```

### Pipeline execution fails

Check:
- Virtual environment activation.
- Python dependencies.
- SQL file path.
- Raw dataset location.
- Output directory permissions.

### Record count mismatch

Do not ignore the error.

Investigate the SQL transformation and source dataset before proceeding.

## 9. Unattended Runs and CI

Run the scheduled entrypoint locally:

```bash
SHOPCART_SCHEDULED_MONTH=2025-02 python -m scripts.scheduled_run
python -m scripts.scheduled_run --month 2025-03 --log-level DEBUG
```

Environment variables:

| Variable | Purpose | Default |
|---|---|---|
| `SHOPCART_SCHEDULED_MONTH` | Month processed by `scheduled_run.py` | `2025-01` |
| `SHOPCART_DATA_DIR` | Override the `data/` root | `<project>/data` |
| `SHOPCART_DQ_INVALID_TIME` | Max invalid timestamp rate | `0.0001` |
| `SHOPCART_DQ_NEGATIVE_TOTAL` | Max negative total rate | `0.05` |
| `SHOPCART_DQ_INVALID_DISTANCE` | Max invalid distance rate | `0.05` |
| `SHOPCART_DQ_MISSING_FINANCIAL_COMPONENT` | Max missing-component rate | `0.25` |

If a rate exceeds its limit the pipeline exits with status 1 and writes no new
Gold outputs. The provisional reconciliation mismatch flag is reported in
Quarantine but is not gated.

Every entrypoint supports `--log-level`. `scripts/ingest.py` also supports
`--retries` for transient download failures and logs each retry.

`.github/workflows/shopcart.yml` runs `pytest` on pushes and pull requests that
touch `shopcart/`. On a weekly schedule (or manual `workflow_dispatch`) it runs
`scheduled_run.py`, validates the outputs and uploads the Gold Parquet files as
an artifact. Set the repository variable `SHOPCART_SCHEDULED_MONTH` to change
the scheduled dataset; a `workflow_dispatch` month input takes precedence.

## 10. Incremental Runs and State

The first run for a month is an initial load. Subsequent runs are incremental:
they replay records with a pickup time after the stored watermark, minus a
lookback window for late arrivals. New rows are merged into Silver with
duplicate multiplicity preserved.

```bash
python scripts/run_pipeline.py --month 2025-01
python scripts/run_pipeline.py --month 2025-01 --full-refresh
python scripts/run_pipeline.py --month 2025-01 --backfill-from 2025-01-01T00:00:00
```

| Variable | Purpose | Default |
|---|---|---|
| `SHOPCART_LOOKBACK_DAYS` | Days replayed before the watermark | `7` |
| `SHOPCART_STATE_FILE` | Override the state ledger path | `<data>/meta/pipeline_state.json` |

State records the watermark, Silver row count, inserted rows, last run mode and
Gold row counts per month. The watermark advances only after all validations
pass. Ingestion stores the remote ETag and size; an unchanged source is skipped.
Quarantine and Gold are rebuilt from the full Silver dataset each run.

## 11. Reporting

Build the dashboard and machine-readable summary from the Gold tables:

```bash
python -m scripts.build_report --month 2025-01
python -m scripts.build_report --month 2025-01 --output-dir /path/to/output
```

Outputs (gitignored):

- `reports/shopcart_YYYY-MM.html` — KPI cards, tables and inline SVG charts.
- `reports/shopcart_YYYY-MM.json` — KPIs plus all Gold rows for downstream use.

No web server or extra Python packages are required. Scheduled CI runs generate
the report for the resolved month and upload both files as an artifact.

## 12. Anomaly Investigation

Regenerate the closed-out diagnostic on any monthly Silver dataset:

```bash
python -m scripts.investigate_anomalies --month 2025-01
```

Outputs (gitignored): `reports/anomalies_YYYY-MM.md` and `.json`. Scheduled CI
publishes them alongside the dashboard. The report quantifies negative fares,
negated components in negative totals, reconciliation deltas and the structural
NULL cohort. Conclusions and engineering decisions are in
`docs/data_quality_report.md`; the flag stays diagnostic and TLC's
`total_amount` is never modified.

## 13. Schema Contract

Validate a raw monthly dataset without running the pipeline:

```bash
python -m scripts.schema_contract --month 2025-01
python -m scripts.schema_contract --month 2025-01 --contract my_contract.json
```

The contract is a column-name-to-DuckDB-type mapping. Required columns must be
present with compatible types; safe widenings (INTEGER to BIGINT or DOUBLE,
BIGINT to DOUBLE) are accepted. Extra columns are reported as schema evolution
and recorded in the state ledger, but do not fail the run. `--contract` or
`SHOPCART_SCHEMA_CONTRACT` overrides the built-in contract.

`scripts/ingest.py` validates downloaded and existing files; `run_pipeline.py`
validates the raw file before any transformation. A hard violation fails the
run and leaves outputs untouched.

## 14. Catalog, Run History and Alerts

Every pipeline run records its outcome and regenerates the dataset catalog:

```bash
python -m scripts.catalog --month 2025-01 --history
```

Files in `data/meta/` (gitignored): `run_history.json` (last 50 runs),
`catalog.json` (dataset layers, rows, columns, sizes, freshness) and
`pipeline_state.json` (watermarks and ingestion metadata). Alerts are logged for
consecutive failures and quality-gate failures. `SHOPCART_CATALOG_DIR` relocates
the files. Scheduled CI publishes them as a metadata artifact.

## 15. Query Layer

List datasets and run read-only SQL by dataset name:

```bash
python -m scripts.query --month 2025-01 --list
python -m scripts.query --month 2025-01 \
  --sql "SELECT SUM(total_trips) FROM gold.daily_trip_summary" --format json
```

Views are created for `bronze`, `silver`, `quarantine`, the three Gold models
(and `gold.<model>`), plus aliases `daily`, `payment_type` and `hourly`.
Formats: `table` (default), `csv`, `json`. Write statements and multiple
statements are rejected.

Export the daily summary as date-partitioned Parquet:

```bash
python -m scripts.query --month 2025-01 --export-partitioned
```

Files are written to `data/gold_partitioned/daily_trip_summary_YYYY-MM/` and are
gitignored. Scheduled CI runs a query smoke test.

## 16. Docker

Build and run the image from the `shopcart/` directory:

```bash
docker build -t shopcart .
docker compose up pipeline
docker compose --profile test run --rm test
```

The image excludes all Parquet data, state and reports. The `pipeline` service
uses named volumes and runs `scheduled_run.py`; set `SHOPCART_SCHEDULED_MONTH`
to choose the month, and the first run ingests the raw file. The `test` service
mounts repository data read-only and runs the suite. CI builds the image on
push and pull requests.

## 17. External Warehouse

Load the cataloged datasets into a Postgres warehouse:

```bash
export SHOPCART_WAREHOUSE_DSN='postgresql://shopcart:shopcart@localhost:55432/shopcart'
python -m scripts.warehouse --month 2025-01
python -m scripts.warehouse --month 2025-01 --include-silver --include-quarantine
python -m scripts.warehouse --month 2025-01 --check
```

Bronze and the Gold models load by default; Silver and Quarantine are opt-in.
DuckDB reads the Parquet sources, rows are copied with
`COPY ... FROM STDIN WITH (FORMAT CSV, NULL '')`, and types are mapped
(INTEGER/BIGINT → BIGINT, DOUBLE → DOUBLE PRECISION, VARCHAR → TEXT,
TIMESTAMP → TIMESTAMP, BOOLEAN → BOOLEAN, else TEXT). Each dataset is
truncated and reloaded, so runs are idempotent. `--check` verifies that
every table exists, its columns match the source schema and its row count
matches the source. Configuration comes from `SHOPCART_WAREHOUSE_DSN` and
`SHOPCART_WAREHOUSE_SCHEMA` (default `shopcart`). `docker-compose.yml`
starts a `postgres:16-alpine` service named `warehouse`. Integration tests
skip unless `SHOPCART_WAREHOUSE_DSN` is set.


## Automated Silver Data Quality Tests

The Silver layer is validated using `pytest` and DuckDB.

### Run the tests

Activate the project virtual environment:

```bash
source .venv/bin/activate
```

Execute:

```bash
python -m pytest -q
```

### Test coverage

The automated test suite validates:

1. Source and Silver record counts match.
2. All original source records are preserved, including duplicate multiplicity.
3. Quality indicators match their source-column conditions.
4. Records with missing financial components are not reconciled.
5. Financial reconciliation differences are calculated correctly.
6. Negative fare and nonnegative total flags are correct.
7. Reconciliation mismatch flags respect the configured $0.01 tolerance.
8. Flex Fare indicators correctly identify payment type 0.
9. Gold daily totals match Silver and each pickup date appears once.
10. Gold distance, fare, passenger and charge metrics match Silver.
11. Month parsing, month-specific filenames and SQL placeholder rendering.
12. Ingestion uses a HEAD request with an explicit timeout, retries transient
    failures and skips existing files.
13. Log levels, environment overrides and scheduled-run month resolution.
14. Quality gate rates and failure behavior.
15. Quarantine rules and both additional Gold models.
16. State ledger round trips, watermark modes and duplicate-safe incremental merge.
17. Report generation, KPI calculation, label mapping and HTML escaping.
18. Anomaly investigation outputs, counts and CLI behavior.
19. Schema contract validation, safe widenings, custom contracts and evolution.
20. Catalog contents, run-history retention, alerts and recorded run outcomes.
21. Catalog-driven SQL views, read-only enforcement, output formats and
    partitioned Gold export.
22. Warehouse type mapping, CSV COPY loading, idempotent reloads and
    check-mode verification.

### Latest test result

- Tests collected: 110
- Passed: 108
- Skipped: 2
- Failed: 0

### Silver data preservation

The transformation preserves all original source columns and records. Quality indicators and reconciliation fields are added without deleting or modifying source records.

### Reconciliation limitations

The financial reconciliation formula is a provisional diagnostic calculation. A mismatch does not independently establish that a TLC source record is incorrect. Records with missing financial components are excluded from reconciliation and marked unchecked.

The original TLC `total_amount` is retained unchanged.
