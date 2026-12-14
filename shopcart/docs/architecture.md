
# Data Architecture

## 1. Overview

This project uses the Medallion Architecture to organize data into three logical layers: Bronze, Silver, and Gold. A quality gate and a non-destructive Quarantine layer sit between Silver and Gold.

The pipeline uses DuckDB for SQL transformations and Parquet for data storage.

## 2. Bronze Layer

**Location:** `data/raw/`

Purpose:
- Store original source datasets.
- Preserve source data without modification.
- Allow transformations to be repeated.
- Maintain traceability to the original source.

Current datasets follow the pattern `yellow_tripdata_YYYY-MM.parquet`, for
example `yellow_tripdata_2025-01.parquet`. Files are downloaded from the NYC
TLC public endpoint by `scripts/ingest.py`.

No cleaning or deletion is performed in this layer.

## 3. Silver Layer

**Location:** `data/processed/`

Purpose:
- Enrich source records with data quality indicators.
- Identify missing and invalid values.
- Preserve records for investigation.
- Prepare data for downstream processing.

Current datasets follow the pattern `yellow_tripdata_YYYY-MM_quality.parquet`,
for example `yellow_tripdata_2025-01_quality.parquet`.

The transformation adds quality indicators, including:

- is_missing_passenger_count
- is_flex_fare
- is_unknown_payment
- is_negative_fare
- is_invalid_distance
- is_negative_total
- is_invalid_time
- is_negative_fare_nonnegative_total

Silver preserves the original source records and adds diagnostic columns.

## 4. Quality Gate and Quarantine

Before Gold is built, `scripts/quality_gate.py` measures the rate of four
critical defects in Silver: invalid timestamps, negative totals, invalid
distances and missing financial components. A run fails if any rate exceeds
its limit. Limits come from `config.quality_limits()` and can be overridden
with `SHOPCART_DQ_<CHECK_NAME>` environment variables. The provisional
reconciliation mismatch flag is reported but not gated, because a mismatch
does not prove the TLC source value is wrong.

**Quarantine location:** `data/quarantine/`

Records matching any of the following are isolated in
`yellow_tripdata_YYYY-MM_quarantine.parquet` with a `quarantine_reasons` list
and a `quarantine_category` (`critical` or `review`):

- invalid timestamp
- negative total amount
- missing financial component
- provisional reconciliation mismatch (`review` only)

Quarantine never deletes or edits a record; Silver remains the complete
preserved layer. Quarantine files are generated artifacts and are gitignored
because of their size.

## 5. Gold Layer

**Location:** `data/gold/`

Purpose:
- Create business-ready analytical datasets.
- Aggregate trips and financial metrics.
- Support reporting, dashboards, and analysis.

### Current models

**Daily Trip Summary**

File: `daily_trip_summary_YYYY-MM.parquet`, for example
`daily_trip_summary_2025-01.parquet`.

SQL: `sql/gold/01_daily_trip_summary.sql`

Grain: One row per pickup calendar date.

Metrics include:
- Total trips.
- Valid distance trips.
- Average trip distance.
- Valid fare trips.
- Average and total fare amounts.
- Total reported passenger charges.
- Average passenger count.
- Trips missing passenger counts.

The model retains all records with non-null pickup timestamps, including dates outside January 2025.

**Payment Type Summary**

File: `payment_type_summary_YYYY-MM.parquet`

SQL: `sql/gold/02_payment_type_summary.sql`

Grain: One row per TLC payment type. Metrics include trip volume, valid-fare
and negative-fare counts, average and total fares, reported charges, average
distance, Flex Fare trips and missing passenger counts.

**Hourly Trip Summary**

File: `hourly_trip_summary_YYYY-MM.parquet`

SQL: `sql/gold/03_hourly_trip_summary.sql`

Grain: One row per pickup hour (0-23). Metrics include trip volume, valid
distance and fare counts, average distance and fare, total fare, reported
charges and missing passenger counts.

All three models exclude null pickup timestamps and use the same
quality-aware metric definitions as the daily summary.

## 6. Current Data Flow

```text
NYC TLC Data Source
        |
        v  scripts/ingest.py (per month)
Bronze Layer
data/raw/yellow_tripdata_YYYY-MM.parquet
        |
        v  scripts/02_quality_check.sql (watermark-filtered slice)
        v  scripts/incremental.py (duplicate-safe merge)
Silver Layer
data/processed/yellow_tripdata_YYYY-MM_quality.parquet
        |
        +--> scripts/quality_gate.py ----> fail run if any limit is exceeded
        |
        v  scripts/03_quarantine.sql
Quarantine (generated, gitignored)
data/quarantine/yellow_tripdata_YYYY-MM_quarantine.parquet
        |
        v  sql/gold/01..03_*.sql
Gold Layer
data/gold/{daily_trip_summary,payment_type_summary,hourly_trip_summary}_YYYY-MM.parquet
        |
        v
Analytical Datasets
```

`run_pipeline.py --month YYYY-MM` resolves every path from `scripts/config.py`
and renders the `__RAW_PATH__`, `__SILVER_PATH__`, `__GOLD_PATH__` and
`__QUARANTINE_PATH__` placeholders in the SQL templates. All paths passed to
DuckDB are absolute, so the pipeline no longer depends on the current working
directory.

## 7. Incremental Loading and State

The first run for a month loads the full source. Later runs use a watermark
(the maximum Silver pickup timestamp) from the JSON state ledger at
`data/meta/pipeline_state.json` (gitignored). The effective filter is the
stored watermark minus `SHOPCART_LOOKBACK_DAYS` (default 7), so late-arriving
records are re-read.

The filtered slice is enriched into a temporary Parquet and merged into Silver.
The merge groups rows by a hash of all source columns and preserves duplicate
multiplicity: a source row already present is only added again when the slice
contains more occurrences than Silver already holds.

`--full-refresh` replays the whole source and replaces Silver;
`--backfill-from TIMESTAMP` replays from a chosen point and merges. Gold models
and Quarantine are small derived artifacts rebuilt from full Silver on every
run. The watermark advances only after Silver, the quality gate, Quarantine and
all Gold validations pass. Ingestion records the remote ETag, size, SHA-256 and
row count in the same ledger, so an unchanged source is skipped.

## 8. Reporting Layer

`scripts/build_report.py` reads the three Gold Parquet files and writes a
self-contained HTML dashboard and JSON summary to `reports/` (gitignored). It
uses DuckDB and the standard library only; charts are inline SVG, so the report
can be opened from disk or shipped as a CI artifact without a web server or
charting dependency. KPIs are derived from the Gold tables, preserving their
quality-aware metric definitions and caveats.

## 9. Anomaly Investigation

The previously open negative-amount and reconciliation findings are closed out
in `docs/data_quality_report.md`. `scripts/investigate_anomalies.py` regenerates
the evidence as Markdown and JSON under `reports/`. The conclusions preserve
all source records: negative totals are treated as adjustments, negative fares
with nonnegative totals as unresolved sign anomalies, reconciliation mismatch
as a diagnostic of inconsistent surcharge treatment, and the payment-type-0
NULLs as structural. No pipeline output overwrites TLC's `total_amount`.

## 10. Schema Contract

`scripts/schema_contract.py` defines the expected TLC source columns and types.
Missing or incompatible columns fail ingestion and the pipeline before any
output is written; safe numeric widenings are accepted, and new columns are
recorded as schema evolution rather than treated as errors. The built-in
contract can be overridden with a JSON file via `--contract` or
`SHOPCART_SCHEMA_CONTRACT`. Observed schemas are stored in the state ledger.

## 11. Observability

`scripts/catalog.py` records every pipeline invocation in a bounded run history
(last 50 entries) and generates a catalog describing each dataset's layer, row
count, columns, size and modification time. Alerts are derived from consecutive
failures and quality-gate failures and logged at the appropriate severity. All
metadata files live in `data/meta/` (gitignored) and can be relocated with
`SHOPCART_CATALOG_DIR`. Scheduled CI publishes them as artifacts.

## 12. Query Layer

`scripts/query.py` resolves dataset names from the catalog and registers them
as DuckDB views, including a `gold` schema, so consumers query named datasets
instead of file paths. Only read-only statements are accepted and output can be
a table, CSV or JSON. The daily summary can additionally be exported as
date-partitioned Parquet under `data/gold_partitioned/`, which is gitignored and
readable with a `read_parquet` glob.

## 13. Containerization

`Dockerfile` packages Python 3.12, DuckDB and pytest into a small image. Data,
state and reports are excluded and provided at runtime through named volumes in
`docker-compose.yml`, so the image stays small and reproducible. The default
command is the unattended `scripts.scheduled_run.py`; a `test` profile runs the
suite with repository data mounted read-only. CI builds the image on push and
pull requests.

## 14. Warehouse

`scripts/warehouse.py` loads the cataloged datasets into a Postgres warehouse.
DuckDB reads the Parquet sources and rows are copied with
`COPY ... FROM STDIN WITH (FORMAT CSV, NULL '')`; types are mapped
(INTEGER/BIGINT → BIGINT, DOUBLE → DOUBLE PRECISION, VARCHAR → TEXT,
TIMESTAMP → TIMESTAMP, BOOLEAN → BOOLEAN, anything else → TEXT). Bronze and
the Gold models load by default; Silver and Quarantine are opt-in via
`--include-silver` and `--include-quarantine`. Each dataset is truncated and
reloaded, so runs are idempotent. `--check` verifies that every table
exists, its columns match the source schema, and its row count matches the
source.

## 15. Design Decisions

1. Raw data is never overwritten.
2. Quality issues are flagged rather than automatically deleted.
3. Source and Silver record counts are compared.
4. SQL handles data transformation and aggregation.
5. Python handles orchestration and validation.
6. DuckDB processes Parquet datasets.
7. Gold models preserve explicit metric definitions and document their limitations.
8. Automated tests validate Silver quality rules and Gold aggregations.
9. Each monthly dataset produces its own Bronze, Silver and Gold artifacts.
10. SQL files are templates with path placeholders rendered by the pipeline.
11. Runs are observable through timestamped logs and unattended runs enter via
    `scheduled_run.py`, with transient download failures retried.
12. CI validates changes and the scheduler uploads Gold outputs as artifacts.
13. A quality gate fails the run on critical defect-rate regressions; the
    provisional reconciliation flag is reported but not gated.
14. Quarantine isolates records for investigation without deleting or editing
    them, preserving the Silver layer as the complete source of truth.
15. Gold models share quality-aware metric definitions and are validated for
    trip totals and key uniqueness on every run.
16. Incremental loads are duplicate-safe and preserve genuine duplicate
    multiplicity; the watermark advances only after all validations pass.
17. The state ledger is gitignored and can be relocated with environment
    variables for tests and CI.
18. Reporting is generated from Gold only, stays dependency-free, and is
    published as a CI artifact rather than committed.
19. The anomaly investigation is reproducible and diagnostic-only: source
    financial values are never modified based on a provisional mismatch.
20. Upstream schema drift is caught at ingestion and again before
    transformation, with additive evolution allowed and recorded.
21. Every run is recorded even on failure, so freshness, outcomes and alerts
    are observable without external infrastructure.
22. Consumers query cataloged dataset names rather than file paths, and the
    query layer rejects writes; partitioning is an optional export, not the
    default storage layout.
23. Containers carry code only: data, state and reports are mounted or
    ingested at runtime, keeping the image small and environment-agnostic.
24. The warehouse is an optional external target: DuckDB remains the default
    storage, and warehouse tests are skipped unless a DSN is configured.
