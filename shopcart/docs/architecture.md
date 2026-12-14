
# Data Architecture

## 1. Overview

This project uses the Medallion Architecture to organize data into three logical layers: Bronze, Silver, and Gold.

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

## 4. Gold Layer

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

## 5. Current Data Flow

```text
NYC TLC Data Source
        |
        v  scripts/ingest.py (per month)
Bronze Layer
data/raw/yellow_tripdata_YYYY-MM.parquet
        |
        v  scripts/02_quality_check.sql
Silver Layer
data/processed/yellow_tripdata_YYYY-MM_quality.parquet
        |
        v  sql/gold/01_daily_trip_summary.sql
Gold Layer
data/gold/daily_trip_summary_YYYY-MM.parquet
        |
        v
Analytical Datasets
```

`run_pipeline.py --month YYYY-MM` resolves every path from `scripts/config.py`
and renders the `__RAW_PATH__`, `__SILVER_PATH__` and `__GOLD_PATH__`
placeholders in the SQL templates. All paths passed to DuckDB are absolute, so
the pipeline no longer depends on the current working directory.

## 6. Design Decisions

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
