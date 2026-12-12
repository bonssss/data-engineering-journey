
# Data Architecture

## 1. Overview

This project uses the Medallion Architecture to organize data into three logical layers.

## 2. Bronze Layer

**Location:** `data/raw/`

Purpose:
- Store original source datasets.
- Preserve source data.
- Allow transformations to be repeated.
- Maintain traceability to the original source.

Current dataset:

`yellow_tripdata_2025-01.parquet`

No cleaning or deletion is performed in this layer.

## 3. Silver Layer

**Location:** `data/processed/`

Purpose:
- Enrich source records with data quality indicators.
- Identify missing and invalid values.
- Preserve records for investigation.
- Prepare data for downstream processing.

Current dataset:

`yellow_tripdata_2025-01_quality.parquet`

The transformation adds these columns:

- is_missing_passenger_count
- is_unknown_payment
- is_negative_fare
- is_invalid_distance
- is_negative_total
- is_invalid_time
- is_negative_fare_nonnegative_total

## 4. Gold Layer

**Planned location:** `data/gold/`

Purpose:
- Create business-ready datasets.
- Support reporting and analytics.
- Aggregate trips and revenue.
- Prepare datasets for dashboards.

This layer has not yet been implemented.

## 5. Current Data Flow

```text
NYC TLC Data Source
        |
        v
Bronze Layer
data/raw/
        |
        v
SQL Transformation
02_quality_check.sql
        |
        v
Silver Layer
data/processed/
        |
        v
Python Validation
run_pipeline.py
        |
        v
Pipeline Report
```

## 6. Design Decisions

1. Raw data is never overwritten.
2. Quality issues are flagged rather than automatically deleted.
3. Source and Silver record counts are compared.
4. SQL handles data transformation.
5. Python handles orchestration and validation.
6. DuckDB processes Parquet datasets.
