
# Pipeline Runbook

## 1. Purpose

This document explains how to execute and validate the ShopCart data pipeline.

## 2. Prerequisites

- Python
- DuckDB
- Python virtual environment
- January 2025 raw Parquet dataset

## 3. Install Dependencies

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## 4. Run Pipeline

From the project root:

```bash
python scripts/run_pipeline.py
```

## 5. Expected Output

The pipeline should report:

- Source record count
- Silver record count
- Missing passenger count
- Negative fare count
- Invalid distance count
- Invalid timestamp count
- Silver file size

Expected source and Silver counts:

3,475,226

## 6. Manual Validation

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

## 7. Troubleshooting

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
