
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


## Automated Silver Data Quality Tests

The Silver layer is validated using `pytest` and DuckDB.

### Run the tests

Activate the project virtual environment:

```bash
source .venv/bin/activate
```

Execute:

```bash
pytest -v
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

### Latest test result

- Tests collected: 8
- Passed: 8
- Failed: 0
- Execution time: 4.80 seconds

### Silver data preservation

The transformation preserves all original source columns and records. Quality indicators and reconciliation fields are added without deleting or modifying source records.

### Reconciliation limitations

The financial reconciliation formula is a provisional diagnostic calculation. A mismatch does not independently establish that a TLC source record is incorrect. Records with missing financial components are excluded from reconciliation and marked unchecked.

The original TLC `total_amount` is retained unchanged.
