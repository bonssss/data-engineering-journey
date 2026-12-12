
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

Bronze -> Silver

Gold will be implemented in a later stage.

## 5. Current Dataset

Source: NYC Taxi and Limousine Commission (TLC)

Dataset: Yellow Taxi Trip Records

Current file: January 2025

Format: Parquet

Raw records: 3,475,226

## 6. Current Pipeline

The Python pipeline:

1. Checks whether the raw dataset exists.
2. Executes the SQL transformation.
3. Generates a Silver Parquet dataset.
4. Validates the source and output record counts.
5. Reports data quality metrics.
6. Confirms successful pipeline execution.

## 7. Project Structure

```text
shopcart/
├── data/
│   ├── raw/
│   └── processed/
├── docs/
├── scripts/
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

```bash
python scripts/run_pipeline.py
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
- [ ] Support multiple monthly datasets
- [ ] Implement incremental ingestion
- [ ] Build Gold analytical tables
- [ ] Add automated tests
- [ ] Add pipeline scheduling
