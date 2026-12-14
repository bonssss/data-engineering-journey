
# Data Directory

This directory stores datasets used by the ShopCart Data Engineering project.

## raw/

Contains original datasets downloaded from external sources.

Rules:
- Do not modify original files.
- Do not overwrite source data with transformed data.
- Keep source filenames descriptive.

Current files follow `yellow_tripdata_YYYY-MM.parquet`, for example
`yellow_tripdata_2025-01.parquet`. Each month is downloaded by
`scripts/ingest.py`.

## processed/

Contains transformed datasets.

Current files follow `yellow_tripdata_YYYY-MM_quality.parquet`, for example
`yellow_tripdata_2025-01_quality.parquet`.

The Silver dataset contains all source records with additional data quality flags.

## gold/

Contains business-ready analytical datasets, one per month:
`daily_trip_summary_YYYY-MM.parquet`, for example
`daily_trip_summary_2025-01.parquet`.

```text
data/
├── raw/
├── processed/
└── gold/
```
