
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

## quarantine/

Generated investigation artifacts named
`yellow_tripdata_YYYY-MM_quarantine.parquet`. They are gitignored because of
their size and are recreated by the pipeline. Records are isolated here, never
deleted from Silver. See `docs/quarantine_data_dictionary.md`.

## meta/

Generated state ledger `pipeline_state.json` with per-month watermarks and
ingestion metadata. It is gitignored; see `scripts/state.py`.

## gold/

Contains business-ready analytical datasets, one per month:

- `daily_trip_summary_YYYY-MM.parquet`
- `payment_type_summary_YYYY-MM.parquet`
- `hourly_trip_summary_YYYY-MM.parquet`

```text
data/
├── raw/
├── processed/
├── quarantine/   # generated, gitignored
├── meta/         # generated state ledger, gitignored
└── gold/
```
