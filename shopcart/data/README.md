
# Data Directory

This directory stores datasets used by the ShopCart Data Engineering project.

## raw/

Contains original datasets downloaded from external sources.

Rules:
- Do not modify original files.
- Do not overwrite source data with transformed data.
- Keep source filenames descriptive.

Current file:

`yellow_tripdata_2025-01.parquet`

## processed/

Contains transformed datasets.

Current file:

`yellow_tripdata_2025-01_quality.parquet`

The Silver dataset contains all source records with additional data quality flags.

## Future Structure

```text
data/
├── raw/
├── processed/
└── gold/
```

The Gold directory will contain analytical datasets.
