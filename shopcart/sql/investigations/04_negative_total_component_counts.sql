
-- Investigation 04: Count Negative Financial Components
-- Purpose: Identify which components are negative across
-- all 321 records with negative totals and nonnegative fares.

SELECT
    COUNT(*) AS total_records,

    COUNT(*) FILTER (
        WHERE mta_tax < 0
    ) AS negative_mta_tax,

    COUNT(*) FILTER (
        WHERE improvement_surcharge < 0
    ) AS negative_improvement_surcharge,

    COUNT(*) FILTER (
        WHERE congestion_surcharge < 0
    ) AS negative_congestion_surcharge,

    COUNT(*) FILTER (
        WHERE extra < 0
    ) AS negative_extra,

    COUNT(*) FILTER (
        WHERE tolls_amount < 0
    ) AS negative_tolls,

    COUNT(*) FILTER (
        WHERE tip_amount < 0
    ) AS negative_tip,

    COUNT(*) FILTER (
        WHERE Airport_fee < 0
    ) AS negative_airport_fee,

    COUNT(*) FILTER (
        WHERE cbd_congestion_fee < 0
    ) AS negative_cbd_fee

FROM read_parquet(
    'data/processed/yellow_tripdata_2025-01_quality.parquet'
)
WHERE
    is_negative_fare = false
    AND is_negative_total = true;
