-- Investigation 05: Negative Total Arithmetic Reconciliation
-- Purpose: Compare total_amount with the sum of its financial components.
-- Scope: Nonnegative fare_amount and negative total_amount.
-- Note: This is a provisional arithmetic check, not yet an
-- authoritative interpretation of TLC accounting rules.

WITH checked_records AS (
    SELECT
        total_amount,

        fare_amount IS NULL
        OR extra IS NULL
        OR mta_tax IS NULL
        OR tip_amount IS NULL
        OR tolls_amount IS NULL
        OR improvement_surcharge IS NULL
        OR congestion_surcharge IS NULL
        OR Airport_fee IS NULL
        OR cbd_congestion_fee IS NULL
            AS has_null_component,

        ROUND(
            COALESCE(fare_amount, 0)
            + COALESCE(extra, 0)
            + COALESCE(mta_tax, 0)
            + COALESCE(tip_amount, 0)
            + COALESCE(tolls_amount, 0)
            + COALESCE(improvement_surcharge, 0)
            + COALESCE(congestion_surcharge, 0)
            + COALESCE(Airport_fee, 0)
            + COALESCE(cbd_congestion_fee, 0),
            2
        ) AS calculated_total

    FROM read_parquet(
        'data/processed/yellow_tripdata_2025-01_quality.parquet'
    )
    WHERE
        is_negative_fare = false
        AND is_negative_total = true
)

SELECT
    COUNT(*) AS total_records,

    COUNT(*) FILTER (
        WHERE has_null_component
    ) AS records_with_null_components,

    COUNT(*) FILTER (
        WHERE ABS(total_amount - calculated_total) > 0.01
    ) AS mismatched_records,

    ROUND(
        MAX(ABS(total_amount - calculated_total)),
        2
    ) AS maximum_difference

FROM checked_records;
