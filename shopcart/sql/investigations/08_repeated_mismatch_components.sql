-- Investigation 08: Inspect Repeated $0.75 Mismatches
-- Purpose: Compare individual financial components in affected records.

WITH checked_records AS (
    SELECT
        VendorID,
        payment_type,
        fare_amount,
        extra,
        mta_tax,
        tip_amount,
        tolls_amount,
        improvement_surcharge,
        congestion_surcharge,
        Airport_fee,
        cbd_congestion_fee,
        total_amount,

        ROUND(
            fare_amount
            + extra
            + mta_tax
            + tip_amount
            + tolls_amount
            + improvement_surcharge
            + congestion_surcharge
            + Airport_fee
            + cbd_congestion_fee,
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
    payment_type,
    fare_amount,
    extra,
    mta_tax,
    tip_amount,
    tolls_amount,
    improvement_surcharge,
    congestion_surcharge,
    Airport_fee,
    cbd_congestion_fee,
    total_amount,
    calculated_total,
    ROUND(total_amount - calculated_total, 2) AS difference

FROM checked_records
WHERE
    VendorID = 2
    AND ABS(
        (total_amount - calculated_total) - (-0.75)
    ) < 0.01
LIMIT 15;
