-- Investigation 06: Inspect Negative Total Reconciliation Mismatches
-- Purpose: Identify patterns in the 90 records that do not reconcile.

WITH checked_records AS (
    SELECT
        VendorID,
        payment_type,
        tpep_pickup_datetime,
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
    VendorID,
    payment_type,
    tpep_pickup_datetime,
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
WHERE ABS(total_amount - calculated_total) > 0.01
ORDER BY ABS(total_amount - calculated_total) DESC
LIMIT 30;
