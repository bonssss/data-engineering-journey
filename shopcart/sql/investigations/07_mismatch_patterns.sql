-- Investigation 07: Group Negative Total Mismatches
-- Purpose: Find repeated difference patterns by vendor and payment type.

WITH checked_records AS (
    SELECT
        VendorID,
        payment_type,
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
),

mismatches AS (
    SELECT
        VendorID,
        payment_type,
        ROUND(total_amount - calculated_total, 2) AS difference
    FROM checked_records
    WHERE ABS(total_amount - calculated_total) > 0.01
)

SELECT
    VendorID,
    payment_type,
    difference,
    COUNT(*) AS records
FROM mismatches
GROUP BY
    VendorID,
    payment_type,
    difference
ORDER BY
    records DESC,
    VendorID,
    payment_type;
