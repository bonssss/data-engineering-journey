-- Investigation 10: Extra Component Distribution
-- Scope: The 89 records with a -0.75 reconciliation difference.

WITH checked_records AS (
    SELECT
        extra,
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
        AND VendorID = 2
)

SELECT
    extra,
    COUNT(*) AS records,
    ROUND(AVG(total_amount), 2) AS avg_total,
    ROUND(AVG(calculated_total), 2) AS avg_calculated_total,
    ROUND(AVG(total_amount - calculated_total), 2) AS avg_difference
FROM checked_records
WHERE ABS((total_amount - calculated_total) - (-0.75)) < 0.01
GROUP BY extra
ORDER BY records DESC;
