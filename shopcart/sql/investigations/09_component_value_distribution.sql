-- Investigation 09: Financial Component Value Distribution
-- Scope: The 89 records with a -0.75 reconciliation difference.

WITH checked_records AS (
    SELECT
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
        AND VendorID = 2
),

affected AS (
    SELECT *
    FROM checked_records
    WHERE ABS((total_amount - calculated_total) - (-0.75)) < 0.01
),

component_values AS (
    SELECT 'mta_tax' AS component, mta_tax AS value FROM affected
    UNION ALL
    SELECT 'tip_amount', tip_amount FROM affected
    UNION ALL
    SELECT 'tolls_amount', tolls_amount FROM affected
    UNION ALL
    SELECT 'improvement_surcharge', improvement_surcharge FROM affected
    UNION ALL
    SELECT 'congestion_surcharge', congestion_surcharge FROM affected
    UNION ALL
    SELECT 'Airport_fee', Airport_fee FROM affected
    UNION ALL
    SELECT 'cbd_congestion_fee', cbd_congestion_fee FROM affected
)

SELECT
    component,
    value,
    COUNT(*) AS records
FROM component_values
GROUP BY component, value
ORDER BY component, records DESC;
