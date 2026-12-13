-- Investigation 13: Exceptional Record Component Breakdown
-- Purpose: Display every financial component without truncated columns.

WITH exceptional_record AS (
    SELECT *
    FROM read_parquet(
        'data/processed/yellow_tripdata_2025-01_quality.parquet'
    )
    WHERE
        is_negative_fare = false
        AND is_negative_total = true
        AND VendorID = 2
        AND payment_type = 2
        AND RatecodeID = 99
        AND total_amount = -7.75
)

SELECT 'fare_amount' AS component, fare_amount AS value
FROM exceptional_record

UNION ALL
SELECT 'extra', extra FROM exceptional_record

UNION ALL
SELECT 'mta_tax', mta_tax FROM exceptional_record

UNION ALL
SELECT 'tip_amount', tip_amount FROM exceptional_record

UNION ALL
SELECT 'tolls_amount', tolls_amount FROM exceptional_record

UNION ALL
SELECT 'improvement_surcharge', improvement_surcharge FROM exceptional_record

UNION ALL
SELECT 'congestion_surcharge', congestion_surcharge FROM exceptional_record

UNION ALL
SELECT 'Airport_fee', Airport_fee FROM exceptional_record

UNION ALL
SELECT 'cbd_congestion_fee', cbd_congestion_fee FROM exceptional_record

UNION ALL
SELECT 'total_amount', total_amount FROM exceptional_record;
