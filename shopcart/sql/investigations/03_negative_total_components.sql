
-- Investigation 03: Negative Total Component Analysis
-- Dataset: NYC Yellow Taxi, January 2025
-- Purpose: Identify which financial components contribute
-- to negative total amounts.

-- Compare average financial components by payment type.

SELECT
    "payment_type",
    COUNT(*) AS records,
    ROUND(AVG(fare_amount), 2) AS avg_fare,
    ROUND(AVG(extra), 2) AS avg_extra,
    ROUND(AVG(mta_tax), 2) AS avg_mta_tax,
    ROUND(AVG(tip_amount), 2) AS avg_tip,
    ROUND(AVG(tolls_amount), 2) AS avg_tolls,
    ROUND(AVG(improvement_surcharge), 2) AS avg_improvement,
    ROUND(AVG(congestion_surcharge), 2) AS avg_congestion,
    ROUND(AVG(total_amount), 2) AS avg_total
FROM read_parquet(
    'data/processed/yellow_tripdata_2025-01_quality.parquet'
)
WHERE
    is_negative_fare = false
    AND is_negative_total = true
GROUP BY "payment_type"
ORDER BY records DESC;


-- Inspect individual financial components.

SELECT
    fare_amount,
    extra,
    mta_tax,
    tip_amount,
    tolls_amount,
    improvement_surcharge,
    congestion_surcharge,
    Airport_fee,
    cbd_congestion_fee,
    total_amount
FROM read_parquet(
    'data/processed/yellow_tripdata_2025-01_quality.parquet'
)
WHERE
    is_negative_fare = false
    AND is_negative_total = true
LIMIT 10;
