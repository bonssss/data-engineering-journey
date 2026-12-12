
-- Investigation 01: Payment Type Analysis
-- Dataset: NYC Yellow Taxi, January 2025
-- Purpose: Understand payment type distribution.

SELECT
    "payment_type",
    COUNT(*) AS records,
    ROUND(AVG(total_amount), 2) AS avg_total,
    ROUND(AVG(tip_amount), 2) AS avg_tip
FROM read_parquet(
    'data/processed/yellow_tripdata_2025-01_quality.parquet'
)
GROUP BY "payment_type"
ORDER BY records DESC;

