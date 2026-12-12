
-- Investigation 02: Negative Fare and Total Analysis
-- Dataset: NYC Yellow Taxi, January 2025
-- Purpose: Understand the relationship between negative fares
-- and negative total amounts.

SELECT
    is_negative_fare,
    is_negative_total,
    COUNT(*) AS records
FROM read_parquet(
    'data/processed/yellow_tripdata_2025-01_quality.parquet'
)
GROUP BY
    is_negative_fare,
    is_negative_total
ORDER BY
    is_negative_fare,
    is_negative_total;


-- Investigate records with negative totals but nonnegative fares.

SELECT
    VendorID,
    tpep_pickup_datetime,
    tpep_dropoff_datetime,
    "payment_type",
    fare_amount,
    extra,
    mta_tax,
    tip_amount,
    tolls_amount,
    total_amount
FROM read_parquet(
    'data/processed/yellow_tripdata_2025-01_quality.parquet'
)
WHERE
    is_negative_fare = false
    AND is_negative_total = true
LIMIT 20;


-- Compare negative-total records by payment type.

SELECT
    "payment_type",
    COUNT(*) AS records,
    ROUND(AVG(fare_amount), 2) AS avg_fare,
    ROUND(AVG(total_amount), 2) AS avg_total
FROM read_parquet(
    'data/processed/yellow_tripdata_2025-01_quality.parquet'
)
WHERE
    is_negative_fare = false
    AND is_negative_total = true
GROUP BY "payment_type"
ORDER BY records DESC;
