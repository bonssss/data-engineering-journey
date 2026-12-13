-- Investigation 11: Trip Characteristics of the 89 Mismatches

WITH checked_records AS (
    SELECT
        VendorID,
        payment_type,
        RatecodeID,
        store_and_fwd_flag,
        PULocationID,
        DOLocationID,
        trip_distance,
        fare_amount,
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
    payment_type,
    RatecodeID,
    store_and_fwd_flag,
    COUNT(*) AS records,
    COUNT(DISTINCT PULocationID) AS pickup_zones,
    COUNT(DISTINCT DOLocationID) AS dropoff_zones,
    ROUND(AVG(trip_distance), 2) AS avg_distance,
    ROUND(AVG(total_amount), 2) AS avg_total

FROM checked_records
WHERE ABS((total_amount - calculated_total) - (-0.75)) < 0.01
GROUP BY
    payment_type,
    RatecodeID,
    store_and_fwd_flag
ORDER BY records DESC;
