-- Gold Model 2: Payment Type Summary
-- NYC Yellow Taxi, monthly dataset
-- Aggregates Silver records by TLC payment type.
-- Path tokens are rendered by run_pipeline.py for the requested month.

COPY (
    SELECT
        "payment_type" AS payment_type,
        COUNT(*) AS total_trips,

        -- Fare metrics exclude negative fares.
        COUNT(*) FILTER (
            WHERE NOT is_negative_fare
        ) AS valid_fare_trips,
        ROUND(
            AVG(fare_amount) FILTER (
                WHERE NOT is_negative_fare
            ),
            2
        ) AS avg_fare_amount,
        ROUND(
            SUM(fare_amount) FILTER (
                WHERE NOT is_negative_fare
            ),
            2
        ) AS total_fare_amount,

        -- Reported charges retain the original TLC total_amount.
        ROUND(SUM(total_amount), 2) AS total_reported_charges,

        ROUND(
            AVG(trip_distance) FILTER (
                WHERE NOT is_invalid_distance
            ),
            2
        ) AS avg_trip_distance,

        COUNT(*) FILTER (WHERE is_flex_fare) AS flex_fare_trips,
        COUNT(*) FILTER (WHERE is_negative_fare) AS negative_fare_trips,
        COUNT(*) FILTER (
            WHERE is_missing_passenger_count
        ) AS trips_missing_passenger_count

    FROM read_parquet('__SILVER_PATH__')
    WHERE tpep_pickup_datetime IS NOT NULL
    GROUP BY "payment_type"
    ORDER BY payment_type
)
TO '__GOLD_PATH__'
(FORMAT PARQUET);
