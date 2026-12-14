
-- Gold Model 1: Daily Trip Summary
-- NYC Yellow Taxi January 2025
-- Aggregate Silver records into daily analytics.

COPY (
    SELECT
        CAST(tpep_pickup_datetime AS DATE) AS pickup_date,

        -- Trip volume
        COUNT(*) AS total_trips,

        -- Distance metrics
        COUNT(*) FILTER (
            WHERE NOT is_invalid_distance
        ) AS valid_distance_trips,

        ROUND(
            AVG(trip_distance) FILTER (
                WHERE NOT is_invalid_distance
            ),
            2
        ) AS avg_trip_distance,

        -- Fare metrics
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

        -- Reported passenger charges
        ROUND(
            SUM(total_amount),
            2
        ) AS total_reported_charges,

        -- Passenger metrics
        ROUND(
            AVG(passenger_count),
            2
        ) AS avg_passenger_count,

        COUNT(*) FILTER (
            WHERE is_missing_passenger_count
        ) AS trips_missing_passenger_count

    FROM read_parquet(
        'data/processed/yellow_tripdata_2025-01_quality.parquet'
    )

    WHERE tpep_pickup_datetime IS NOT NULL

    GROUP BY
        CAST(tpep_pickup_datetime AS DATE)

    ORDER BY
        pickup_date
)
TO 'data/gold/daily_trip_summary.parquet'
(FORMAT PARQUET);
