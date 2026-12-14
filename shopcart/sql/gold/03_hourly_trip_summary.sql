-- Gold Model 3: Hourly Trip Summary
-- NYC Yellow Taxi, monthly dataset
-- Aggregates Silver records by pickup hour (0-23).
-- Path tokens are rendered by run_pipeline.py for the requested month.

COPY (
    SELECT
        CAST(strftime(tpep_pickup_datetime, '%H') AS INTEGER) AS pickup_hour,
        COUNT(*) AS total_trips,

        COUNT(*) FILTER (
            WHERE NOT is_invalid_distance
        ) AS valid_distance_trips,
        ROUND(
            AVG(trip_distance) FILTER (
                WHERE NOT is_invalid_distance
            ),
            2
        ) AS avg_trip_distance,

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

        ROUND(SUM(total_amount), 2) AS total_reported_charges,
        COUNT(*) FILTER (
            WHERE is_missing_passenger_count
        ) AS trips_missing_passenger_count

    FROM read_parquet('__SILVER_PATH__')
    WHERE tpep_pickup_datetime IS NOT NULL
    GROUP BY CAST(strftime(tpep_pickup_datetime, '%H') AS INTEGER)
    ORDER BY pickup_hour
)
TO '__GOLD_PATH__'
(FORMAT PARQUET);
