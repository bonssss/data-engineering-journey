
COPY (
    SELECT
        *,

        -- Missing passenger information
        passenger_count IS NULL
            AS is_missing_passenger_count,

        -- Unknown payment method
        "payment_type" = 0
            AS is_unknown_payment,

        -- Negative fare
        fare_amount < 0
            AS is_negative_fare,

        -- Invalid or zero distance
        trip_distance <= 0
            AS is_invalid_distance,

        -- Negative total amount
        total_amount < 0
            AS is_negative_total,

        -- Drop-off before pickup
        tpep_dropoff_datetime < tpep_pickup_datetime
            AS is_invalid_time,

        -- Negative fare but nonnegative total
        fare_amount < 0 AND total_amount >= 0
            AS is_negative_fare_nonnegative_total

    FROM read_parquet(
        'data/raw/yellow_tripdata_2025-01.parquet'
    )
)
TO 'data/processed/yellow_tripdata_2025-01_quality.parquet'
(FORMAT PARQUET);
