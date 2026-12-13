
-- COPY (
--     SELECT
--         *,

--         -- Missing passenger information
--         passenger_count IS NULL
--             AS is_missing_passenger_count,

--         -- Unknown payment method
--         "payment_type" = 0
--             AS is_unknown_payment,

--         -- Negative fare
--         fare_amount < 0
--             AS is_negative_fare,

--         -- Invalid or zero distance
--         trip_distance <= 0
--             AS is_invalid_distance,

--         -- Negative total amount
--         total_amount < 0
--             AS is_negative_total,

--         -- Drop-off before pickup
--         tpep_dropoff_datetime < tpep_pickup_datetime
--             AS is_invalid_time,

--         -- Negative fare but nonnegative total
--         fare_amount < 0 AND total_amount >= 0
--             AS is_negative_fare_nonnegative_total

--     FROM read_parquet(
--         'data/raw/yellow_tripdata_2025-01.parquet'
--     )
-- )
-- TO 'data/processed/yellow_tripdata_2025-01_quality.parquet'
-- (FORMAT PARQUET);



-- Bronze to Silver Transformation
-- NYC Yellow Taxi January 2025
-- Preserve source records and add quality indicators.

COPY (
    WITH source_data AS (
        SELECT
            *,

            passenger_count IS NULL
                AS is_missing_passenger_count,

            -- Unknown payment method
            "payment_type" = 0
                AS is_unknown_payment,

            fare_amount < 0
                AS is_negative_fare,

            trip_distance <= 0
                AS is_invalid_distance,

            total_amount < 0
                AS is_negative_total,

            tpep_dropoff_datetime < tpep_pickup_datetime
                AS is_invalid_time,

            fare_amount < 0 AND total_amount >= 0
                AS is_negative_fare_nonnegative_total,

            (
                fare_amount IS NULL
                OR extra IS NULL
                OR mta_tax IS NULL
                OR tip_amount IS NULL
                OR tolls_amount IS NULL
                OR improvement_surcharge IS NULL
                OR congestion_surcharge IS NULL
                OR Airport_fee IS NULL
                OR cbd_congestion_fee IS NULL
            ) AS has_missing_financial_component

        FROM read_parquet(
            'data/raw/yellow_tripdata_2025-01.parquet'
        )
    ),

    calculated AS (
        SELECT
            *,

            CASE
                WHEN has_missing_financial_component THEN NULL
                ELSE ROUND(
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
                )
            END AS calculated_total

        FROM source_data
    ),

    reconciled AS (
        SELECT
            *,

            CASE
                WHEN calculated_total IS NULL THEN NULL
                ELSE ROUND(
                    total_amount - calculated_total,
                    2
                )
            END AS total_reconciliation_difference

        FROM calculated
    )

    SELECT
        *,

        CASE
            WHEN total_reconciliation_difference IS NULL THEN NULL
            ELSE ABS(total_reconciliation_difference) > 0.01
        END AS has_total_reconciliation_mismatch

    FROM reconciled
)
TO 'data/processed/yellow_tripdata_2025-01_quality.parquet'
(FORMAT PARQUET);