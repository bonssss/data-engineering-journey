
-- Bronze to Silver Transformation
-- NYC Yellow Taxi, monthly dataset
-- Preserve all source records and add data quality indicators.
-- Path tokens are rendered by run_pipeline.py for the requested month;
-- they remain valid string literals when the file is read standalone.
-- __WATERMARK__ limits the slice to new (or late-arriving) pickup times.

COPY (
    WITH source_data AS (
        SELECT
            *,

            -- Missing passenger information
            passenger_count IS NULL
                AS is_missing_passenger_count,

            -- Legacy flag retained for backward compatibility.
            -- payment_type = 0 means Flex Fare, not Unknown.
            "payment_type" = 0
                AS is_unknown_payment,

            -- Correct Flex Fare indicator
            "payment_type" = 0
                AS is_flex_fare,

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
                AS is_negative_fare_nonnegative_total,

            -- Missing financial components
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
            '__RAW_PATH__'
        )
        WHERE
            tpep_pickup_datetime IS NULL
            OR tpep_pickup_datetime > TIMESTAMP '__WATERMARK__'
    ),

    calculated AS (
        SELECT
            *,

            -- Provisional financial reconciliation calculation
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

            -- Difference between source total and calculated total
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

        -- Flag provisional reconciliation mismatches
        CASE
            WHEN total_reconciliation_difference IS NULL THEN NULL
            ELSE ABS(total_reconciliation_difference) > 0.01
        END AS has_total_reconciliation_mismatch

    FROM reconciled
)
TO '__SILVER_PATH__'
(FORMAT PARQUET);
