-- Investigation 15: Full Bronze vs Silver Comparison
-- Purpose: Verify that the transformation did not modify source columns.
-- EXCEPT ALL also checks duplicate row counts.

WITH raw_data AS (
    SELECT
        VendorID,
        tpep_pickup_datetime,
        tpep_dropoff_datetime,
        passenger_count,
        trip_distance,
        RatecodeID,
        store_and_fwd_flag,
        PULocationID,
        DOLocationID,
        payment_type,
        fare_amount,
        extra,
        mta_tax,
        tip_amount,
        tolls_amount,
        improvement_surcharge,
        total_amount,
        congestion_surcharge,
        Airport_fee,
        cbd_congestion_fee
    FROM read_parquet(
        'data/raw/yellow_tripdata_2025-01.parquet'
    )
),

silver_data AS (
    SELECT
        VendorID,
        tpep_pickup_datetime,
        tpep_dropoff_datetime,
        passenger_count,
        trip_distance,
        RatecodeID,
        store_and_fwd_flag,
        PULocationID,
        DOLocationID,
        payment_type,
        fare_amount,
        extra,
        mta_tax,
        tip_amount,
        tolls_amount,
        improvement_surcharge,
        total_amount,
        congestion_surcharge,
        Airport_fee,
        cbd_congestion_fee
    FROM read_parquet(
        'data/processed/yellow_tripdata_2025-01_quality.parquet'
    )
),

raw_only AS (
    SELECT * FROM raw_data
    EXCEPT ALL
    SELECT * FROM silver_data
),

silver_only AS (
    SELECT * FROM silver_data
    EXCEPT ALL
    SELECT * FROM raw_data
)

SELECT
    (SELECT COUNT(*) FROM raw_data) AS raw_records,
    (SELECT COUNT(*) FROM silver_data) AS silver_records,
    (SELECT COUNT(*) FROM raw_only) AS records_missing_from_silver,
    (SELECT COUNT(*) FROM silver_only) AS unexpected_silver_records;
