-- Investigation 14: Verify Exceptional Record in Raw Data
-- Purpose: Check whether the discrepancy already exists in Bronze.

SELECT
    'RAW' AS source_layer,
    VendorID,
    tpep_pickup_datetime,
    tpep_dropoff_datetime,
    passenger_count,
    trip_distance,
    RatecodeID,
    payment_type,
    PULocationID,
    DOLocationID,
    fare_amount,
    mta_tax,
    improvement_surcharge,
    congestion_surcharge,
    total_amount

FROM read_parquet(
    'data/raw/yellow_tripdata_2025-01.parquet'
)

WHERE
    VendorID = 2
    AND payment_type = 2
    AND RatecodeID = 99
    AND total_amount = -7.75
    AND fare_amount = 0

UNION ALL

SELECT
    'SILVER' AS source_layer,
    VendorID,
    tpep_pickup_datetime,
    tpep_dropoff_datetime,
    passenger_count,
    trip_distance,
    RatecodeID,
    payment_type,
    PULocationID,
    DOLocationID,
    fare_amount,
    mta_tax,
    improvement_surcharge,
    congestion_surcharge,
    total_amount

FROM read_parquet(
    'data/processed/yellow_tripdata_2025-01_quality.parquet'
)

WHERE
    VendorID = 2
    AND payment_type = 2
    AND RatecodeID = 99
    AND total_amount = -7.75
    AND fare_amount = 0;
