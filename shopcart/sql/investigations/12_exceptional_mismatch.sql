-- Investigation 12: Inspect the Exceptional -3.75 Difference

SELECT
    VendorID,
    payment_type,
    RatecodeID,
    store_and_fwd_flag,
    trip_distance,
    fare_amount,
    extra,
    mta_tax,
    tip_amount,
    tolls_amount,
    improvement_surcharge,
    congestion_surcharge,
    Airport_fee,
    cbd_congestion_fee,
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
    ) AS calculated_total,

    ROUND(
        total_amount - (
            fare_amount
            + extra
            + mta_tax
            + tip_amount
            + tolls_amount
            + improvement_surcharge
            + congestion_surcharge
            + Airport_fee
            + cbd_congestion_fee
        ),
        2
    ) AS difference

FROM read_parquet(
    'data/processed/yellow_tripdata_2025-01_quality.parquet'
)
WHERE
    is_negative_fare = false
    AND is_negative_total = true
    AND VendorID = 2
    AND ABS(
        (total_amount - (
            fare_amount
            + extra
            + mta_tax
            + tip_amount
            + tolls_amount
            + improvement_surcharge
            + congestion_surcharge
            + Airport_fee
            + cbd_congestion_fee
        )) - (-3.75)
    ) < 0.01;
