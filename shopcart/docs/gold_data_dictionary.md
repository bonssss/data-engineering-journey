
# Gold Layer Data Dictionary

## Model: Daily Trip Summary

**File:** `data/gold/daily_trip_summary_YYYY-MM.parquet`, for example
`data/gold/daily_trip_summary_2025-01.parquet`.

**SQL model:** `sql/gold/01_daily_trip_summary.sql`

**Source:** Silver NYC Yellow Taxi dataset for the requested month.

**Grain:** One row per pickup calendar date.

### Columns

| Column | Description |
|---|---|
| pickup_date | Calendar date derived from pickup timestamp. |
| total_trips | Number of Silver records with a non-null pickup timestamp for that date. |
| valid_distance_trips | Number of trips with positive trip distance. |
| avg_trip_distance | Average positive trip distance, in miles. |
| valid_fare_trips | Number of trips with nonnegative fare amounts. |
| avg_fare_amount | Average nonnegative fare amount, in USD. |
| total_fare_amount | Sum of nonnegative fare amounts, in USD. |
| total_reported_charges | Sum of the original TLC total_amount values, in USD. |
| avg_passenger_count | Average available passenger count. Null values are excluded by AVG. |
| trips_missing_passenger_count | Number of trips with missing passenger counts. |

### Data scope

The source file contains 3,475,226 records.

The observed pickup timestamp range is:

- Earliest: 2024-12-31 20:47:55
- Latest: 2025-02-01 00:00:44

The model retains all records with non-null pickup timestamps, including dates outside January 2025.

### Business and data quality rules

- Each pickup date appears once.
- Trip volume includes all records with a non-null pickup timestamp.
- Invalid distances (zero or negative) are excluded from distance averages.
- Negative fares are excluded from fare averages and fare totals.
- Original total_amount values are retained in reported charge aggregation.
- Missing passenger counts are excluded from the average but counted separately.

### Important limitations

- total_reported_charges is based on the source total_amount field.
- total_fare_amount is not equivalent to total_reported_charges.
- The source dataset is not strictly restricted to January pickup dates.
- This model does not remove anomalous source records.

## Model: Payment Type Summary

**File:** `data/gold/payment_type_summary_YYYY-MM.parquet`

**SQL model:** `sql/gold/02_payment_type_summary.sql`

**Grain:** One row per TLC payment type.

| Column | Description |
|---|---|
| payment_type | TLC payment type code, including 0 (Flex Fare). |
| total_trips | Number of Silver records with a non-null pickup timestamp. |
| valid_fare_trips | Trips with nonnegative fare amounts. |
| avg_fare_amount | Average nonnegative fare amount, in USD. |
| total_fare_amount | Sum of nonnegative fare amounts, in USD. |
| total_reported_charges | Sum of the original TLC total_amount values, in USD. |
| avg_trip_distance | Average positive trip distance, in miles. |
| flex_fare_trips | Trips with payment type 0. |
| negative_fare_trips | Trips with negative fare amounts. |
| trips_missing_passenger_count | Trips with missing passenger counts. |

## Model: Hourly Trip Summary

**File:** `data/gold/hourly_trip_summary_YYYY-MM.parquet`

**SQL model:** `sql/gold/03_hourly_trip_summary.sql`

**Grain:** One row per pickup hour (0-23).

| Column | Description |
|---|---|
| pickup_hour | Hour of day derived from the pickup timestamp. |
| total_trips | Number of Silver records with a non-null pickup timestamp. |
| valid_distance_trips | Trips with positive trip distance. |
| avg_trip_distance | Average positive trip distance, in miles. |
| valid_fare_trips | Trips with nonnegative fare amounts. |
| avg_fare_amount | Average nonnegative fare amount, in USD. |
| total_fare_amount | Sum of nonnegative fare amounts, in USD. |
| total_reported_charges | Sum of the original TLC total_amount values, in USD. |
| trips_missing_passenger_count | Trips with missing passenger counts. |

Both models use the same metric definitions and limitations as the daily
summary: negative fares and non-positive distances are excluded from the
relevant averages, missing passenger counts are excluded from averages but
counted separately, and original `total_amount` values are retained.
