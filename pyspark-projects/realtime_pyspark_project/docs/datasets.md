# Dataset Catalogue

## 1. Overview

All datasets are local and checked into the repository. They are intentionally
small so the labs run offline. Paths in the notebooks are relative to
`notebooks/`, e.g. `../datasets/hello.txt`.

| File | Format | Used by |
|---|---|---|
| `datasets/yellow_tripdata_2023-01.parquet` | Parquet | Lab 1 |
| `datasets/hello.txt` | plain text | Lab 2 |
| `datasets/json/department_budgets.json` | JSON | Lab 4 |
| `datasets/csv/sample_employee.csv` | CSV | Lab 5 |
| `datasets/csv/sample_2.csv` | CSV | Lab 5 |
| `datasets/csv/sample_3.csv` | CSV | Lab 5 |

## 2. Yellow Taxi Trip Records (Parquet)

**File:** `datasets/yellow_tripdata_2023-01.parquet`
**Source:** NYC Taxi and Limousine Commission (TLC), January 2023
**Shape:** 3,066,766 rows × 19 columns

Spark infers the following schema:

| Column | Type | Description |
|---|---|---|
| `VendorID` | bigint | Vendor that supplied the trip record |
| `tpep_pickup_datetime` | timestamp_ntz | Trip pickup timestamp |
| `tpep_dropoff_datetime` | timestamp_ntz | Trip drop-off timestamp |
| `passenger_count` | double | Number of passengers |
| `trip_distance` | double | Trip distance in miles |
| `RatecodeID` | double | Fare rate code |
| `store_and_fwd_flag` | string | Whether the record was stored before forwarding |
| `PULocationID` | bigint | Pick-up location ID |
| `DOLocationID` | bigint | Drop-off location ID |
| `payment_type` | bigint | Payment method code |
| `fare_amount` | double | Fare component of the total |
| `extra` | double | Extra charges |
| `mta_tax` | double | MTA tax |
| `tip_amount` | double | Tip amount |
| `tolls_amount` | double | Tolls paid |
| `improvement_surcharge` | double | Improvement surcharge |
| `total_amount` | double | Total amount charged |
| `congestion_surcharge` | double | Congestion surcharge |
| `airport_fee` | double | Airport fee |

Lab 1 filters on `total_amount > 1` and `passenger_count > 2`.

## 3. Text Sample

**File:** `datasets/hello.txt`

Short sample text used by the RDD word-count lab. It contains a handful of
lines such as "This is text file.", "Hello", "Test" and "Bonsai", including
blank lines. Lab 2 splits on spaces with `flatMap` and counts the resulting
tokens with `countByValue`.

## 4. Department Budgets (JSON)

**File:** `datasets/json/department_budgets.json`
**Records:** 3 departments

Top-level fields:

| Field | Type | Description |
|---|---|---|
| `department_id` | number | Department identifier |
| `budget` | number | Annual budget amount |
| `budget_period` | string | Budget period, e.g. `year` |
| `offices` | array | Present for department 1 only |
| `budget_authorizer` | array | Present for department 2 only |

`offices[]` elements contain `cost_center` with:

| Field | Type | Description |
|---|---|---|
| `office` | string | Office location |
| `budget_status` | string | `approved` or `denied` |

`budget_authorizer[]` elements contain `cto` with:

| Field | Type | Description |
|---|---|---|
| `office` | string | CTO office location |
| `name` | string | CTO first name |
| `last_name` | string | CTO last name |

Record summary:

- **Department 1** — budget 16000; three offices: New York (denied), Mumbai
  (approved), San Francisco (approved); no CTO.
- **Department 2** — budget 23000; CTO Joe Doe in New York; no `offices` array.
- **Department 3** — budget 12000; neither `offices` nor `budget_authorizer`.

Because the records have different nested shapes, Spark infers a union schema
with nullable fields. Lab 4 handles the missing CTO with
`nvl(bud.budget_authorizer[0].cto.name, "no CTO registered")`, and handles the
missing offices array with `explode_outer`.

## 5. Employee CSVs (Streaming Input)

**Files:** `datasets/csv/sample_employee.csv`, `sample_2.csv`, `sample_3.csv`
**Shape:** 6 rows each, identical content

| Column | Type | Description |
|---|---|---|
| `employee_id` | integer | Employee identifier |
| `department_name` | string | Department name |
| `name` | string | Employee first name |
| `last_name` | string | Employee last name |
| `hire_timestamp` | timestamp | Hire date and time, format `YYYY-MM-DD HH:MM:SS` |

Sample rows:

| employee_id | department_name | name | last_name | hire_timestamp |
|---|---|---|---|---|
| 1 | Big Data | Carlos | Contreras | 2023-08-20 13:20:10 |
| 2 | Finance | John | Doe | 2023-08-20 13:20:12 |
| 3 | Marketing | Karla | Suarez | 2023-08-20 13:20:13 |
| 4 | Design | Mohammed | Gupta | 2023-08-20 13:20:14 |
| 5 | Software Engineering | Sharma | Devi | 2023-08-20 13:20:15 |
| 6 | Big Data | Patrice | Johnson | 2023-08-20 13:20:16 |

The three files are byte-identical on purpose. With `maxFilesPerTrigger=1`,
Lab 5 reads one file per micro-batch, simulating repeated arrivals. "Big Data"
appears twice (rows 1 and 6), which is why the `count > 1` filter produces a
result for that department.

## 6. Generated Output

These paths are produced at runtime and gitignored:

| Path | Produced by | Content |
|---|---|---|
| `notebooks/output/dept_employees/` | Lab 3 | CSV parts from the joined employee/department view |
| `notebooks/spark-warehouse/` | Spark | Managed warehouse metadata/tables |
| `datasets/checkpoints/` | Lab 5 (example sink) | Streaming checkpoint state |
| `spark_jobs/production_data/yellow_taxis/` | manual copy | Local input copy of the taxi Parquet (gitignored duplicate) |
| `spark_jobs/reporting/etl_job_taxis_multipassenger_trips/` | ETL job | Filtered Parquet: `VendorID`, `tpep_pickup_datetime`, `passenger_count`; 229,203 rows |

The ETL output is read back by `notebooks/final_analysis_notebook.ipynb`.
