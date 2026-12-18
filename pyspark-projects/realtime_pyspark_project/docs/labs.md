# Lab Walkthrough

## 1. Overview

The five notebooks build on each other conceptually, but each one can be run on
its own from a fresh kernel. Start the kernel with `notebooks/` as the working
directory so the relative dataset paths resolve.

| Lab | Title | Main idea |
|---|---|---|
| 1 | Spark session and Parquet | DataFrames, schema inspection, Spark SQL |
| 2 | RDD word count | Low-level RDD transformations |
| 3 | RDD to DataFrame and joins | Schemas, temp views, SQL joins |
| 4 | Nested JSON and flattening | Semi-structured data and `explode_outer` |
| 5 | Structured Streaming | Unbounded input, watermarks, streaming sinks |

## 2. Lab 1 — Spark Session and Parquet Exploration

**File:** `notebooks/lab_1_notebook.ipynb`

Starts a local Spark session:

```python
spark = SparkSession.builder \
    .master("local[1]") \
    .appName("spark-app-version-x") \
    .getOrCreate()
```

Then reads the NYC taxi Parquet file, prints its schema, samples rows with
`df.select(...).where(...).show()`, inspects `df.head()`, registers a temp view
and runs a SQL query against it.

**What to notice**

- `master("local[1]")` keeps everything in one local JVM thread.
- `printSchema()` shows Spark's inferred types; 19 columns are read from the file.
- `createOrReplaceTempView` makes a DataFrame queryable by name through
  `spark.sql`, which is useful when SQL is clearer than the DataFrame API.
- The file is read with a path relative to `notebooks/`, matching the other labs.

## 3. Lab 2 — RDD Word Count

**File:** `notebooks/lab_2_notebook.ipynb`

Defines a reusable function that demonstrates the classic RDD word count:

```python
def word_count(file_path):
    sc = SparkContext(appName="wordCount")
    try:
        lines = sc.textFile(file_path)
        words = lines.flatMap(lambda line: line.split(" "))
        word_counts = words.countByValue()
        for word, count in word_counts.items():
            print(f"{word}:{count}")
    finally:
        sc.stop()
```

Called with `word_count("../datasets/hello.txt")`.

**What to notice**

- `textFile` creates one RDD element per line.
- `flatMap` splits lines into words and flattens the lists into a single RDD of
  words. A plain `map` would produce an RDD of lists instead.
- `countByValue` is an *action*: it computes the counts and returns a Python
  dictionary to the driver. It is convenient for small inputs but does not
  scale to large datasets.
- The `finally` block stops the `SparkContext` even when an exception occurs.

## 4. Lab 3 — RDD to DataFrame and Joins

**File:** `notebooks/lab_3_notebook.ipynb`

Builds two DataFrames from Python lists:

```python
def rdd_to_dataframe(data, schema):
    spark = SparkSession.builder.appName("RDDToDataFrame").getOrCreate()
    rdd = spark.sparkContext.parallelize(data)
    return spark.createDataFrame(rdd, schema)
```

Sample department and employee rows are converted with explicit column-name
schemas, displayed, then registered as temp views `departments` and `employees`.
Spark SQL joins them on `department_id`, filters `age >= 18`, creates another
view `dept_employees`, and writes the result as CSV to `output/dept_employees/`.

**What to notice**

- `parallelize` turns a local Python collection into a distributed RDD.
- `createDataFrame` applies a schema so column names and types are deterministic.
- The exception handler logs via `logging.error`; the `logging` module is
  imported in the setup cell.
- Temp views live for the lifetime of the Spark session, so later labs can
  reuse `dept_employees` if they share a kernel.
- `mode('append')` means rerunning the write cell adds another part file.

## 5. Lab 4 — Nested JSON and Flattening

**File:** `notebooks/lab_4_notebook.ipynb`

Reads `department_budgets.json` with multiline support and enforces no schema,
so Spark infers one:

```python
df_budgets = spark.read.option("multiline", "true") \
    .json('../datasets/json/department_budgets.json')
```

Two approaches are compared:

1. **JSON path access** — query nested values directly in Spark SQL, e.g.
   `bud.offices[0].cost_center.office` and
   `nvl(bud.budget_authorizer[0].cto.name, "no CTO registered")`.
2. **Flattening** — `flatten_dataframe(df)` repeatedly walks the schema and
   uses `explode_outer` for `ArrayType` fields and `select` + aliases for
   `StructType` fields until only flat columns remain.

The flattened view `budgets_flat` is joined with `dept_employees` from Lab 3.

**What to notice**

- Records have different nested shapes: department 1 has `offices`, department 2
  has `budget_authorizer`, and department 3 has neither. Spark infers a union
  schema with nullable fields, hence the `nvl` defaults.
- `explode_outer` keeps rows with a null or empty array; plain `explode` would
  drop them.
- Exploding arrays duplicates one row per array element. Department 1 appears
  three times in the flattened output — one row per office. This is the data
  duplication the markdown notes warn about.
- Flattening produces predictable column names such as
  `offices_cost_center_office` and `budget_authorizer_cto_name`.

## 6. Lab 5 — Structured Streaming

**File:** `notebooks/lab_5_notebook.ipynb`

Treats `datasets/csv/` as an unbounded source with an explicit schema:

```python
df_employees = spark.readStream.format('csv').schema(schema_employee) \
    .option('header', True) \
    .option('maxFilesPerTrigger', 1) \
    .load(r'../datasets/csv/')
```

A watermarked stateful aggregation counts employees per department and hire
timestamp, keeping only groups with more than one employee:

```python
df_large_teams = df_employees \
    .withWatermark("hire_timestamp", "10 minutes") \
    .groupBy('department_name', 'hire_timestamp') \
    .agg(sqlfn.count('employee_id').alias('count'),
         sqlfn.max('hire_timestamp')) \
    .where('count > 1')
```

Results are streamed to the console in `complete` output mode, and the final
cell calls `.stop()` on the query handle.

**What to notice**

- `isStreaming` confirms the DataFrame is a streaming source, not a batch one.
- `maxFilesPerTrigger=1` makes Spark consume one file per micro-batch, which is
  why the three identical CSVs produce successive batches.
- `withWatermark` bounds how long Spark retains state for late-arriving data.
  Grouping by the watermark column is what makes the watermark effective.
- `complete` output mode emits the full result table every batch. `append` would
  emit only new rows, which requires a compatible aggregation and watermark.
- The markdown cell at the end shows a durable CSV sink with an explicit
  `checkpointLocation`; the executed console sink uses a temporary checkpoint.
- Always stop the streaming query before ending the session.

## 7. Batch ETL Job and Final Analysis

**Files:** `spark_jobs/spark_job_taxi_multipassenger.py` and
`notebooks/final_analysis_notebook.ipynb`

The script is a batch version of the Lab 1 query. It reads the taxi Parquet,
registers a temp view and writes a filtered projection to Parquet:

```python
df_output = spark.sql('''
    SELECT VendorID, tpep_pickup_datetime, passenger_count
    FROM tbl_raw_yellow_taxis
    WHERE total_amount > 1 AND passenger_count > 2
''')
df_output.write.mode('overwrite').parquet(output_path)
```

Run it from `spark_jobs/` so `production_data/yellow_taxis/` and
`reporting/etl_job_taxis_multipassenger_trips/` resolve. Both folders are
gitignored: the input is a local copy of the tracked dataset, the output is
regenerated on each run. Paths and thresholds are CLI options:

```bash
python spark_job_taxi_multipassenger.py \
    --input /data/taxis --output /data/trips \
    --min-amount 5 --min-passengers 3 --master local[2]
```

The query and write logic are importable functions, which is what makes the job
testable from `spark_jobs/tests/test_taxi_etl.py`.

The final notebook reads that output from `notebooks/`, prints the schema,
counts rows (229,203 in the current output) and previews five rows.

**What to notice**

- `overwrite` mode makes the job idempotent; reruns do not append duplicate parts.
- The output keeps only three columns — a narrow analytical extract rather than
  the full 19-column source.
- The final notebook is a verification step: it proves the job produced readable
  Parquet with the expected schema and row count.
- The automated tests cover the same contract with a tiny synthetic dataset, so
  the filtering logic can be checked without the 46 MB source file.

## 8. Suggested Learning Order

Work through the labs in order. Labs 3 and 4 share the `dept_employees` temp
view, so reset the kernel between them and rerun Lab 3 first if you want to see
the full dependency chain. Lab 5 is independent of the others. Run the ETL job
and then the final analysis notebook after finishing Lab 1, since they reuse the
same taxi dataset and SQL filter.
