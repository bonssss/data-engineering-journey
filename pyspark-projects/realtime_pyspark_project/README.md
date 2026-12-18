# Realtime PySpark Project

## 1. Overview

A hands-on learning project for Apache PySpark. It is organised as five notebooks
that progress from a first local Spark session to a Structured Streaming
aggregation. Every lab uses small datasets checked into this repository, so the
whole project runs offline on a laptop.

This directory lives inside the `data-engineering-journey` monorepo at
`pyspark-projects/realtime_pyspark_project/`.

## 2. Objectives

- Start and configure a local `SparkSession` and `SparkContext`.
- Read Parquet, JSON, CSV and plain-text data with Spark.
- Convert Python lists to RDDs and then to DataFrames with explicit schemas.
- Join datasets with temporary views and Spark SQL.
- Query and flatten nested, semi-structured JSON.
- Build a stateful Structured Streaming aggregation with a watermark.

## 3. Technology Stack

| Technology | Version | Purpose |
|---|---|---|
| Python | 3.14.4 | Notebook language and local tooling |
| PySpark | 4.3.0 | Distributed DataFrames, RDDs, Spark SQL and Structured Streaming |
| Java | OpenJDK 25 | Runtime required by Spark |
| Parquet | - | Columnar source dataset (NYC taxi trips) |
| JSON / CSV / text | - | Small local datasets for the later labs |
| Git | - | Version control (monorepo `dev` branch) |

## 4. Project Structure

```text
realtime_pyspark_project/
├── datasets/
│   ├── csv/                       # sample employee CSVs (streaming input)
│   │   ├── sample_employee.csv
│   │   ├── sample_2.csv
│   │   └── sample_3.csv
│   ├── json/
│   │   └── department_budgets.json
│   ├── hello.txt                  # text file for the RDD word count
│   └── yellow_tripdata_2023-01.parquet
├── notebooks/
│   ├── lab_1_notebook.ipynb       # Spark session + Parquet exploration
│   ├── lab_2_notebook.ipynb       # RDD word count
│   ├── lab_3_notebook.ipynb       # RDD -> DataFrame + Spark SQL joins
│   ├── lab_4_notebook.ipynb       # nested JSON + flattening
│   ├── lab_5_notebook.ipynb       # Structured Streaming
│   ├── final_analysis_notebook.ipynb  # verify the ETL job output
│   └── output/                    # generated Spark output (gitignored)
├── spark_jobs/
│   ├── spark_job_taxi_multipassenger.py  # parameterized batch ETL job
│   ├── tests/test_taxi_etl.py    # automated ETL tests (pytest)
│   ├── production_data/          # local input copy (gitignored)
│   └── reporting/                # generated ETL output (gitignored)
├── docs/
│   ├── labs.md                    # lab-by-lab walkthrough
│   ├── datasets.md                # dataset catalogue and field descriptions
│   └── setup_and_runbook.md       # environment setup, execution and troubleshooting
├── requirements.txt               # pinned Python dependencies
├── venv/                          # local virtual environment (gitignored)
├── .gitignore
└── README.md

The monorepo also runs these checks in
`.github/workflows/pyspark.yml` on changes under this directory.
```

## 5. Lab Roadmap

| Lab | Topic | Key APIs | Dataset |
|---|---|---|---|
| 1 | Spark session and Parquet exploration | `SparkSession.builder`, `read.parquet`, `createOrReplaceTempView`, `spark.sql` | yellow taxi Parquet |
| 2 | RDD word count | `SparkContext.textFile`, `flatMap`, `countByValue` | `hello.txt` |
| 3 | RDD to DataFrame and joins | `parallelize`, `createDataFrame`, temp views, SQL `JOIN` | in-code sample rows |
| 4 | Nested JSON and flattening | `read.option("multiline")`, JSON paths, `explode_outer` | `department_budgets.json` |
| 5 | Structured Streaming | `readStream`, `maxFilesPerTrigger`, `withWatermark`, `writeStream` | `datasets/csv/` |
| ETL | Batch job + final analysis | `spark.sql`, `write.mode('overwrite').parquet` | yellow taxi Parquet |

The batch ETL job filters multi-passenger trips; the final notebook verifies its
output. See [docs/labs.md](docs/labs.md) for a detailed walkthrough.

## 6. Datasets

| File | Format | Size | Used by |
|---|---|---|---|
| `yellow_tripdata_2023-01.parquet` | Parquet | 3,066,766 rows, 19 columns | Lab 1 |
| `hello.txt` | text | short sample text | Lab 2 |
| `department_budgets.json` | JSON | 3 department records with nested offices/CTO data | Lab 4 |
| `sample_employee.csv`, `sample_2.csv`, `sample_3.csv` | CSV | 6 rows each, identical content | Lab 5 |

Field-level descriptions are in [docs/datasets.md](docs/datasets.md).

## 7. Setup

A virtual environment with PySpark and a Jupyter kernel is already present.
To recreate it from scratch:

```bash
python -m venv venv
source venv/bin/activate          # Windows: venv\Scripts\activate
pip install -r requirements.txt
java -version                     # Java 17+ is required by Spark 4.x
```

For browser-based notebook editing, add a notebook front end:

```bash
pip install jupyterlab
jupyter lab
```

Alternatively, open the notebooks in VS Code and select the `venv` interpreter
as the kernel.

## 8. Running the Notebooks

Run the kernel with `notebooks/` as the working directory. The labs use relative
paths such as `../datasets/hello.txt` and `../datasets/csv/`:

```bash
cd notebooks
jupyter lab                       # or launch VS Code from this directory
```

Execute the cells from top to bottom within a lab. Lab 5 starts a continuous
streaming query; run its final cell to stop the query before moving on.

To run the batch ETL job, copy the source Parquet into the gitignored input
folder first, then execute the script from `spark_jobs/`:

```bash
mkdir -p spark_jobs/production_data/yellow_taxis
cp datasets/yellow_tripdata_2023-01.parquet spark_jobs/production_data/yellow_taxis/
cd spark_jobs
python spark_job_taxi_multipassenger.py
```

The job is parameterized — paths and thresholds can be overridden:

```bash
python spark_job_taxi_multipassenger.py \
    --input /data/taxis --output /data/trips \
    --min-amount 5 --min-passengers 3 --master local[2]
```

Run `python spark_job_taxi_multipassenger.py --help` for the full list. Open
`notebooks/final_analysis_notebook.ipynb` afterwards to verify the output.

Generated files are written to `notebooks/output/` (Lab 3), `spark-warehouse/`,
`datasets/checkpoints/` (Lab 5 example sink) and `spark_jobs/reporting/` (ETL
job). These are gitignored and safe to delete.

## 9. Testing and CI

Automated tests cover the ETL query, argument parsing, filtering, projection and
idempotent overwrite behaviour. They build a small synthetic Parquet fixture and
also check the real dataset when the local copy is present.

```bash
python -m pytest -q spark_jobs/tests
```

`.github/workflows/pyspark.yml` validates every notebook as JSON and runs the
same tests on pushes and pull requests touching this directory.

## 10. Documentation

- [docs/labs.md](docs/labs.md) — what each lab does, the APIs it introduces and what to notice.
- [docs/datasets.md](docs/datasets.md) — dataset catalogue and field descriptions.
- [docs/setup_and_runbook.md](docs/setup_and_runbook.md) — setup, execution steps and troubleshooting.

## 11. Project Status

- [x] Create the virtual environment and add sample datasets
- [x] Lab 1 — Spark session and Parquet exploration
- [x] Lab 2 — RDD word count
- [x] Lab 3 — RDD to DataFrame and Spark SQL joins
- [x] Lab 4 — nested JSON querying and flattening
- [x] Lab 5 — Structured Streaming aggregation
- [x] Batch ETL job for multi-passenger trips
- [x] Final analysis notebook verifying the ETL output
- [x] Parameterized ETL CLI options
- [x] Automated pytest suite for the ETL job
- [x] CI workflow for notebook validation and tests
- [x] Project and lab documentation

## 12. Notes

- Spark may warn that the hostname resolves to a loopback address. Set
  `SPARK_LOCAL_IP` to a real interface address to silence it; the labs run
  without it.
- If port 4040 is busy, the Spark UI silently moves to the next port.
- Lab 2 uses `countByValue()`, which collects results to the driver. That is
  fine for the tiny sample file but not for production-sized inputs.
- The Lab 5 console sink has no explicit checkpoint location, so Spark uses a
  temporary one. Set `checkpointLocation` for a restartable streaming query.
- The ETL job's input Parquet under `spark_jobs/production_data/` is a local copy
  of the tracked dataset and is gitignored to avoid storing a 46 MB duplicate.
