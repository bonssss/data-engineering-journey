# Setup and Runbook

## 1. Prerequisites

- Python 3.11+ (the local environment uses 3.14.4)
- Java 11+ (the local environment uses OpenJDK 25)
- Git

Verify Java:

```bash
java -version
```

## 2. Recreate the Environment

The repository includes a gitignored `venv/` with PySpark and a Jupyter kernel.
To rebuild it:

```bash
cd pyspark-projects/realtime_pyspark_project
python -m venv venv
source venv/bin/activate          # Windows: venv\Scripts\activate
pip install pyspark ipykernel
```

For browser-based editing install a front end (not included in the current
environment):

```bash
pip install jupyterlab
```

Or use the VS Code Jupyter extension and select the `venv` interpreter.

## 3. Run a Notebook

Start the kernel from `notebooks/` — the labs use paths relative to that
directory:

```bash
cd notebooks
jupyter lab                       # if jupyterlab is installed
```

Then:

1. Select the `venv` Python kernel.
2. Open a lab notebook and run cells from top to bottom.
3. For Lab 5, run the last cell to stop the streaming query when finished.

Running a lab from the repository root will break dataset paths such as
`../datasets/hello.txt`; always `cd notebooks` first.

## 4. Lab Dependencies

| Lab | Requires | Produces |
|---|---|---|
| 1 | `yellow_tripdata_2023-01.parquet` | in-memory temp view `tbl_raw_yellow_taxis` |
| 2 | `hello.txt` | word counts printed to stdout |
| 3 | nothing external | temp views + `output/dept_employees/` CSV |
| 4 | Lab 3's `dept_employees` view + `department_budgets.json` | `budgets_flat` view |
| 5 | `datasets/csv/*.csv` | console streaming output |
| ETL job | local copy of the taxi Parquet | filtered Parquet in `spark_jobs/reporting/` |
| Final analysis | ETL job output | schema, row count and sample rows |

Labs 3 and 4 share the `dept_employees` temp view. In a fresh kernel, run Lab 3
before Lab 4, or rerun Lab 4's copied setup cells (cells 0-15) to recreate the
view.

## 5. Streaming Run (Lab 5)

1. Run cells 1-6 to create the session, schema and streaming DataFrame.
2. Confirm `df_employees.isStreaming` returns `True`.
3. Run cell 8 to define the watermarked aggregation.
4. Run cell 9 to start the console sink. Batches 0, 1 and 2 appear as Spark
   picks up each CSV file.
5. Run cell 11 (`df_stream_large_teams.stop()`) to stop the query.

The console sink uses a temporary checkpoint. For a restartable query, use the
pattern from the Lab 5 markdown cell:

```python
df_stream_large_teams = df_large_teams.writeStream \
    .format('csv') \
    .outputMode('append') \
    .option('path', 'output/large_depts/') \
    .option('checkpointLocation', 'datasets/checkpoints/') \
    .start()
```

## 6. Batch ETL Job

Copy the tracked dataset into the gitignored input folder, then run the script
from `spark_jobs/` (its input/output paths are relative to that directory):

```bash
mkdir -p spark_jobs/production_data/yellow_taxis
cp datasets/yellow_tripdata_2023-01.parquet spark_jobs/production_data/yellow_taxis/
cd spark_jobs
python spark_job_taxi_multipassenger.py
```

The job writes filtered Parquet to
`reporting/etl_job_taxis_multipassenger_trips/`. Open
`notebooks/final_analysis_notebook.ipynb` from `notebooks/` to verify the output.

Paths and filters are CLI options, so the same script works on other datasets:

```bash
python spark_job_taxi_multipassenger.py \
    --input /data/taxis --output /data/trips \
    --min-amount 5 --min-passengers 3 --master local[2]
```

`--help` prints every option. The logic lives in importable `build_query()` and
`run_etl()` functions; `main()` is only called when the file is executed directly.

## 7. Tests

Run the automated checks from the project root:

```bash
python -m pytest -q spark_jobs/tests
```

The suite uses a small synthetic Parquet fixture to check the SQL filters,
column projection, custom thresholds and idempotent overwrite mode. A final test
verifies the real 229,203-row output when `production_data/` exists, and is
skipped otherwise (as in CI).

`.github/workflows/pyspark.yml` runs notebook JSON validation and these tests on
push and pull requests touching `pyspark-projects/realtime_pyspark_project/`.

## 8. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `File not found: ../datasets/...` | Kernel started from the wrong directory | `cd notebooks` before launching Jupyter |
| `File not found: production_data/yellow_taxis/` | Local input copy not created | Copy the Parquet as shown in section 6 and run from `spark_jobs/` |
| `WARN Utils: Your hostname resolves to a loopback address` | Hostname maps to `127.0.1.1` | Harmless; optionally set `SPARK_LOCAL_IP` to a LAN address |
| `SparkUI could not bind on port 4040` | Port already in use | Harmless; Spark moves to the next port |
| `WARN NativeCodeLoader: Unable to load native-hadoop library` | Hadoop native libs absent | Harmless; Java implementations are used |
| `NameError: name 'df' is not defined` | Cells run out of order | Restart the kernel and run all cells in order |
| Streaming query never stops | Final `.stop()` cell not run | Run the last cell, or restart the kernel |
| Old CSV part files accumulate in `output/` | Write mode is `append` | Delete `notebooks/output/` (gitignored) and rerun |

## 9. Git Hygiene

Generated artifacts are excluded by `.gitignore`: `venv/`, `output/`,
`spark-warehouse/`, `datasets/checkpoints/`, `reporting/`, `production_data/`,
`__pycache__/`, `.idea/`, `.vscode/`, `.env` and `.env.example`.
`production_data/` is ignored because it holds a 46 MB local copy of the
tracked Parquet dataset; `reporting/` holds regenerable ETL output.

Check what is tracked before committing:

```bash
git status --short
git check-ignore -v notebooks/output/dept_employees/_SUCCESS
```

Commit documentation and notebook source changes, not generated Spark output.
