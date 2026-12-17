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

Labs 3 and 4 share the `dept_employees` temp view. In a fresh kernel, run Lab 3
before Lab 4, or rerun Lab 4's copied setup cells (cells 0-15) to recreate the
view.

## 5. Streaming Run (Lab 5)

1. Run cells 1-6 to create the session, schema and streaming DataFrame.
2. Confirm `df_employees.isStreaming` returns `True`.
3. Run cell 7 to define the watermarked aggregation.
4. Run cell 8 to start the console sink. Batches 0, 1 and 2 appear as Spark
   picks up each CSV file.
5. Run cell 10 (`df_stream_large_teams.stop()`) to stop the query.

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

## 6. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `File not found: ../datasets/...` | Kernel started from the wrong directory | `cd notebooks` before launching Jupyter |
| `WARN Utils: Your hostname resolves to a loopback address` | Hostname maps to `127.0.1.1` | Harmless; optionally set `SPARK_LOCAL_IP` to a LAN address |
| `SparkUI could not bind on port 4040` | Port already in use | Harmless; Spark moves to the next port |
| `WARN NativeCodeLoader: Unable to load native-hadoop library` | Hadoop native libs absent | Harmless; Java implementations are used |
| `NameError: name 'df' is not defined` in Lab 1/2 | Cells run out of order | Restart the kernel and run all cells in order |
| Streaming query never stops | Final `.stop()` cell not run | Run the last cell, or restart the kernel |
| Old CSV part files accumulate in `output/` | Write mode is `append` | Delete `notebooks/output/` (gitignored) and rerun |

## 7. Git Hygiene

Generated artifacts are excluded by `.gitignore`: `venv/`, `output/`,
`spark-warehouse/`, `datasets/checkpoints/`, `__pycache__/`, `.idea/`,
`.vscode/`, `.env` and `.env.example`.

Check what is tracked before committing:

```bash
git status --short
git check-ignore -v notebooks/output/dept_employees/_SUCCESS
```

Commit documentation and notebook source changes, not generated Spark output.
