"""Batch ETL: extract multi-passenger taxi trips from the raw Parquet dataset.

Run from the `spark_jobs/` directory so the relative input/output paths resolve:

    cd spark_jobs
    python spark_job_taxi_multipassenger.py

Input:  production_data/yellow_taxis/  (copy of datasets/yellow_tripdata_2023-01.parquet, gitignored)
Output: reporting/etl_job_taxis_multipassenger_trips/  (generated, gitignored)

The resulting Parquet output is verified by notebooks/final_analysis_notebook.ipynb.
"""

# %% [markdown]
# ## Data discovery: Load and query Yellow Taxi data
# > Download the dataset from [the official TLC Trip Record Data website](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
from pyspark.sql import SparkSession

# %%
# Create SparkSession
spark = SparkSession.builder \
    .master("local[1]") \
    .appName("taxi-multipassenger-etl") \
    .getOrCreate()

# %%
# Read taxi data. These can be input parameters, using python arguments.
input_path = 'production_data/yellow_taxis/'
output_path = 'reporting/etl_job_taxis_multipassenger_trips/'

# %%
# Load data into Spark dataframe
df = spark.read.parquet(input_path)

# %%
# Query sample, using Spark SQL
df.createOrReplaceTempView('tbl_raw_yellow_taxis')

# %%
# SQL Statement: keep paid trips with more than two passengers
df_output = spark.sql('''
                        SELECT VendorID, tpep_pickup_datetime, passenger_count
                        FROM tbl_raw_yellow_taxis
                        WHERE total_amount > 1
                          AND passenger_count > 2
                        ''')

# %%
# Write data to output (overwrite makes the job safe to rerun)
df_output.write.mode('overwrite').parquet(output_path)

# %%
# Stop the session
spark.stop()
