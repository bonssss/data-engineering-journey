"""Batch ETL: extract multi-passenger taxi trips from the raw Parquet dataset.

Run from the `spark_jobs/` directory so the relative default paths resolve:

    python spark_job_taxi_multipassenger.py

All paths and thresholds can be overridden, for example:

    python spark_job_taxi_multipassenger.py \
        --input /data/taxis --output /data/trips \
        --min-amount 5 --min-passengers 3 --master local[2]

Input:  production_data/yellow_taxis/  (copy of datasets/yellow_tripdata_2023-01.parquet, gitignored)
Output: reporting/etl_job_taxis_multipassenger_trips/  (generated, gitignored)

The resulting Parquet output is verified by notebooks/final_analysis_notebook.ipynb.
"""

import argparse

from pyspark.sql import SparkSession

DEFAULT_INPUT = 'production_data/yellow_taxis/'
DEFAULT_OUTPUT = 'reporting/etl_job_taxis_multipassenger_trips/'
DEFAULT_MIN_AMOUNT = 1.0
DEFAULT_MIN_PASSENGERS = 2
TEMP_VIEW = 'tbl_raw_yellow_taxis'

# %% [markdown]
# ## Data discovery: Load and query Yellow Taxi data
# > Download the dataset from [the official TLC Trip Record Data website](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)


def build_query(min_amount=DEFAULT_MIN_AMOUNT, min_passengers=DEFAULT_MIN_PASSENGERS,
                table=TEMP_VIEW):
    """Return the SQL used to select paid, multi-passenger trips."""
    return f'''
        SELECT VendorID, tpep_pickup_datetime, passenger_count
        FROM {table}
        WHERE total_amount > {min_amount}
          AND passenger_count > {min_passengers}
        '''


def run_etl(spark, input_path=DEFAULT_INPUT, output_path=DEFAULT_OUTPUT,
            min_amount=DEFAULT_MIN_AMOUNT, min_passengers=DEFAULT_MIN_PASSENGERS):
    """Read the source Parquet, filter it and overwrite the output Parquet."""
    df = spark.read.parquet(input_path)
    df.createOrReplaceTempView(TEMP_VIEW)
    df_output = spark.sql(build_query(min_amount, min_passengers))
    # overwrite makes the job idempotent: reruns never append duplicate parts
    df_output.write.mode('overwrite').parquet(output_path)
    return df_output


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('--input', default=DEFAULT_INPUT, help='source Parquet path')
    parser.add_argument('--output', default=DEFAULT_OUTPUT, help='destination Parquet path')
    parser.add_argument('--master', default='local[1]', help='Spark master URL')
    parser.add_argument('--min-amount', type=float, default=DEFAULT_MIN_AMOUNT,
                        help='minimum total_amount (exclusive)')
    parser.add_argument('--min-passengers', type=float, default=DEFAULT_MIN_PASSENGERS,
                        help='minimum passenger_count (exclusive)')
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    spark = SparkSession.builder \
        .master(args.master) \
        .appName('taxi-multipassenger-etl') \
        .getOrCreate()
    try:
        spark.sparkContext.setLogLevel('ERROR')
        run_etl(spark, args.input, args.output, args.min_amount, args.min_passengers)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
