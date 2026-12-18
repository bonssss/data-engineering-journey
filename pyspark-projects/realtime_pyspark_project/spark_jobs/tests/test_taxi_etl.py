"""Automated checks for the multi-passenger taxi ETL job.

Run from the project root with: python -m pytest -q spark_jobs/tests
"""

import sys
from datetime import datetime
from pathlib import Path

# Make the sibling ETL module importable when pytest is run from any directory.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pytest
from pyspark.sql import SparkSession, types as spark_types

from spark_job_taxi_multipassenger import build_query, parse_args, run_etl

PRODUCTION_INPUT = Path(__file__).resolve().parents[1] / 'production_data/yellow_taxis'
EXPECTED_COLUMNS = ['VendorID', 'tpep_pickup_datetime', 'passenger_count']


@pytest.fixture(scope='module')
def spark():
    session = SparkSession.builder \
        .master('local[2]') \
        .appName('taxi-etl-tests') \
        .getOrCreate()
    session.sparkContext.setLogLevel('ERROR')
    yield session
    session.stop()


@pytest.fixture
def sample_input(spark, tmp_path):
    """Four trips: two should pass the default filter, two should not."""
    schema = spark_types.StructType([
        spark_types.StructField('VendorID', spark_types.IntegerType()),
        spark_types.StructField('tpep_pickup_datetime', spark_types.TimestampType()),
        spark_types.StructField('passenger_count', spark_types.DoubleType()),
        spark_types.StructField('total_amount', spark_types.DoubleType()),
    ])
    rows = [
        (1, datetime(2023, 1, 1, 10, 0), 1.0, 12.0),   # too few passengers
        (2, datetime(2023, 1, 1, 11, 0), 3.0, 0.5),    # amount below threshold
        (3, datetime(2023, 1, 1, 12, 0), 4.0, 25.0),   # keep
        (4, datetime(2023, 1, 1, 13, 0), 3.0, 15.0),   # keep
    ]
    path = tmp_path / 'sample_input'
    spark.createDataFrame(rows, schema).write.parquet(str(path))
    return str(path)


def test_build_query_uses_thresholds():
    default = build_query()
    assert 'total_amount > 1.0' in default
    assert 'passenger_count > 2' in default
    custom = build_query(min_amount=7.5, min_passengers=4, table='other_table')
    assert 'total_amount > 7.5' in custom
    assert 'passenger_count > 4' in custom
    assert 'FROM other_table' in custom


def test_parse_args_defaults_and_overrides():
    defaults = parse_args([])
    assert defaults.input.endswith('production_data/yellow_taxis/')
    assert defaults.min_amount == 1.0
    assert defaults.min_passengers == 2
    overrides = parse_args(['--input', '/in', '--output', '/out',
                            '--min-amount', '5', '--min-passengers', '3'])
    assert overrides.input == '/in'
    assert overrides.output == '/out'
    assert overrides.min_amount == 5.0
    assert overrides.min_passengers == 3


def test_run_etl_projects_and_filters(spark, sample_input, tmp_path):
    output = tmp_path / 'output'
    result = run_etl(spark, sample_input, str(output))

    assert result.columns == EXPECTED_COLUMNS
    assert result.count() == 2
    assert all(row.passenger_count > 2 for row in result.collect())

    written = spark.read.parquet(str(output))
    assert written.columns == EXPECTED_COLUMNS
    assert written.count() == 2


def test_run_etl_respects_custom_thresholds(spark, sample_input, tmp_path):
    output = tmp_path / 'strict_output'
    result = run_etl(spark, sample_input, str(output), min_amount=50, min_passengers=5)
    assert result.count() == 0


def test_run_etl_is_idempotent(spark, sample_input, tmp_path):
    output = tmp_path / 'repeat_output'
    run_etl(spark, sample_input, str(output))
    run_etl(spark, sample_input, str(output))
    assert spark.read.parquet(str(output)).count() == 2


@pytest.mark.skipif(not PRODUCTION_INPUT.exists(),
                    reason='local production data copy is not present')
def test_real_dataset_output(spark, tmp_path):
    output = tmp_path / 'real_output'
    run_etl(spark, str(PRODUCTION_INPUT), str(output))
    assert spark.read.parquet(str(output)).count() == 229203
