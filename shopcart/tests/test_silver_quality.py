
from pathlib import Path

import duckdb
import pytest


BASE_DIR = Path(__file__).resolve().parents[1]

RAW_FILE = BASE_DIR / "data/raw/yellow_tripdata_2025-01.parquet"
SILVER_FILE = BASE_DIR / "data/processed/yellow_tripdata_2025-01_quality.parquet"


SOURCE_COLUMNS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "RatecodeID",
    "store_and_fwd_flag",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "Airport_fee",
    "cbd_congestion_fee",
]


@pytest.fixture(scope="module")
def con():
    assert RAW_FILE.exists(), f"Raw file missing: {RAW_FILE}"
    assert SILVER_FILE.exists(), f"Silver file missing: {SILVER_FILE}"

    connection = duckdb.connect()
    yield connection
    connection.close()


def test_source_and_silver_record_counts_match(con):
    raw_count = con.execute(
        "SELECT COUNT(*) FROM read_parquet(?)",
        [str(RAW_FILE)],
    ).fetchone()[0]

    silver_count = con.execute(
        "SELECT COUNT(*) FROM read_parquet(?)",
        [str(SILVER_FILE)],
    ).fetchone()[0]

    assert raw_count == silver_count


def test_all_source_records_are_preserved(con):
    columns = ", ".join(f'"{column}"' for column in SOURCE_COLUMNS)

    query = f"""
        WITH raw_data AS (
            SELECT {columns}
            FROM read_parquet(?)
        ),
        silver_data AS (
            SELECT {columns}
            FROM read_parquet(?)
        ),
        missing_records AS (
            SELECT * FROM raw_data
            EXCEPT ALL
            SELECT * FROM silver_data
        ),
        unexpected_records AS (
            SELECT * FROM silver_data
            EXCEPT ALL
            SELECT * FROM raw_data
        )
        SELECT
            (SELECT COUNT(*) FROM missing_records),
            (SELECT COUNT(*) FROM unexpected_records)
    """

    missing, unexpected = con.execute(
        query,
        [str(RAW_FILE), str(SILVER_FILE)],
    ).fetchone()

    assert missing == 0
    assert unexpected == 0


def test_quality_flags_match_source_values(con):
    mismatches = con.execute(
        """
        SELECT COUNT(*)
        FROM read_parquet(?)
        WHERE
            is_missing_passenger_count
                IS DISTINCT FROM (passenger_count IS NULL)

            OR is_unknown_payment
                IS DISTINCT FROM ("payment_type" = 0)

            OR is_negative_fare
                IS DISTINCT FROM (fare_amount < 0)

            OR is_invalid_distance
                IS DISTINCT FROM (trip_distance <= 0)

            OR is_negative_total
                IS DISTINCT FROM (total_amount < 0)

            OR is_invalid_time
                IS DISTINCT FROM (
                    tpep_dropoff_datetime < tpep_pickup_datetime
                )
        """,
        [str(SILVER_FILE)],
    ).fetchone()[0]

    assert mismatches == 0


def test_missing_financial_components_are_not_reconciled(con):
    invalid_records = con.execute(
        """
        SELECT COUNT(*)
        FROM read_parquet(?)
        WHERE
            has_missing_financial_component
            AND (
                calculated_total IS NOT NULL
                OR total_reconciliation_difference IS NOT NULL
                OR has_total_reconciliation_mismatch IS NOT NULL
            )
        """,
        [str(SILVER_FILE)],
    ).fetchone()[0]

    assert invalid_records == 0


def test_reconciliation_difference_is_calculated_correctly(con):
    invalid_records = con.execute(
        """
        SELECT COUNT(*)
        FROM read_parquet(?)
        WHERE
            NOT has_missing_financial_component
            AND ABS(
                total_reconciliation_difference
                - ROUND(total_amount - calculated_total, 2)
            ) > 0.001
        """,
        [str(SILVER_FILE)],
    ).fetchone()[0]

    assert invalid_records == 0

def test_negative_fare_nonnegative_total_flag(con):
    mismatches = con.execute(
        """
        SELECT COUNT(*)
        FROM read_parquet(?)
        WHERE
            is_negative_fare_nonnegative_total
            IS DISTINCT FROM (
                fare_amount < 0 AND total_amount >= 0
            )
        """,
        [str(SILVER_FILE)],
    ).fetchone()[0]

    assert mismatches == 0


def test_reconciliation_mismatch_flag(con):
    mismatches = con.execute(
        """
        SELECT COUNT(*)
        FROM read_parquet(?)
        WHERE
            has_total_reconciliation_mismatch
            IS DISTINCT FROM (
                CASE
                    WHEN total_reconciliation_difference IS NULL
                        THEN NULL
                    ELSE ABS(total_reconciliation_difference) > 0.01
                END
            )
        """,
        [str(SILVER_FILE)],
    ).fetchone()[0]

    assert mismatches == 0

def test_flex_fare_flag(con):
    mismatches = con.execute(
        """
        SELECT COUNT(*)
        FROM read_parquet(?)
        WHERE
            is_flex_fare
            IS DISTINCT FROM ("payment_type" = 0)
        """,
        [str(SILVER_FILE)],
    ).fetchone()[0]

    assert mismatches == 0
