
from pathlib import Path

import duckdb
import pytest


BASE_DIR = Path(__file__).resolve().parents[1]

SILVER_FILE = (
    BASE_DIR / "data/processed/yellow_tripdata_2025-01_quality.parquet"
)

GOLD_FILE = BASE_DIR / "data/gold/daily_trip_summary.parquet"


@pytest.fixture(scope="module")
def con():
    assert SILVER_FILE.exists(), f"Silver file missing: {SILVER_FILE}"
    assert GOLD_FILE.exists(), f"Gold file missing: {GOLD_FILE}"

    connection = duckdb.connect()
    yield connection
    connection.close()


def test_gold_daily_totals_match_silver_records(con):
    silver_count = con.execute(
        "SELECT COUNT(*) FROM read_parquet(?)",
        [str(SILVER_FILE)],
    ).fetchone()[0]

    gold_count = con.execute(
        "SELECT SUM(total_trips) FROM read_parquet(?)",
        [str(GOLD_FILE)],
    ).fetchone()[0]

    assert silver_count == gold_count


def test_each_pickup_date_appears_once(con):
    duplicate_dates = con.execute(
        """
        SELECT COUNT(*)
        FROM (
            SELECT pickup_date
            FROM read_parquet(?)
            GROUP BY pickup_date
            HAVING COUNT(*) > 1
        )
        """,
        [str(GOLD_FILE)],
    ).fetchone()[0]

    assert duplicate_dates == 0


def test_daily_trip_counts_are_positive(con):
    invalid_days = con.execute(
        """
        SELECT COUNT(*)
        FROM read_parquet(?)
        WHERE total_trips <= 0
        """,
        [str(GOLD_FILE)],
    ).fetchone()[0]

    assert invalid_days == 0


def test_valid_distance_counts_do_not_exceed_total_trips(con):
    invalid_days = con.execute(
        """
        SELECT COUNT(*)
        FROM read_parquet(?)
        WHERE
            valid_distance_trips < 0
            OR valid_distance_trips > total_trips
        """,
        [str(GOLD_FILE)],
    ).fetchone()[0]

    assert invalid_days == 0


def test_missing_passenger_counts_match_silver(con):
    silver_missing = con.execute(
        """
        SELECT COUNT(*)
        FROM read_parquet(?)
        WHERE is_missing_passenger_count
        """,
        [str(SILVER_FILE)],
    ).fetchone()[0]

    gold_missing = con.execute(
        """
        SELECT SUM(trips_missing_passenger_count)
        FROM read_parquet(?)
        """,
        [str(GOLD_FILE)],
    ).fetchone()[0]

    assert silver_missing == gold_missing


def test_daily_fare_metrics_match_silver(con):
    mismatches = con.execute(
        """
        WITH expected AS (
            SELECT
                CAST(tpep_pickup_datetime AS DATE) AS pickup_date,

                COUNT(*) FILTER (
                    WHERE NOT is_negative_fare
                ) AS valid_fare_trips,

                ROUND(
                    AVG(fare_amount) FILTER (
                        WHERE NOT is_negative_fare
                    ),
                    2
                ) AS avg_fare_amount,

                ROUND(
                    SUM(fare_amount) FILTER (
                        WHERE NOT is_negative_fare
                    ),
                    2
                ) AS total_fare_amount

            FROM read_parquet(?)
            WHERE tpep_pickup_datetime IS NOT NULL
            GROUP BY 1
        )

        SELECT COUNT(*)
        FROM expected e
        FULL OUTER JOIN read_parquet(?) g
            USING (pickup_date)
        WHERE
            e.pickup_date IS NULL
            OR g.pickup_date IS NULL
            OR e.valid_fare_trips IS DISTINCT FROM g.valid_fare_trips
            OR e.avg_fare_amount IS DISTINCT FROM g.avg_fare_amount
            OR e.total_fare_amount IS DISTINCT FROM g.total_fare_amount
        """,
        [str(SILVER_FILE), str(GOLD_FILE)],
    ).fetchone()[0]

    assert mismatches == 0


def test_daily_reported_charges_match_silver(con):
    mismatches = con.execute(
        """
        WITH expected AS (
            SELECT
                CAST(tpep_pickup_datetime AS DATE) AS pickup_date,
                ROUND(SUM(total_amount), 2) AS total_reported_charges
            FROM read_parquet(?)
            WHERE tpep_pickup_datetime IS NOT NULL
            GROUP BY 1
        )

        SELECT COUNT(*)
        FROM expected e
        JOIN read_parquet(?) g
            USING (pickup_date)
        WHERE
            e.total_reported_charges
            IS DISTINCT FROM g.total_reported_charges
        """,
        [str(SILVER_FILE), str(GOLD_FILE)],
    ).fetchone()[0]

    assert mismatches == 0
