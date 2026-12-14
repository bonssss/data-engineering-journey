import duckdb
import pytest

from scripts.config import DEFAULT_MONTH, resolve_paths


PATHS = resolve_paths(DEFAULT_MONTH)
PAYMENT_FILE = next(
    model.output for model in PATHS.gold_models if model.name == "payment_type_summary"
)
HOURLY_FILE = next(
    model.output for model in PATHS.gold_models if model.name == "hourly_trip_summary"
)


@pytest.fixture(scope="module")
def con():
    assert PAYMENT_FILE.exists(), f"Payment summary missing: {PAYMENT_FILE}"
    assert HOURLY_FILE.exists(), f"Hourly summary missing: {HOURLY_FILE}"
    connection = duckdb.connect()
    yield connection
    connection.close()


def test_payment_type_summary_totals_match_silver(con):
    silver_count = con.execute(
        """
        SELECT COUNT(*)
        FROM read_parquet(?)
        WHERE tpep_pickup_datetime IS NOT NULL
        """,
        [str(PATHS.silver)],
    ).fetchone()[0]
    gold_count = con.execute(
        "SELECT SUM(total_trips) FROM read_parquet(?)", [str(PAYMENT_FILE)]
    ).fetchone()[0]
    assert gold_count == silver_count


def test_payment_type_summary_has_one_row_per_payment_type(con):
    mismatches = con.execute(
        """
        WITH expected AS (
            SELECT "payment_type" AS payment_type, COUNT(*) AS total_trips
            FROM read_parquet(?)
            WHERE tpep_pickup_datetime IS NOT NULL
            GROUP BY 1
        )
        SELECT COUNT(*)
        FROM expected e
        FULL OUTER JOIN read_parquet(?) g USING (payment_type)
        WHERE
            e.payment_type IS NULL
            OR g.payment_type IS NULL
            OR e.total_trips IS DISTINCT FROM g.total_trips
        """,
        [str(PATHS.silver), str(PAYMENT_FILE)],
    ).fetchone()[0]
    assert mismatches == 0


def test_hourly_summary_has_24_rows_and_matches_silver(con):
    hours = con.execute(
        "SELECT COUNT(*) FROM read_parquet(?)", [str(HOURLY_FILE)]
    ).fetchone()[0]
    assert hours == 24

    mismatches = con.execute(
        """
        WITH expected AS (
            SELECT
                CAST(strftime(tpep_pickup_datetime, '%H') AS INTEGER) AS pickup_hour,
                COUNT(*) AS total_trips
            FROM read_parquet(?)
            WHERE tpep_pickup_datetime IS NOT NULL
            GROUP BY 1
        )
        SELECT COUNT(*)
        FROM expected e
        FULL OUTER JOIN read_parquet(?) g USING (pickup_hour)
        WHERE
            e.pickup_hour IS NULL
            OR g.pickup_hour IS NULL
            OR e.total_trips IS DISTINCT FROM g.total_trips
        """,
        [str(PATHS.silver), str(HOURLY_FILE)],
    ).fetchone()[0]
    assert mismatches == 0
