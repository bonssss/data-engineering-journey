import csv
import io
import os

import duckdb
import pytest

from scripts import warehouse
from scripts.config import resolve_paths


def test_type_mapping():
    assert warehouse.duckdb_type_to_postgres("INTEGER") == "BIGINT"
    assert warehouse.duckdb_type_to_postgres("BIGINT") == "BIGINT"
    assert warehouse.duckdb_type_to_postgres("DOUBLE") == "DOUBLE PRECISION"
    assert warehouse.duckdb_type_to_postgres("VARCHAR") == "TEXT"
    assert warehouse.duckdb_type_to_postgres("TIMESTAMP") == "TIMESTAMP"
    assert warehouse.duckdb_type_to_postgres("BOOLEAN") == "BOOLEAN"
    assert warehouse.duckdb_type_to_postgres("DECIMAL(10,2)") == "TEXT"


def test_quote_ident_escapes_double_quotes():
    assert warehouse.quote_ident("bronze") == '"bronze"'
    assert warehouse.quote_ident('we"ird') == '"we""ird"'


def test_dataset_specs_defaults():
    specs = warehouse.dataset_specs("2025-01")
    assert [name for name, _ in specs] == [
        "bronze",
        "daily_trip_summary",
        "payment_type_summary",
        "hourly_trip_summary",
    ]


def test_dataset_specs_opt_in_layers():
    specs = warehouse.dataset_specs("2025-01", include_silver=True, include_quarantine=True)
    assert [name for name, _ in specs] == [
        "bronze",
        "silver",
        "quarantine",
        "daily_trip_summary",
        "payment_type_summary",
        "hourly_trip_summary",
    ]


def test_table_ddl():
    ddl = warehouse.table_ddl("shopcart", "bronze", [("a", "INTEGER"), ("b", "VARCHAR")])
    assert '"shopcart"."bronze"' in ddl
    assert '"a" BIGINT' in ddl
    assert '"b" TEXT' in ddl


def test_normalize_type_name():
    assert warehouse.normalize_type_name("timestamp without time zone") == "TIMESTAMP"
    assert warehouse.normalize_type_name("DOUBLE PRECISION") == "DOUBLE PRECISION"
    assert warehouse.normalize_type_name("bigint") == "BIGINT"


@pytest.fixture
def tiny_sources(tmp_path, monkeypatch):
    """Create a tiny set of Parquet sources for 2025-01."""
    monkeypatch.setenv("SHOPCART_DATA_DIR", str(tmp_path))
    paths = resolve_paths("2025-01")
    for path in [paths.raw, paths.gold, paths.gold_models[1].output, paths.gold_models[2].output]:
        path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute(
        "COPY (SELECT DATE '2025-01-01' AS pickup_date, 1 AS total_trips, "
        "'x' AS payment_type, TRUE AS flag, TIMESTAMP '2025-01-01 10:00:00' AS ts) "
        "TO ? (FORMAT PARQUET)",
        [str(paths.raw)],
    )
    con.execute(
        "COPY (SELECT DATE '2025-01-01' AS pickup_date, 1 AS total_trips) "
        "TO ? (FORMAT PARQUET)",
        [str(paths.gold)],
    )
    con.execute(
        "COPY (SELECT 'taxi' AS payment_type, 1 AS total_trips) "
        "TO ? (FORMAT PARQUET)",
        [str(paths.gold_models[1].output)],
    )
    con.execute(
        "COPY (SELECT TIMESTAMP '2025-01-01 10:00:00' AS pickup_hour, 1 AS total_trips) "
        "TO ? (FORMAT PARQUET)",
        [str(paths.gold_models[2].output)],
    )
    con.close()
    return paths


def test_source_schema_and_iter_csv_chunks(tiny_sources):
    con = duckdb.connect()
    columns = warehouse.source_schema(con, tiny_sources.raw)
    assert [name for name, _ in columns] == [
        "pickup_date",
        "total_trips",
        "payment_type",
        "flag",
        "ts",
    ]
    chunks = list(warehouse.iter_csv_chunks(con, tiny_sources.raw))
    assert len(chunks) == 1
    rows = list(csv.reader(io.StringIO(chunks[0])))
    assert rows[0] == ["2025-01-01", "1", "x", "True", "2025-01-01 10:00:00"]
    assert con.execute("SELECT COUNT(*) FROM read_parquet(?)", [str(tiny_sources.raw)]).fetchone()[0] == 1


@pytest.mark.skipif(
    not os.environ.get("SHOPCART_WAREHOUSE_DSN"),
    reason="SHOPCART_WAREHOUSE_DSN is not set",
)
def test_load_datasets_and_check(tiny_sources):
    dsn = os.environ["SHOPCART_WAREHOUSE_DSN"]
    schema = "shopcart_test"
    loaded = warehouse.load_datasets(dsn, schema=schema, month="2025-01")
    assert set(loaded) == {
        "bronze",
        "daily_trip_summary",
        "payment_type_summary",
        "hourly_trip_summary",
    }
    assert all(rows[0] == 1 for rows in loaded.values())
    assert warehouse.check_warehouse(dsn, schema=schema, month="2025-01")


@pytest.mark.skipif(
    not os.environ.get("SHOPCART_WAREHOUSE_DSN"),
    reason="SHOPCART_WAREHOUSE_DSN is not set",
)
def test_check_warehouse_reports_missing_table(tiny_sources):
    dsn = os.environ["SHOPCART_WAREHOUSE_DSN"]
    assert not warehouse.check_warehouse(dsn, schema="shopcart_check", month="2025-01")
