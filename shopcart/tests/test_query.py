import json

import duckdb
import pytest

from scripts import query


def test_registry_contains_all_datasets():
    registry = query.dataset_registry("2025-01")
    for name in [
        "bronze",
        "silver",
        "quarantine",
        "daily_trip_summary",
        "payment_type_summary",
        "hourly_trip_summary",
        "daily",
    ]:
        assert name in registry
    assert registry["daily"] == registry["daily_trip_summary"]


def test_query_gold_view_returns_expected_total():
    columns, rows = query.run_query(
        "SELECT SUM(total_trips) AS total_trips FROM gold.daily_trip_summary",
        "2025-01",
    )
    assert columns == ["total_trips"]
    assert rows[0][0] == 3_475_226


def test_query_alias_works():
    _, rows = query.run_query("SELECT COUNT(*) FROM daily", "2025-01")
    assert rows[0][0] == 33


@pytest.mark.parametrize(
    "sql",
    [
        "DELETE FROM silver",
        "DROP VIEW silver",
        "COPY silver TO '/tmp/x.parquet'",
        "SELECT 1; DROP TABLE silver",
    ],
)
def test_write_or_multiple_statements_are_rejected(sql):
    with pytest.raises(ValueError):
        query.run_query(sql, "2025-01")


def test_output_formatters():
    columns, rows = ["a", "b"], [(1, "x"), (2, "y")]
    assert "a" in query.format_table(columns, rows)
    assert "a,b" in query.format_csv(columns, rows)
    assert json.loads(query.format_json(columns, rows)) == [
        {"a": 1, "b": "x"},
        {"a": 2, "b": "y"},
    ]


def test_cli_list_and_sql(capsys):
    assert query.main(["--month", "2025-01", "--list"]) == 0
    capsys.readouterr()

    assert query.main(
        [
            "--month",
            "2025-01",
            "--sql",
            "SELECT SUM(total_trips) AS n FROM gold.daily_trip_summary",
            "--format",
            "json",
        ]
    ) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload[0]["n"] == 3_475_226


def test_export_partitioned_creates_readable_date_partitions(tmp_path):
    target = query.export_partitioned("2025-01", output_dir=tmp_path)
    partitions = [path.parent.name for path in target.rglob("*.parquet")]
    assert any(name.startswith("pickup_date=") for name in partitions)

    count = duckdb.connect().execute(
        f"SELECT COUNT(*) FROM read_parquet('{target.as_posix()}/**/*.parquet')"
    ).fetchone()[0]
    assert count == 33


def test_export_partitioned_rejects_dataset_without_date(tmp_path):
    with pytest.raises(ValueError, match="no date column"):
        query.export_partitioned(
            "2025-01", "gold.payment_type_summary", output_dir=tmp_path
        )
