"""Query the cataloged datasets with SQL, without needing to know file paths.

DuckDB views are registered for each dataset, including a ``gold`` schema.
Only read-only statements are accepted, and results can be rendered as a table,
CSV or JSON. A partitioned export of the daily summary is also available.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import re
import sys
from pathlib import Path

import duckdb

# Allow both ``python scripts/query.py`` and ``python -m scripts.query``.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.catalog import catalog_path  # noqa: E402
from scripts.config import BASE_DIR, DEFAULT_LOG_LEVEL, DEFAULT_MONTH, resolve_paths  # noqa: E402
from scripts.logging_config import configure_logging, get_logger  # noqa: E402

logger = get_logger(__name__)
GOLD_DATASETS = ("daily_trip_summary", "payment_type_summary", "hourly_trip_summary")
ALIASES = {
    "daily": "daily_trip_summary",
    "payment_type": "payment_type_summary",
    "hourly": "hourly_trip_summary",
}
READ_ONLY_VERBS = {"SELECT", "WITH", "EXPLAIN", "DESCRIBE", "SHOW", "PRAGMA", "VALUES"}


def dataset_registry(month: str = DEFAULT_MONTH) -> dict[str, Path]:
    """Map dataset names to files, preferring paths recorded in the catalog."""
    paths = resolve_paths(month)
    registry = {
        "bronze": paths.raw,
        "silver": paths.silver,
        "quarantine": paths.quarantine,
        "daily_trip_summary": paths.gold,
        "payment_type_summary": next(
            model.output for model in paths.gold_models if model.name == "payment_type_summary"
        ),
        "hourly_trip_summary": next(
            model.output for model in paths.gold_models if model.name == "hourly_trip_summary"
        ),
    }

    catalog_file = catalog_path()
    if catalog_file.exists():
        try:
            payload = json.loads(catalog_file.read_text())
        except (json.JSONDecodeError, OSError):
            payload = {}
        for item in payload.get("datasets", []):
            name = item.get("name")
            candidate = Path(item["path"]) if item.get("path") else None
            if name in registry and candidate is not None and candidate.exists():
                registry[name] = candidate

    for alias, target in ALIASES.items():
        registry[alias] = registry[target]
    return registry


def assert_read_only(sql: str) -> str:
    statement = sql.strip()
    match = re.match(r"([A-Za-z]+)", statement)
    if not match or match.group(1).upper() not in READ_ONLY_VERBS:
        raise ValueError("Only read-only statements (SELECT, WITH, ...) are allowed")
    if ";" in statement.rstrip("; \t\n"):
        raise ValueError("Multiple statements are not allowed")
    return statement


def register_views(con: duckdb.DuckDBPyConnection, month: str = DEFAULT_MONTH) -> dict[str, Path]:
    """Register every available dataset as a DuckDB view."""
    registry = dataset_registry(month)
    con.execute("CREATE SCHEMA IF NOT EXISTS gold")
    for name, path in registry.items():
        if not path.exists():
            continue
        source = path.as_posix()
        con.execute(
            f'CREATE OR REPLACE VIEW "{name}" AS SELECT * FROM read_parquet(\'{source}\')'
        )
        if name in GOLD_DATASETS:
            con.execute(
                f'CREATE OR REPLACE VIEW gold."{name}" AS '
                f"SELECT * FROM read_parquet('{source}')"
            )
    return registry


def run_query(
    sql: str,
    month: str = DEFAULT_MONTH,
    con: duckdb.DuckDBPyConnection | None = None,
) -> tuple[list[str], list[tuple]]:
    """Execute a read-only SQL statement against the registered views."""
    statement = assert_read_only(sql)
    owned = con is None
    connection = con if con is not None else duckdb.connect()
    try:
        register_views(connection, month)
        result = connection.execute(statement)
        return [column[0] for column in result.description], result.fetchall()
    finally:
        if owned:
            connection.close()


def format_table(columns: list[str], rows: list[tuple], max_rows: int = 100) -> str:
    shown = rows[:max_rows]
    widths = [len(str(column)) for column in columns]
    for row in shown:
        for index, value in enumerate(row):
            widths[index] = max(widths[index], len(str(value)))
    header = " | ".join(str(column).ljust(widths[index]) for index, column in enumerate(columns))
    divider = "-+-".join("-" * width for width in widths)
    body = [
        " | ".join(str(value).ljust(widths[index]) for index, value in enumerate(row))
        for row in shown
    ]
    lines = [header, divider, *body]
    if len(rows) > max_rows:
        lines.append(f"... {len(rows) - max_rows} more rows")
    return "\n".join(lines)


def format_csv(columns: list[str], rows: list[tuple]) -> str:
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    writer.writerow(columns)
    writer.writerows(rows)
    return buffer.getvalue()


def format_json(columns: list[str], rows: list[tuple]) -> str:
    return json.dumps(
        [dict(zip(columns, row)) for row in rows], indent=2, default=str
    )


def export_partitioned(
    month: str = DEFAULT_MONTH,
    dataset: str = "gold.daily_trip_summary",
    output_dir: Path | None = None,
) -> Path:
    """Write a Gold dataset as Parquet partitioned by its date column."""
    key = dataset.removeprefix("gold.")
    registry = dataset_registry(month)
    source = registry.get(key)
    if source is None or not source.exists():
        raise FileNotFoundError(f"Dataset not available: {dataset}")

    con = duckdb.connect()
    try:
        columns = [
            row[0]
            for row in con.execute(
                "DESCRIBE SELECT * FROM read_parquet(?)", [str(source)]
            ).fetchall()
        ]
    finally:
        con.close()

    partition_column = "pickup_date" if "pickup_date" in columns else None
    if partition_column is None:
        raise ValueError(f"{dataset} has no date column to partition by")

    target = (
        Path(output_dir)
        if output_dir is not None
        else BASE_DIR / "data" / "gold_partitioned" / f"{key}_{month}"
    )
    target.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    try:
        con.execute(
            f"COPY (SELECT * FROM read_parquet('{source.as_posix()}')) "
            f"TO '{target.as_posix()}' "
            f"(FORMAT PARQUET, PARTITION_BY ({partition_column}))"
        )
    finally:
        con.close()
    logger.info("Partitioned dataset written: %s", target)
    return target


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Query cataloged ShopCart datasets with read-only SQL."
    )
    parser.add_argument(
        "--month",
        default=DEFAULT_MONTH,
        help="Dataset month in YYYY-MM format (default: %(default)s)",
    )
    parser.add_argument("--list", action="store_true", help="List available datasets")
    parser.add_argument("--sql", default=None, help="Read-only SQL statement to execute")
    parser.add_argument(
        "--format",
        default="table",
        choices=("table", "csv", "json"),
        help="Output format (default: %(default)s)",
    )
    parser.add_argument(
        "--max-rows", type=int, default=100, help="Table rows to print (default: %(default)s)"
    )
    parser.add_argument(
        "--export-partitioned",
        nargs="?",
        const="gold.daily_trip_summary",
        default=None,
        metavar="DATASET",
        help="Write a Gold dataset partitioned by date",
    )
    parser.add_argument(
        "--log-level",
        default=DEFAULT_LOG_LEVEL,
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        help="Logging verbosity (default: %(default)s)",
    )
    args = parser.parse_args(argv)
    configure_logging(args.log_level)

    try:
        registry = dataset_registry(args.month)
        if args.list:
            for name, path in registry.items():
                if name in ALIASES:
                    continue
                logger.info("%-22s %s", name, path)
        if args.export_partitioned:
            target = export_partitioned(args.month, args.export_partitioned)
            logger.info("Output: %s", target)
        if args.sql:
            columns, rows = run_query(args.sql, args.month)
            output = {
                "table": lambda: format_table(columns, rows, args.max_rows),
                "csv": lambda: format_csv(columns, rows),
                "json": lambda: format_json(columns, rows),
            }[args.format]()
            print(output)
        if not (args.list or args.sql or args.export_partitioned):
            parser.print_help()
        return 0
    except Exception as error:
        logger.error("QUERY FAILED: %s", error)
        return 1


if __name__ == "__main__":
    sys.exit(main())
