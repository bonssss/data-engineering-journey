"""Load cataloged Parquet datasets into an external Postgres warehouse.

Datasets are read with DuckDB and copied into Postgres with
``COPY ... FROM STDIN WITH (FORMAT CSV, NULL '')``, which keeps the loader
simple while preserving values (DuckDB values are serialized to CSV by
Python's ``csv`` module; ``None`` becomes an unquoted empty field, which the
CSV null string turns into SQL NULL).
"""

from __future__ import annotations

import argparse
import csv
import io
import os
import sys
from pathlib import Path

import duckdb
import psycopg

# Allow both ``python scripts/warehouse.py`` and ``python -m scripts.warehouse``.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.config import DEFAULT_LOG_LEVEL, DEFAULT_MONTH, parse_month, resolve_paths  # noqa: E402
from scripts.logging_config import configure_logging, get_logger  # noqa: E402

logger = get_logger(__name__)

DSN_ENV = "SHOPCART_WAREHOUSE_DSN"
SCHEMA_ENV = "SHOPCART_WAREHOUSE_SCHEMA"
DEFAULT_SCHEMA = "shopcart"
BATCH_SIZE = 5000

# DuckDB type -> Postgres type. Unknown types fall back to TEXT.
TYPE_MAP = {
    "INTEGER": "BIGINT",
    "BIGINT": "BIGINT",
    "SMALLINT": "SMALLINT",
    "DOUBLE": "DOUBLE PRECISION",
    "REAL": "REAL",
    "FLOAT": "DOUBLE PRECISION",
    "VARCHAR": "TEXT",
    "TEXT": "TEXT",
    "CHAR": "TEXT",
    "TIMESTAMP": "TIMESTAMP",
    "TIMESTAMPTZ": "TIMESTAMPTZ",
    "DATE": "DATE",
    "BOOLEAN": "BOOLEAN",
}
UNKNOWN_TYPE = "TEXT"


def connect(dsn: str) -> psycopg.Connection:
    """Connect with autocommit so DDL and COPY persist immediately."""
    connection = psycopg.connect(dsn)
    connection.autocommit = True
    return connection


def warehouse_dsn() -> str:
    dsn = os.environ.get(DSN_ENV)
    if not dsn:
        raise ValueError(f"{DSN_ENV} is not set")
    return dsn


def warehouse_schema() -> str:
    return os.environ.get(SCHEMA_ENV) or DEFAULT_SCHEMA


def quote_ident(name: str) -> str:
    """Quote a SQL identifier, escaping embedded double quotes."""
    return '"' + name.replace('"', '""') + '"'


def duckdb_type_to_postgres(dtype: str) -> str:
    return TYPE_MAP.get(dtype.strip(), UNKNOWN_TYPE)


def dataset_specs(
    month: str = DEFAULT_MONTH,
    include_silver: bool = False,
    include_quarantine: bool = False,
) -> list[tuple[str, Path]]:
    """Return ``(table_name, source_path)`` pairs for the selected layers.

    Bronze and the Gold models are always loaded; silver and quarantine are
    opt-in via flags.
    """
    paths = resolve_paths(parse_month(month))
    specs: list[tuple[str, Path]] = [("bronze", paths.raw)]
    if include_silver:
        specs.append(("silver", paths.silver))
    if include_quarantine:
        specs.append(("quarantine", paths.quarantine))
    for model in paths.gold_models:
        specs.append((model.name, model.output))
    return specs


def source_schema(con: duckdb.DuckDBPyConnection, path: Path) -> list[tuple[str, str]]:
    """Describe a Parquet source and return ``(column, duckdb_type)`` pairs."""
    rows = con.execute(
        "DESCRIBE SELECT * FROM read_parquet(?)", [str(path)]
    ).fetchall()
    if not rows:
        raise ValueError(f"No columns found for {path}")
    return [(row[0], row[1]) for row in rows]


def table_ddl(schema: str, table: str, columns: list[tuple[str, str]]) -> str:
    """Build a ``CREATE TABLE IF NOT EXISTS`` statement for one dataset."""
    column_defs = ", ".join(
        f"{quote_ident(name)} {duckdb_type_to_postgres(dtype)}"
        for name, dtype in columns
    )
    return f"CREATE TABLE IF NOT EXISTS {quote_ident(schema)}.{quote_ident(table)} ({column_defs})"


def normalize_type_name(dtype: str) -> str:
    """Normalise a Postgres information_schema type name.

    Postgres reports ``TIMESTAMP`` as ``TIMESTAMP WITHOUT TIME ZONE``;
    compare type names case-insensitively.
    """
    value = str(dtype).strip().upper()
    suffix = " WITHOUT TIME ZONE"
    if value.endswith(suffix):
        value = value[: -len(suffix)]
    return value


def table_full_name(schema: str, table: str) -> str:
    return f"{quote_ident(schema)}.{quote_ident(table)}"


def ensure_schema(pg: psycopg.Connection, schema: str) -> None:
    pg.execute(f"CREATE SCHEMA IF NOT EXISTS {quote_ident(schema)}")


def create_table_if_missing(
    pg: psycopg.Connection, schema: str, table: str, columns: list[tuple[str, str]]
) -> None:
    statement = table_ddl(schema, table, columns)
    try:
        pg.execute(statement)
    except psycopg.errors.DuplicateTableError:
        # The table already exists; verify its columns match the source.
        existing = pg.execute(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = %s",
            [schema, table],
        ).fetchall()
        expected = [(name, duckdb_type_to_postgres(dtype)) for name, dtype in columns]
        found = sorted((name, normalize_type_name(data_type)) for name, data_type in existing)
        if found != sorted(expected):
            raise ValueError(f"Table {table} exists with a different schema")


def count_source(con: duckdb.DuckDBPyConnection, path: Path) -> int:
    return con.execute(
        "SELECT COUNT(*) FROM read_parquet(?)", [str(path)]
    ).fetchone()[0]


def count_table(pg: psycopg.Connection, schema: str, table: str) -> int:
    row = pg.execute(
        f"SELECT COUNT(*) FROM {table_full_name(schema, table)}"
    ).fetchone()
    return row[0]


def iter_csv_chunks(
    con: duckdb.DuckDBPyConnection, path: Path, batch_size: int = BATCH_SIZE
):
    """Yield CSV text chunks for the rows of a Parquet source."""
    result = con.execute(f"SELECT * FROM read_parquet(?)", [str(path)])
    while True:
        batch = result.fetchmany(batch_size)
        if not batch:
            break
        buffer = io.StringIO()
        writer = csv.writer(buffer)
        for row in batch:
            writer.writerow(["" if value is None else value for value in row])
        yield buffer.getvalue()


def load_dataset(
    pg: psycopg.Connection,
    con: duckdb.DuckDBPyConnection,
    path: Path,
    table: str,
    schema: str,
) -> tuple[int, int]:
    """Create the table for ``path`` if missing, truncate, load and verify.

    Returns ``(source_rows, loaded_rows)``.
    """
    columns = source_schema(con, path)
    create_table_if_missing(pg, schema, table, columns)
    pg.execute(f"TRUNCATE TABLE {table_full_name(schema, table)}")
    full_name = table_full_name(schema, table)
    cursor = pg.cursor()
    with cursor.copy(f"COPY {full_name} FROM STDIN WITH (FORMAT CSV, NULL '')") as copy:
        for chunk in iter_csv_chunks(con, path):
            copy.write(chunk)
    source_rows = count_source(con, path)
    loaded_rows = count_table(pg, schema, table)
    if source_rows != loaded_rows:
        raise ValueError(
            f"Row count mismatch for {table}: source={source_rows} loaded={loaded_rows}"
        )
    return source_rows, loaded_rows


def load_datasets(
    dsn: str,
    schema: str = DEFAULT_SCHEMA,
    month: str = DEFAULT_MONTH,
    include_silver: bool = False,
    include_quarantine: bool = False,
) -> dict[str, tuple[int, int]]:
    """Load every selected dataset into the warehouse.

    Returns a mapping of table name to ``(source_rows, loaded_rows)``.
    """
    pg = connect(dsn)
    try:
        ensure_schema(pg, schema)
        duckdb_con = duckdb.connect()
        try:
            loaded: dict[str, tuple[int, int]] = {}
            for name, path in dataset_specs(
                month, include_silver=include_silver, include_quarantine=include_quarantine
            ):
                if not path.exists():
                    logger.warning("Skipping missing dataset %s (%s)", name, path)
                    continue
                rows = load_dataset(pg, duckdb_con, path, name, schema)
                loaded[name] = rows
                logger.info(
                    "Loaded %s: %s rows", table_full_name(schema, name), rows[0]
                )
            return loaded
        finally:
            duckdb_con.close()
    finally:
        pg.close()


def check_warehouse(
    dsn: str,
    schema: str = DEFAULT_SCHEMA,
    month: str = DEFAULT_MONTH,
    include_silver: bool = False,
    include_quarantine: bool = False,
) -> bool:
    """Verify that every selected dataset table exists with the source row count.

    Returns ``True`` when all checks pass; otherwise logs mismatches.
    """
    pg = connect(dsn)
    try:
        ensure_schema(pg, schema)
        duckdb_con = duckdb.connect()
        try:
            ok = True
            for name, path in dataset_specs(
                month, include_silver=include_silver, include_quarantine=include_quarantine
            ):
                exists = pg.execute(
                    "SELECT COUNT(*) FROM information_schema.tables "
                    "WHERE table_schema = %s AND table_name = %s",
                    [schema, name],
                ).fetchone()[0]
                if not exists:
                    logger.error("Missing warehouse table: %s", name)
                    ok = False
                    continue
                columns = source_schema(duckdb_con, path)
                expected = [(name_, duckdb_type_to_postgres(dtype)) for name_, dtype in columns]
                existing = pg.execute(
                    "SELECT column_name, data_type FROM information_schema.columns "
                    "WHERE table_schema = %s AND table_name = %s",
                    [schema, name],
                ).fetchall()
                found = sorted((name, normalize_type_name(data_type)) for name, data_type in existing)
                if found != sorted(expected):
                    logger.error("Column mismatch for warehouse table %s", name)
                    ok = False
                    continue
                source_rows = count_source(duckdb_con, path)
                loaded_rows = count_table(pg, schema, name)
                if source_rows != loaded_rows:
                    logger.error(
                        "Row count mismatch for %s: source=%s loaded=%s",
                        name, source_rows, loaded_rows,
                    )
                    ok = False
                else:
                    logger.info("Warehouse table %s verified: %s rows", name, loaded_rows)
            return ok
        finally:
            duckdb_con.close()
    finally:
        pg.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Load cataloged Parquet datasets into a Postgres warehouse."
    )
    parser.add_argument(
        "--month",
        default=DEFAULT_MONTH,
        help="Dataset month in YYYY-MM format (default: %(default)s)",
    )
    parser.add_argument("--dsn", default=None, help="Postgres DSN (default: $%s)" % DSN_ENV)
    parser.add_argument("--schema", default=None, help="Warehouse schema (default: $%s or %s)" % (SCHEMA_ENV, DEFAULT_SCHEMA))
    parser.add_argument("--include-silver", action="store_true", help="Also load the Silver layer")
    parser.add_argument("--include-quarantine", action="store_true", help="Also load the Quarantine layer")
    parser.add_argument("--check", action="store_true", help="Only verify existing tables and counts")
    parser.add_argument(
        "--log-level",
        default=DEFAULT_LOG_LEVEL,
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        help="Logging verbosity (default: %(default)s)",
    )
    args = parser.parse_args(argv)
    configure_logging(args.log_level)

    try:
        dsn = args.dsn or warehouse_dsn()
        schema = args.schema or warehouse_schema()
        if args.check:
            ok = check_warehouse(dsn, schema, args.month, args.include_silver, args.include_quarantine)
            if not ok:
                logger.error("Warehouse check failed")
                return 1
            logger.info("Warehouse check passed")
            return 0
        loaded = load_datasets(
            dsn,
            schema,
            month=args.month,
            include_silver=args.include_silver,
            include_quarantine=args.include_quarantine,
        )
        logger.info("Warehouse loaded %d dataset(s)", len(loaded))
        for name, (source_rows, loaded_rows) in loaded.items():
            logger.info("%s: %s rows", name, loaded_rows)
        return 0
    except Exception as error:
        logger.error("WAREHOUSE FAILED: %s", error)
        return 1


if __name__ == "__main__":
    sys.exit(main())
