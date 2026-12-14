"""Schema contract for the NYC TLC Yellow Taxi source Parquet files.

Required columns must exist with compatible types. New columns are allowed and
recorded as schema evolution; removing or retyping a required column fails the
run before it can corrupt Silver.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from dataclasses import dataclass
from pathlib import Path

import duckdb

# Allow both ``python scripts/schema_contract.py`` and ``python -m scripts.schema_contract``.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.config import DEFAULT_LOG_LEVEL, DEFAULT_MONTH, resolve_paths  # noqa: E402
from scripts.logging_config import configure_logging, get_logger  # noqa: E402

logger = get_logger(__name__)
CONTRACT_ENV = "SHOPCART_SCHEMA_CONTRACT"

EXPECTED_COLUMNS = {
    "VendorID": "INTEGER",
    "tpep_pickup_datetime": "TIMESTAMP",
    "tpep_dropoff_datetime": "TIMESTAMP",
    "passenger_count": "BIGINT",
    "trip_distance": "DOUBLE",
    "RatecodeID": "BIGINT",
    "store_and_fwd_flag": "VARCHAR",
    "PULocationID": "INTEGER",
    "DOLocationID": "INTEGER",
    "payment_type": "BIGINT",
    "fare_amount": "DOUBLE",
    "extra": "DOUBLE",
    "mta_tax": "DOUBLE",
    "tip_amount": "DOUBLE",
    "tolls_amount": "DOUBLE",
    "improvement_surcharge": "DOUBLE",
    "total_amount": "DOUBLE",
    "congestion_surcharge": "DOUBLE",
    "Airport_fee": "DOUBLE",
    "cbd_congestion_fee": "DOUBLE",
}

# Safe widenings that keep all downstream arithmetic valid.
COMPATIBLE_WIDENING = {
    "INTEGER": {"BIGINT", "DOUBLE"},
    "BIGINT": {"DOUBLE"},
    "FLOAT": {"DOUBLE"},
    "TIMESTAMP": {"TIMESTAMPTZ"},
}


class SchemaContractError(ValueError):
    """Raised when the source schema violates the contract."""


@dataclass(frozen=True)
class SchemaReport:
    observed: dict[str, str]
    missing: tuple[str, ...]
    incompatible: tuple[tuple[str, str, str], ...]
    added: tuple[str, ...]

    @property
    def ok(self) -> bool:
        return not self.missing and not self.incompatible

    def describe(self) -> str:
        problems = []
        if self.missing:
            problems.append(f"missing columns: {', '.join(self.missing)}")
        if self.incompatible:
            problems.append(
                "incompatible types: "
                + ", ".join(
                    f"{name} (expected {expected}, got {observed})"
                    for name, expected, observed in self.incompatible
                )
            )
        return "; ".join(problems) if problems else "schema contract satisfied"


def load_contract(path: Path | None = None) -> dict[str, str]:
    """Load the built-in contract or a JSON override from ``SHOPCART_SCHEMA_CONTRACT``."""
    override = Path(path) if path is not None else None
    if override is None and os.environ.get(CONTRACT_ENV):
        override = Path(os.environ[CONTRACT_ENV])
    if override is None:
        return dict(EXPECTED_COLUMNS)

    payload = json.loads(Path(override).read_text())
    columns = payload.get("columns", payload) if isinstance(payload, dict) else None
    if not isinstance(columns, dict) or not columns:
        raise ValueError(f"Invalid schema contract in {override}")
    return {str(name): str(kind).upper() for name, kind in columns.items()}


def types_compatible(expected: str, observed: str) -> bool:
    return expected == observed or observed in COMPATIBLE_WIDENING.get(expected, set())


def validate_schema(
    path: Path,
    con: duckdb.DuckDBPyConnection | None = None,
    contract: Path | None = None,
) -> SchemaReport:
    """Compare a Parquet file's schema against the contract."""
    expected = load_contract(contract)
    owns_connection = con is None
    connection = con if con is not None else duckdb.connect()
    try:
        rows = connection.execute(
            "DESCRIBE SELECT * FROM read_parquet(?)", [str(path)]
        ).fetchall()
    finally:
        if owns_connection:
            connection.close()

    observed = {row[0]: str(row[1]).upper() for row in rows}
    missing = tuple(name for name in expected if name not in observed)
    added = tuple(name for name in observed if name not in expected)
    incompatible = tuple(
        (name, expected[name], observed[name])
        for name in expected
        if name in observed and not types_compatible(expected[name], observed[name])
    )
    return SchemaReport(
        observed=observed,
        missing=missing,
        incompatible=incompatible,
        added=added,
    )


def check_schema(
    path: Path,
    con: duckdb.DuckDBPyConnection | None = None,
    contract: Path | None = None,
) -> SchemaReport:
    """Validate and raise ``SchemaContractError`` on a hard violation."""
    report = validate_schema(path, con=con, contract=contract)
    if not report.ok:
        raise SchemaContractError(report.describe())
    if report.added:
        logger.warning("Schema evolution - new columns: %s", ", ".join(report.added))
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Validate a monthly raw dataset against the source schema contract."
    )
    parser.add_argument(
        "--month",
        default=DEFAULT_MONTH,
        help="Dataset month in YYYY-MM format (default: %(default)s)",
    )
    parser.add_argument(
        "--contract",
        default=None,
        help="JSON contract override (default: %(default)s env or built-in)",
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
        path = resolve_paths(args.month).raw
        if not path.exists():
            raise FileNotFoundError(f"Raw file not found: {path}")
        report = check_schema(path, contract=args.contract)
        logger.info("Schema OK: %s", path)
        if report.added:
            logger.info("New columns recorded: %s", ", ".join(report.added))
        return 0
    except Exception as error:
        logger.error("SCHEMA CHECK FAILED: %s", error)
        return 1


if __name__ == "__main__":
    sys.exit(main())
