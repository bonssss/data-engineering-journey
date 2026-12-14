"""Incremental Silver loading: watermark filtering and duplicate-safe merge."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

import duckdb

from scripts.config import INITIAL_WATERMARK, lookback_days

# Natural key columns copied verbatim from the TLC source. A hash over all of
# them identifies a row value; occurrence numbers preserve genuine duplicate
# multiplicity instead of collapsing it.
ROW_KEY_COLUMNS = (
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
)


def hash_expression(alias: str = "") -> str:
    columns = ", ".join(f'{alias}"{name}"' for name in ROW_KEY_COLUMNS)
    return f"hash({columns})"


def watermark_for_run(
    watermark: str | None,
    *,
    backfill_from: str | None = None,
    full_refresh: bool = False,
) -> tuple[str, bool]:
    """Return the SQL watermark and whether this run is incremental.

    Non-incremental runs replay the whole source; incremental runs look back a
    configurable number of days to capture late-arriving records.
    """
    if full_refresh:
        return INITIAL_WATERMARK, False
    if backfill_from:
        return backfill_from, False
    if not watermark:
        return INITIAL_WATERMARK, False

    last = datetime.fromisoformat(watermark)
    effective = last - timedelta(days=lookback_days())
    return effective.strftime("%Y-%m-%d %H:%M:%S"), True


def max_pickup(con: duckdb.DuckDBPyConnection, silver_path: Path) -> datetime | None:
    return con.execute(
        "SELECT MAX(tpep_pickup_datetime) FROM read_parquet(?)",
        [str(silver_path)],
    ).fetchone()[0]


def merge_silver(
    con: duckdb.DuckDBPyConnection,
    existing: Path,
    slice_path: Path,
    destination: Path,
) -> int:
    """Merge a newly enriched slice into Silver; return inserted row count.

    Duplicate multiplicity is preserved: a source row already present in
    Silver is only added again when the slice contains more occurrences than
    Silver already holds.
    """
    if not existing.exists():
        slice_path.replace(destination)
        return con.execute(
            "SELECT COUNT(*) FROM read_parquet(?)", [str(destination)]
        ).fetchone()[0]

    before = con.execute(
        "SELECT COUNT(*) FROM read_parquet(?)", [str(existing)]
    ).fetchone()[0]
    temporary = destination.with_suffix(".merge.parquet")
    old_hash = hash_expression()
    new_hash = hash_expression("s.")

    statement = f"""
        COPY (
            WITH old_counts AS (
                SELECT {old_hash} AS row_hash, COUNT(*) AS occurrences
                FROM read_parquet(?)
                GROUP BY row_hash
            ),
            new_keyed AS (
                SELECT
                    s.*,
                    {new_hash} AS row_hash,
                    ROW_NUMBER() OVER (
                        PARTITION BY {new_hash} ORDER BY {new_hash}
                    ) AS occurrence
                FROM read_parquet(?) s
            ),
            to_add AS (
                SELECT n.* EXCLUDE (row_hash, occurrence)
                FROM new_keyed n
                LEFT JOIN old_counts o USING (row_hash)
                WHERE n.occurrence > COALESCE(o.occurrences, 0)
            )
            SELECT * FROM read_parquet(?)
            UNION ALL BY NAME
            SELECT * FROM to_add
        ) TO '{temporary.as_posix()}' (FORMAT PARQUET)
    """
    try:
        con.execute(statement, [str(existing), str(slice_path), str(existing)])
        temporary.replace(destination)
    finally:
        if temporary.exists():
            temporary.unlink()

    after = con.execute(
        "SELECT COUNT(*) FROM read_parquet(?)", [str(destination)]
    ).fetchone()[0]
    return after - before
