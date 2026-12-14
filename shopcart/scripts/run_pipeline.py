"""Orchestrate the Bronze -> Silver -> Gold pipeline for one monthly dataset."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import duckdb

# Allow both ``python scripts/run_pipeline.py`` and ``python -m scripts.run_pipeline``.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.config import (  # noqa: E402
    DEFAULT_LOG_LEVEL,
    DEFAULT_MONTH,
    render_sql,
    resolve_paths,
)
from scripts.logging_config import configure_logging, get_logger  # noqa: E402

logger = get_logger(__name__)


def run_pipeline(
    month: str = DEFAULT_MONTH,
    ingest: bool = False,
    log_level: str = DEFAULT_LOG_LEVEL,
) -> None:
    configure_logging(log_level)
    paths = resolve_paths(month)
    logger.info("Starting NYC Taxi Data Pipeline for %s...", paths.month)

    if ingest:
        from scripts.ingest import ensure_raw

        ensure_raw(paths.month)

    # 1. Validate input files
    for file in [paths.raw, paths.silver_sql, paths.gold_sql]:
        if not file.exists():
            raise FileNotFoundError(f"Required file not found: {file}")

    paths.silver.parent.mkdir(parents=True, exist_ok=True)
    paths.gold.parent.mkdir(parents=True, exist_ok=True)

    logger.info("Required files found.")

    # 2. Connect to DuckDB
    con = duckdb.connect()

    try:
        silver_sql = render_sql(
            paths.silver_sql,
            __RAW_PATH__=paths.raw,
            __SILVER_PATH__=paths.silver,
        )
        gold_sql = render_sql(
            paths.gold_sql,
            __SILVER_PATH__=paths.silver,
            __GOLD_PATH__=paths.gold,
        )

        # 3. Build Silver
        logger.info("Running Silver transformation...")
        con.execute(silver_sql)
        logger.info("Silver transformation completed.")

        # 4. Validate Silver
        silver_result = con.execute(
            """
            SELECT
                COUNT(*) AS total_records,
                COUNT(*) FILTER (
                    WHERE is_missing_passenger_count
                ) AS missing_passengers,
                COUNT(*) FILTER (
                    WHERE is_negative_fare
                ) AS negative_fares,
                COUNT(*) FILTER (
                    WHERE is_invalid_distance
                ) AS invalid_distances,
                COUNT(*) FILTER (
                    WHERE is_invalid_time
                ) AS invalid_times
            FROM read_parquet(?)
            """,
            [str(paths.silver)],
        ).fetchone()

        (
            silver_count,
            missing,
            negative,
            invalid_distance,
            invalid_time,
        ) = silver_result

        source_count = con.execute(
            "SELECT COUNT(*) FROM read_parquet(?)", [str(paths.raw)]
        ).fetchone()[0]

        if silver_count != source_count:
            raise ValueError(
                f"Silver record mismatch! "
                f"Source: {source_count}, Silver: {silver_count}"
            )

        # 5. Build Gold
        logger.info("Running Gold transformation...")
        con.execute(gold_sql)
        logger.info("Gold transformation completed.")

        # 6. Validate Gold. The Gold model excludes null pickup timestamps,
        # so compare against that population rather than all Silver records.
        gold_result = con.execute(
            """
            SELECT
                COUNT(*) AS total_days,
                SUM(total_trips) AS total_gold_trips
            FROM read_parquet(?)
            """,
            [str(paths.gold)],
        ).fetchone()

        total_days, gold_trip_count = gold_result
        expected_gold_trips = con.execute(
            """
            SELECT COUNT(*)
            FROM read_parquet(?)
            WHERE tpep_pickup_datetime IS NOT NULL
            """,
            [str(paths.silver)],
        ).fetchone()[0]

        if gold_trip_count != expected_gold_trips:
            raise ValueError(
                f"Gold record mismatch! "
                f"Silver (dated): {expected_gold_trips}, Gold: {gold_trip_count}"
            )

        # 7. Report
        logger.info("========== PIPELINE REPORT ==========")
        logger.info("Month: %s", paths.month)

        logger.info("BRONZE")
        logger.info("Source file:          %s", paths.raw.name)
        logger.info("Source records:       %s", f"{source_count:,}")

        logger.info("SILVER")
        logger.info("Silver file:          %s", paths.silver.name)
        logger.info("Silver records:       %s", f"{silver_count:,}")
        logger.info("Missing passengers:   %s", f"{missing:,}")
        logger.info("Negative fares:       %s", f"{negative:,}")
        logger.info("Invalid distances:    %s", f"{invalid_distance:,}")
        logger.info("Invalid times:        %s", f"{invalid_time:,}")
        logger.info(
            "Silver file size:     %.2f MB",
            paths.silver.stat().st_size / (1024 * 1024),
        )

        logger.info("GOLD")
        logger.info("Gold file:            %s", paths.gold.name)
        logger.info("Summary days:         %s", f"{total_days:,}")
        logger.info("Aggregated trips:     %s", f"{gold_trip_count:,}")
        logger.info(
            "Gold file size:       %.2f MB",
            paths.gold.stat().st_size / (1024 * 1024),
        )

        logger.info("=====================================")
        logger.info("Pipeline completed successfully!")

    finally:
        con.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run the medallion pipeline for a monthly NYC TLC dataset."
    )
    parser.add_argument(
        "--month",
        default=DEFAULT_MONTH,
        help="Dataset month in YYYY-MM format (default: %(default)s)",
    )
    parser.add_argument(
        "--ingest",
        action="store_true",
        help="Download the raw dataset first if it is missing",
    )
    parser.add_argument(
        "--log-level",
        default=DEFAULT_LOG_LEVEL,
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        help="Logging verbosity (default: %(default)s)",
    )
    args = parser.parse_args(argv)

    try:
        run_pipeline(month=args.month, ingest=args.ingest, log_level=args.log_level)
        return 0
    except Exception as error:
        logger.error("PIPELINE FAILED: %s", error)
        return 1


if __name__ == "__main__":
    sys.exit(main())
