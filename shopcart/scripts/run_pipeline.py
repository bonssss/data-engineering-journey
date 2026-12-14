"""Orchestrate Bronze -> Silver -> quality gate -> Quarantine -> Gold."""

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
    quality_limits,
    render_sql,
    resolve_paths,
)
from scripts.logging_config import configure_logging, get_logger  # noqa: E402
from scripts.quality_gate import evaluate_quality_gate  # noqa: E402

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

    # 1. Validate input files and prepare output directories
    required = [paths.raw, paths.silver_sql, paths.quarantine_sql]
    required.extend(model.sql for model in paths.gold_models)
    for file in required:
        if not file.exists():
            raise FileNotFoundError(f"Required file not found: {file}")

    for directory in [paths.silver.parent, paths.quarantine.parent, paths.gold.parent]:
        directory.mkdir(parents=True, exist_ok=True)

    logger.info("Required files found.")

    con = duckdb.connect()

    try:
        silver_sql = render_sql(
            paths.silver_sql,
            __RAW_PATH__=paths.raw,
            __SILVER_PATH__=paths.silver,
        )
        quarantine_sql = render_sql(
            paths.quarantine_sql,
            __SILVER_PATH__=paths.silver,
            __QUARANTINE_PATH__=paths.quarantine,
        )

        # 2. Build Silver
        logger.info("Running Silver transformation...")
        con.execute(silver_sql)
        logger.info("Silver transformation completed.")

        # 3. Validate Silver preservation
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

        # 4. Data quality gate: fail the run if critical defect rates regress.
        checks = evaluate_quality_gate(paths.silver, quality_limits(), con=con)
        for check in checks:
            logger.info(
                "DQ %-30s %10s / %s = %.4f%% (limit %.4f%%) %s",
                check.name,
                f"{check.violations:,}",
                f"{check.total:,}",
                check.rate * 100,
                check.limit * 100,
                "PASS" if check.passed else "FAIL",
            )
        failed = [check.name for check in checks if not check.passed]
        if failed:
            raise ValueError(f"Quality gate failed for: {', '.join(failed)}")

        # 5. Build Quarantine (isolation for investigation, never deletion).
        logger.info("Running Quarantine transformation...")
        con.execute(quarantine_sql)
        quarantined = con.execute(
            "SELECT COUNT(*) FROM read_parquet(?)", [str(paths.quarantine)]
        ).fetchone()[0]
        unexplained = con.execute(
            """
            SELECT COUNT(*)
            FROM read_parquet(?)
            WHERE quarantine_reasons IS NULL OR quarantine_reasons = ''
            """,
            [str(paths.quarantine)],
        ).fetchone()[0]
        if unexplained:
            raise ValueError(f"{unexplained} quarantined rows have no reason")
        logger.info(
            "Quarantine completed: %s records", f"{quarantined:,}"
        )

        # 6. Build and validate every Gold model.
        # Gold models exclude null pickup timestamps, so compare against that
        # population rather than all Silver records.
        expected_gold_trips = con.execute(
            """
            SELECT COUNT(*)
            FROM read_parquet(?)
            WHERE tpep_pickup_datetime IS NOT NULL
            """,
            [str(paths.silver)],
        ).fetchone()[0]

        gold_results = []
        for model in paths.gold_models:
            model_sql = render_sql(
                model.sql,
                __SILVER_PATH__=paths.silver,
                __GOLD_PATH__=model.output,
            )
            con.execute(model_sql)

            groups, trips = con.execute(
                "SELECT COUNT(*), SUM(total_trips) FROM read_parquet(?)",
                [str(model.output)],
            ).fetchone()
            if trips != expected_gold_trips:
                raise ValueError(
                    f"Gold mismatch in {model.name}: "
                    f"expected {expected_gold_trips}, got {trips}"
                )
            duplicates = con.execute(
                f"""
                SELECT COUNT(*)
                FROM (
                    SELECT "{model.key}" AS group_key
                    FROM read_parquet(?)
                    GROUP BY group_key
                    HAVING COUNT(*) > 1
                )
                """,
                [str(model.output)],
            ).fetchone()[0]
            if duplicates:
                raise ValueError(
                    f"Gold {model.name} has {duplicates} duplicate {model.key} values"
                )
            gold_results.append((model, groups, trips))
            logger.info(
                "Gold model %s: %s rows, %s trips",
                model.name,
                f"{groups:,}",
                f"{trips:,}",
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

        logger.info("QUARANTINE")
        logger.info("Quarantine file:      %s", paths.quarantine.name)
        logger.info("Quarantined records:  %s", f"{quarantined:,}")

        logger.info("GOLD")
        for model, groups, trips in gold_results:
            logger.info(
                "%-22s %5s rows, %s trips, %.2f MB",
                model.output.name,
                f"{groups:,}",
                f"{trips:,}",
                model.output.stat().st_size / (1024 * 1024),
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
