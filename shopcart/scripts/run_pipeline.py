"""Orchestrate the Bronze -> Silver -> Gold pipeline for one monthly dataset."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import duckdb

# Allow both ``python scripts/run_pipeline.py`` and ``python -m scripts.run_pipeline``.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.config import (  # noqa: E402
    DEFAULT_MONTH,
    render_sql,
    resolve_paths,
)


def run_pipeline(month: str = DEFAULT_MONTH, ingest: bool = False) -> None:
    paths = resolve_paths(month)
    print(f"Starting NYC Taxi Data Pipeline for {paths.month}...")

    if ingest:
        from scripts.ingest import ensure_raw

        ensure_raw(paths.month)

    # 1. Validate input files
    for file in [paths.raw, paths.silver_sql, paths.gold_sql]:
        if not file.exists():
            raise FileNotFoundError(f"Required file not found: {file}")

    paths.silver.parent.mkdir(parents=True, exist_ok=True)
    paths.gold.parent.mkdir(parents=True, exist_ok=True)

    print("Required files found.")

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
        print("\nRunning Silver transformation...")
        con.execute(silver_sql)
        print("Silver transformation completed.")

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
        print("\nRunning Gold transformation...")
        con.execute(gold_sql)
        print("Gold transformation completed.")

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

        # 7. Print report
        print("\n========== PIPELINE REPORT ==========")
        print(f"Month: {paths.month}")

        print("\nBRONZE")
        print(f"Source file:          {paths.raw.name}")
        print(f"Source records:       {source_count:,}")

        print("\nSILVER")
        print(f"Silver file:          {paths.silver.name}")
        print(f"Silver records:       {silver_count:,}")
        print(f"Missing passengers:   {missing:,}")
        print(f"Negative fares:       {negative:,}")
        print(f"Invalid distances:    {invalid_distance:,}")
        print(f"Invalid times:        {invalid_time:,}")
        print(
            f"Silver file size:     "
            f"{paths.silver.stat().st_size / (1024 * 1024):.2f} MB"
        )

        print("\nGOLD")
        print(f"Gold file:            {paths.gold.name}")
        print(f"Summary days:         {total_days:,}")
        print(f"Aggregated trips:     {gold_trip_count:,}")
        print(
            f"Gold file size:       "
            f"{paths.gold.stat().st_size / (1024 * 1024):.2f} MB"
        )

        print("\n=====================================")
        print("Pipeline completed successfully!")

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
    args = parser.parse_args(argv)

    try:
        run_pipeline(month=args.month, ingest=args.ingest)
        return 0
    except Exception as error:
        print(f"\nPIPELINE FAILED: {error}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
