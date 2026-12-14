
from pathlib import Path
import duckdb
import os
import sys

# Project paths
BASE_DIR = Path(__file__).resolve().parent.parent

RAW_FILE = BASE_DIR / "data/raw/yellow_tripdata_2025-01.parquet"

SILVER_FILE = (
    BASE_DIR / "data/processed/"
    "yellow_tripdata_2025-01_quality.parquet"
)

GOLD_FILE = BASE_DIR / "data/gold/daily_trip_summary.parquet"

SILVER_SQL = BASE_DIR / "scripts/02_quality_check.sql"
GOLD_SQL = BASE_DIR / "sql/gold/01_daily_trip_summary.sql"


def run_pipeline():
    print("Starting NYC Taxi Data Pipeline...")

    # 1. Validate input files
    for file in [RAW_FILE, SILVER_SQL, GOLD_SQL]:
        if not file.exists():
            raise FileNotFoundError(f"Required file not found: {file}")

    # Ensure output directories exist
    SILVER_FILE.parent.mkdir(parents=True, exist_ok=True)
    GOLD_FILE.parent.mkdir(parents=True, exist_ok=True)

    # SQL files currently use paths relative to the project root
    os.chdir(BASE_DIR)

    print("Required files found.")

    # 2. Connect to DuckDB
    con = duckdb.connect()

    try:
        # 3. Build Silver
        print("\nRunning Silver transformation...")

        con.execute(SILVER_SQL.read_text())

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
            [str(SILVER_FILE)]
        ).fetchone()

        (
            silver_count,
            missing,
            negative,
            invalid_distance,
            invalid_time
        ) = silver_result

        source_count = con.execute(
            "SELECT COUNT(*) FROM read_parquet(?)",
            [str(RAW_FILE)]
        ).fetchone()[0]

        if silver_count != source_count:
            raise ValueError(
                f"Silver record mismatch! "
                f"Source: {source_count}, Silver: {silver_count}"
            )

        # 5. Build Gold
        print("\nRunning Gold transformation...")

        con.execute(GOLD_SQL.read_text())

        print("Gold transformation completed.")

        # 6. Validate Gold
        gold_result = con.execute(
            """
            SELECT
                COUNT(*) AS total_days,
                SUM(total_trips) AS total_gold_trips
            FROM read_parquet(?)
            """,
            [str(GOLD_FILE)]
        ).fetchone()

        total_days, gold_trip_count = gold_result

        if gold_trip_count != silver_count:
            raise ValueError(
                f"Gold record mismatch! "
                f"Silver: {silver_count}, Gold: {gold_trip_count}"
            )

        # 7. Print report
        print("\n========== PIPELINE REPORT ==========")

        print("\nBRONZE")
        print(f"Source records:       {source_count:,}")

        print("\nSILVER")
        print(f"Silver records:       {silver_count:,}")
        print(f"Missing passengers:   {missing:,}")
        print(f"Negative fares:       {negative:,}")
        print(f"Invalid distances:    {invalid_distance:,}")
        print(f"Invalid times:        {invalid_time:,}")
        print(
            f"Silver file size:     "
            f"{SILVER_FILE.stat().st_size / (1024 * 1024):.2f} MB"
        )

        print("\nGOLD")
        print(f"Summary days:         {total_days:,}")
        print(f"Aggregated trips:     {gold_trip_count:,}")
        print(
            f"Gold file size:       "
            f"{GOLD_FILE.stat().st_size / (1024 * 1024):.2f} MB"
        )

        print("\n=====================================")
        print("Pipeline completed successfully!")

    finally:
        con.close()


if __name__ == "__main__":
    try:
        run_pipeline()
    except Exception as error:
        print(f"\nPIPELINE FAILED: {error}")
        sys.exit(1)
