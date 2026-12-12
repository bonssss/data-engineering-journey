
from pathlib import Path
import duckdb
import sys

# Project paths
BASE_DIR = Path(__file__).resolve().parent.parent

RAW_FILE = (
    BASE_DIR / "data/raw/yellow_tripdata_2025-01.parquet"
)

SILVER_FILE = (
    BASE_DIR / "data/processed/"
    "yellow_tripdata_2025-01_quality.parquet"
)

SQL_FILE = BASE_DIR / "scripts/02_quality_check.sql"


def run_pipeline():
    print("Starting NYC Taxi Data Pipeline...")

    # 1. Check input files
    if not RAW_FILE.exists():
        raise FileNotFoundError(f"Raw file not found: {RAW_FILE}")

    if not SQL_FILE.exists():
        raise FileNotFoundError(f"SQL file not found: {SQL_FILE}")

    print("Raw dataset found.")

    # 2. Connect to DuckDB
    con = duckdb.connect()

    try:
        # 3. Execute transformation
        print("Running Silver transformation...")

        sql = SQL_FILE.read_text()
        con.execute(sql)

        print("Transformation completed.")

        # 4. Validate the output
        result = con.execute(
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

        total, missing, negative, invalid_distance, invalid_time = result

        # 5. Check record preservation
        source_count = con.execute(
            "SELECT COUNT(*) FROM read_parquet(?)",
            [str(RAW_FILE)]
        ).fetchone()[0]

        if total != source_count:
            raise ValueError(
                f"Record mismatch! Source: {source_count}, "
                f"Silver: {total}"
            )

        # 6. Print report
        print("\n========== PIPELINE REPORT ==========")
        print(f"Source records:       {source_count:,}")
        print(f"Silver records:       {total:,}")
        print(f"Missing passengers:   {missing:,}")
        print(f"Negative fares:       {negative:,}")
        print(f"Invalid distances:    {invalid_distance:,}")
        print(f"Invalid times:        {invalid_time:,}")
        print(f"Silver file size:     {SILVER_FILE.stat().st_size / (1024 * 1024):.2f} MB")
        print("=====================================")

        print("\nPipeline completed successfully!")

    finally:
        con.close()


if __name__ == "__main__":
    try:
        run_pipeline()
    except Exception as error:
        print(f"\nPIPELINE FAILED: {error}")
        sys.exit(1)
