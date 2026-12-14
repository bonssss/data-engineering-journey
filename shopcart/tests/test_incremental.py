import duckdb

from scripts.config import INITIAL_WATERMARK, LOOKBACK_ENV
from scripts.incremental import (
    ROW_KEY_COLUMNS,
    hash_expression,
    max_pickup,
    merge_silver,
    watermark_for_run,
)


def write_rows(path, rows):
    """Write rows of integers into a Parquet with the full Silver key schema."""
    columns = ROW_KEY_COLUMNS + ("is_negative_fare",)
    connection = duckdb.connect()
    try:
        schema = ", ".join(f'"{name}" INTEGER' for name in columns)
        connection.execute(f"CREATE TABLE rows ({schema})")
        placeholders = ", ".join("?" for _ in columns)
        connection.executemany(
            f"INSERT INTO rows VALUES ({placeholders})", rows
        )
        connection.execute(
            f"COPY rows TO '{path.as_posix()}' (FORMAT PARQUET)"
        )
    finally:
        connection.close()


def base_row(vendor=1):
    return (vendor,) + (1,) * (len(ROW_KEY_COLUMNS) - 1) + (0,)


def test_hash_expression_covers_all_key_columns_and_handles_nulls():
    expression = hash_expression("s.")
    for name in ROW_KEY_COLUMNS:
        assert f's."{name}"' in expression

    columns = ROW_KEY_COLUMNS + ("is_negative_fare",)
    con = duckdb.connect()
    try:
        schema = ", ".join(f'"{name}" INTEGER' for name in columns)
        con.execute(f"CREATE TABLE rows ({schema})")
        nulls = ", ".join("NULL" for _ in columns)
        con.execute(f"INSERT INTO rows VALUES ({nulls})")
        value = con.execute(f"SELECT {hash_expression()} FROM rows").fetchone()[0]
    finally:
        con.close()
    assert isinstance(value, int)


def test_merge_preserves_duplicates_and_adds_only_new_rows(tmp_path):
    existing = tmp_path / "silver.parquet"
    slice_path = tmp_path / "slice.parquet"

    # Two identical rows plus one different row already in Silver.
    write_rows(existing, [base_row(1), base_row(1), base_row(2)])
    # The same three rows (one fewer duplicate) plus a genuinely new value.
    write_rows(slice_path, [base_row(1), base_row(2), base_row(3)])

    con = duckdb.connect()
    try:
        inserted = merge_silver(con, existing, slice_path, existing)
    finally:
        con.close()

    rows = duckdb.connect().execute(
        "SELECT \"VendorID\", COUNT(*) FROM read_parquet(?) GROUP BY 1 ORDER BY 1",
        [str(existing)],
    ).fetchall()
    assert inserted == 1
    assert rows == [(1, 2), (2, 1), (3, 1)]


def test_watermark_modes(monkeypatch):
    monkeypatch.delenv(LOOKBACK_ENV, raising=False)
    assert watermark_for_run(None) == (INITIAL_WATERMARK, False)
    assert watermark_for_run(None, full_refresh=True) == (INITIAL_WATERMARK, False)
    assert watermark_for_run(None, backfill_from="2025-01-01 00:00:00") == (
        "2025-01-01 00:00:00",
        False,
    )
    assert watermark_for_run("2025-02-01T00:00:44") == (
        "2025-01-25 00:00:44",
        True,
    )

    monkeypatch.setenv(LOOKBACK_ENV, "1")
    assert watermark_for_run("2025-02-01T00:00:44") == (
        "2025-01-31 00:00:44",
        True,
    )


def test_max_pickup_reads_latest_timestamp(tmp_path):
    path = tmp_path / "silver.parquet"
    con = duckdb.connect()
    con.execute(
        f"""
        COPY (
            SELECT * FROM (VALUES
                (TIMESTAMP '2025-01-01 00:00:00'),
                (TIMESTAMP '2025-01-31 23:59:59')
            ) t(tpep_pickup_datetime)
        ) TO '{path.as_posix()}' (FORMAT PARQUET)
        """
    )
    assert max_pickup(con, path).isoformat() == "2025-01-31T23:59:59"
    con.close()
