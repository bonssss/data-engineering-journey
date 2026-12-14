import pytest

from scripts.config import (
    gold_filename,
    parse_month,
    raw_filename,
    render_sql,
    resolve_paths,
    silver_filename,
    source_url,
)


def test_parse_month_accepts_valid_months():
    assert parse_month("2025-01") == "2025-01"
    assert parse_month("2024-12") == "2024-12"


@pytest.mark.parametrize("month", ["2025-13", "2025-00", "2025-1", "25-01", "2025/01", None])
def test_parse_month_rejects_invalid_months(month):
    with pytest.raises(ValueError, match="Invalid month"):
        parse_month(month)


def test_month_specific_filenames():
    assert raw_filename("2025-02") == "yellow_tripdata_2025-02.parquet"
    assert silver_filename("2025-02") == "yellow_tripdata_2025-02_quality.parquet"
    assert gold_filename("2025-02") == "daily_trip_summary_2025-02.parquet"


def test_resolve_paths_uses_requested_month():
    paths = resolve_paths("2025-02")
    assert paths.month == "2025-02"
    assert paths.raw.name == "yellow_tripdata_2025-02.parquet"
    assert paths.silver.name == "yellow_tripdata_2025-02_quality.parquet"
    assert paths.gold.name == "daily_trip_summary_2025-02.parquet"
    assert paths.silver_sql.name == "02_quality_check.sql"
    assert paths.gold_sql.name == "01_daily_trip_summary.sql"


def test_source_url_uses_tlc_endpoint():
    assert source_url("2025-02") == (
        "https://d37ci6vzurychx.cloudfront.net/trip-data/"
        "yellow_tripdata_2025-02.parquet"
    )


def test_render_sql_replaces_all_path_tokens(tmp_path):
    template = tmp_path / "model.sql"
    template.write_text(
        "FROM read_parquet('__RAW_PATH__')\n"
        "TO '__SILVER_PATH__' (FORMAT PARQUET);\n"
    )
    rendered = render_sql(
        template,
        __RAW_PATH__="/data/raw/input.parquet",
        __SILVER_PATH__="/data/processed/output.parquet",
    )
    assert "__RAW_PATH__" not in rendered
    assert "__SILVER_PATH__" not in rendered
    assert "'/data/raw/input.parquet'" in rendered
    assert "'/data/processed/output.parquet'" in rendered
