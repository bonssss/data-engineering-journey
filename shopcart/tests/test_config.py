import pytest

from scripts import config
from scripts.config import (
    DATA_DIR_ENV,
    DEFAULT_LOOKBACK_DAYS,
    DEFAULT_MONTH,
    DEFAULT_QUALITY_LIMITS,
    LOOKBACK_ENV,
    SCHEDULED_MONTH_ENV,
    data_dir,
    lookback_days,
    gold_filename,
    quality_limits,
    quarantine_filename,
    parse_month,
    raw_filename,
    render_sql,
    resolve_paths,
    scheduled_month,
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


def test_lookback_days_default_and_environment_override(monkeypatch):
    monkeypatch.delenv(LOOKBACK_ENV, raising=False)
    assert lookback_days() == DEFAULT_LOOKBACK_DAYS

    monkeypatch.setenv(LOOKBACK_ENV, "3")
    assert lookback_days() == 3

    monkeypatch.setenv(LOOKBACK_ENV, "-1")
    with pytest.raises(ValueError, match="must be non-negative"):
        lookback_days()


def test_quarantine_filename_is_month_specific():
    assert quarantine_filename("2025-02") == "yellow_tripdata_2025-02_quarantine.parquet"


def test_resolve_paths_exposes_quarantine_and_all_gold_models():
    paths = resolve_paths("2025-02")
    assert paths.quarantine.name == "yellow_tripdata_2025-02_quarantine.parquet"
    assert paths.quarantine_sql.name == "03_quarantine.sql"
    assert [model.name for model in paths.gold_models] == [
        "daily_trip_summary",
        "payment_type_summary",
        "hourly_trip_summary",
    ]
    assert [model.key for model in paths.gold_models] == [
        "pickup_date",
        "payment_type",
        "pickup_hour",
    ]


def test_quality_limits_defaults_and_environment_overrides(monkeypatch):
    from scripts.config import DQ_ENV_PREFIX

    for name in DEFAULT_QUALITY_LIMITS:
        monkeypatch.delenv(f"{DQ_ENV_PREFIX}{name.upper()}", raising=False)
    assert quality_limits() == DEFAULT_QUALITY_LIMITS

    monkeypatch.setenv("SHOPCART_DQ_INVALID_TIME", "0.0002")
    limits = quality_limits()
    assert limits["invalid_time"] == 0.0002
    assert limits["negative_total"] == DEFAULT_QUALITY_LIMITS["negative_total"]


def test_resolve_paths_uses_requested_month():
    paths = resolve_paths("2025-02")
    assert paths.month == "2025-02"
    assert paths.raw.name == "yellow_tripdata_2025-02.parquet"
    assert paths.silver.name == "yellow_tripdata_2025-02_quality.parquet"
    assert paths.gold.name == "daily_trip_summary_2025-02.parquet"
    assert paths.silver_sql.name == "02_quality_check.sql"
    assert paths.gold_sql.name == "01_daily_trip_summary.sql"


def test_data_dir_default_and_environment_override(monkeypatch, tmp_path):
    monkeypatch.delenv(DATA_DIR_ENV, raising=False)
    assert data_dir() == config.BASE_DIR / "data"

    monkeypatch.setenv(DATA_DIR_ENV, str(tmp_path))
    assert data_dir() == tmp_path.resolve()


def test_resolve_paths_honours_data_dir_override(monkeypatch, tmp_path):
    monkeypatch.setenv(DATA_DIR_ENV, str(tmp_path))
    paths = resolve_paths("2025-02")
    assert paths.raw == tmp_path.resolve() / "raw" / "yellow_tripdata_2025-02.parquet"
    assert paths.silver == (
        tmp_path.resolve() / "processed" / "yellow_tripdata_2025-02_quality.parquet"
    )
    assert paths.gold == (
        tmp_path.resolve() / "gold" / "daily_trip_summary_2025-02.parquet"
    )


def test_scheduled_month_defaults_and_environment_override(monkeypatch):
    monkeypatch.delenv(SCHEDULED_MONTH_ENV, raising=False)
    assert scheduled_month() == DEFAULT_MONTH

    monkeypatch.setenv(SCHEDULED_MONTH_ENV, "2025-02")
    assert scheduled_month() == "2025-02"


def test_scheduled_month_rejects_invalid_env_value(monkeypatch):
    monkeypatch.setenv(SCHEDULED_MONTH_ENV, "2025-13")
    with pytest.raises(ValueError, match="Invalid month"):
        scheduled_month()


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
