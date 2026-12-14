"""Configuration shared by ingestion, scheduling and the pipeline.

All paths are absolute so the SQL templates no longer depend on the current
working directory. A month is always expressed as ``YYYY-MM``. Environment
variables allow CI and schedulers to relocate the data directory or choose a
month without editing code.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parents[1]

SCRIPTS_DIR = BASE_DIR / "scripts"
SQL_DIR = BASE_DIR / "sql"

DEFAULT_MONTH = "2025-01"
DEFAULT_LOG_LEVEL = "INFO"
DATA_DIR_ENV = "SHOPCART_DATA_DIR"
DQ_ENV_PREFIX = "SHOPCART_DQ_"
LOOKBACK_ENV = "SHOPCART_LOOKBACK_DAYS"
INITIAL_WATERMARK = "1900-01-01 00:00:00"
DEFAULT_LOOKBACK_DAYS = 7
SCHEDULED_MONTH_ENV = "SHOPCART_SCHEDULED_MONTH"
MONTH_PATTERN = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")

SOURCE_URL_BASE = "https://d37ci6vzurychx.cloudfront.net/trip-data"

# Maximum acceptable defect rates for the Silver quality gate. Defaults leave
# headroom above the observed January/February 2025 rates; each can be
# overridden with SHOPCART_DQ_<CHECK_NAME> (for example SHOPCART_DQ_INVALID_TIME).
DEFAULT_QUALITY_LIMITS = {
    "invalid_time": 0.0001,
    "negative_total": 0.05,
    "invalid_distance": 0.05,
    "missing_financial_component": 0.25,
}


def quality_limits() -> dict[str, float]:
    """Return maximum defect rates, honouring ``SHOPCART_DQ_*`` overrides."""
    return {
        name: float(
            os.environ.get(f"{DQ_ENV_PREFIX}{name.upper()}", default)
        )
        for name, default in DEFAULT_QUALITY_LIMITS.items()
    }


@dataclass(frozen=True)
class GoldModel:
    """One Gold model: its SQL, output path and uniqueness key."""

    name: str
    sql: Path
    output: Path
    key: str


@dataclass(frozen=True)
class PipelinePaths:
    """Resolved input, output and SQL paths for a single month."""

    month: str
    raw: Path
    silver: Path
    quarantine: Path
    gold: Path
    gold_models: tuple[GoldModel, ...]
    silver_sql: Path
    quarantine_sql: Path
    gold_sql: Path


def parse_month(month: str) -> str:
    """Validate and normalise a ``YYYY-MM`` month string."""
    if not isinstance(month, str) or not MONTH_PATTERN.fullmatch(month):
        raise ValueError(
            f"Invalid month {month!r}; expected YYYY-MM with MM between 01 and 12"
        )
    return month


def data_dir() -> Path:
    """Return the data root, honouring ``SHOPCART_DATA_DIR`` when set."""
    override = os.environ.get(DATA_DIR_ENV)
    if override:
        return Path(override).expanduser().resolve()
    return BASE_DIR / "data"


def scheduled_month() -> str:
    """Month used by unattended runs.

    Operators set ``SHOPCART_SCHEDULED_MONTH`` in the scheduler; the default
    keeps local and CI runs deterministic.
    """
    return parse_month(os.environ.get(SCHEDULED_MONTH_ENV, DEFAULT_MONTH))


def lookback_days() -> int:
    """Days reprocessed on incremental runs to catch late-arriving records."""
    days = int(os.environ.get(LOOKBACK_ENV, DEFAULT_LOOKBACK_DAYS))
    if days < 0:
        raise ValueError(f"{LOOKBACK_ENV} must be non-negative, got {days}")
    return days


def raw_filename(month: str) -> str:
    return f"yellow_tripdata_{parse_month(month)}.parquet"


def silver_filename(month: str) -> str:
    return f"yellow_tripdata_{parse_month(month)}_quality.parquet"


def gold_filename(month: str) -> str:
    return f"daily_trip_summary_{parse_month(month)}.parquet"


def quarantine_filename(month: str) -> str:
    return f"yellow_tripdata_{parse_month(month)}_quarantine.parquet"


def source_url(month: str) -> str:
    """Public TLC download URL for a monthly Yellow Taxi Parquet file."""
    return f"{SOURCE_URL_BASE}/{raw_filename(month)}"


def resolve_paths(month: str = DEFAULT_MONTH) -> PipelinePaths:
    """Return every file path needed to process ``month``."""
    month = parse_month(month)
    root = data_dir()
    daily_gold = root / "gold" / gold_filename(month)
    gold_models = (
        GoldModel(
            name="daily_trip_summary",
            sql=SQL_DIR / "gold" / "01_daily_trip_summary.sql",
            output=daily_gold,
            key="pickup_date",
        ),
        GoldModel(
            name="payment_type_summary",
            sql=SQL_DIR / "gold" / "02_payment_type_summary.sql",
            output=root / "gold" / f"payment_type_summary_{month}.parquet",
            key="payment_type",
        ),
        GoldModel(
            name="hourly_trip_summary",
            sql=SQL_DIR / "gold" / "03_hourly_trip_summary.sql",
            output=root / "gold" / f"hourly_trip_summary_{month}.parquet",
            key="pickup_hour",
        ),
    )
    return PipelinePaths(
        month=month,
        raw=root / "raw" / raw_filename(month),
        silver=root / "processed" / silver_filename(month),
        quarantine=root / "quarantine" / quarantine_filename(month),
        gold=daily_gold,
        gold_models=gold_models,
        silver_sql=SCRIPTS_DIR / "02_quality_check.sql",
        quarantine_sql=SCRIPTS_DIR / "03_quarantine.sql",
        gold_sql=gold_models[0].sql,
    )


def render_sql(template: Path, **tokens: str) -> str:
    """Replace ``__TOKEN__`` placeholders in a SQL template with paths.

    Tokens are rendered with forward slashes so generated SQL is valid on
    every platform supported by DuckDB.
    """
    sql = template.read_text()
    for token, value in tokens.items():
        sql = sql.replace(token, Path(value).as_posix())
    return sql
