"""Unattended pipeline entrypoint used by the scheduler and CI.

The month comes from ``SHOPCART_SCHEDULED_MONTH`` so operators can change the
dataset without editing code. Pass ``--month`` to override it for a one-off
backfill or a manual test.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

# Allow both ``python scripts/scheduled_run.py`` and ``python -m scripts.scheduled_run``.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.config import DEFAULT_LOG_LEVEL, parse_month, scheduled_month  # noqa: E402
from scripts.logging_config import configure_logging, get_logger  # noqa: E402
from scripts.run_pipeline import run_pipeline  # noqa: E402

logger = get_logger(__name__)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run the medallion pipeline unattended for the scheduled month."
    )
    parser.add_argument(
        "--month",
        default=None,
        help="Override the scheduled month in YYYY-MM format",
    )
    parser.add_argument(
        "--log-level",
        default=DEFAULT_LOG_LEVEL,
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        help="Logging verbosity (default: %(default)s)",
    )
    args = parser.parse_args(argv)
    configure_logging(args.log_level)

    try:
        month = parse_month(args.month) if args.month else scheduled_month()
        logger.info("Scheduled run resolved month %s", month)
        run_pipeline(month=month, ingest=True, log_level=args.log_level)
        return 0
    except Exception as error:
        logger.error("SCHEDULED RUN FAILED: %s", error)
        return 1


if __name__ == "__main__":
    sys.exit(main())
