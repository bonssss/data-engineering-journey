"""Generated metadata catalog, run history and alerting for the pipeline."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb

# Allow both ``python scripts/catalog.py`` and ``python -m scripts.catalog``.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.config import DEFAULT_LOG_LEVEL, DEFAULT_MONTH, data_dir, resolve_paths  # noqa: E402
from scripts.logging_config import configure_logging, get_logger  # noqa: E402
from scripts.run_pipeline import run_pipeline  # noqa: E402

logger = get_logger(__name__)
CATALOG_DIR_ENV = "SHOPCART_CATALOG_DIR"
MAX_RUNS = 50


def catalog_dir() -> Path:
    override = os.environ.get(CATALOG_DIR_ENV)
    if override:
        return Path(override).expanduser().resolve()
    return data_dir() / "meta"


def history_path() -> Path:
    return catalog_dir() / "run_history.json"


def catalog_path() -> Path:
    return catalog_dir() / "catalog.json"


def _read_json(path: Path, default: dict) -> dict:
    if not path.exists():
        return dict(default)
    try:
        payload = json.loads(path.read_text())
    except (json.JSONDecodeError, OSError) as error:
        raise ValueError(f"Corrupt metadata file {path}: {error}") from error
    if not isinstance(payload, dict):
        raise ValueError(f"Metadata file {path} must contain a JSON object")
    return payload


def _write_json(path: Path, payload: dict) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n")
    temporary.replace(path)
    return path


def record_run(entry: dict) -> dict:
    """Append a run record, keeping only the most recent ``MAX_RUNS`` entries."""
    history = _read_json(history_path(), {"runs": []})
    runs = history.setdefault("runs", [])
    runs.append(entry)
    del runs[:-MAX_RUNS]
    _write_json(history_path(), history)
    return entry


def recent_runs(limit: int = 10) -> list[dict]:
    return _read_json(history_path(), {"runs": []}).get("runs", [])[-limit:]


def build_catalog(month: str = DEFAULT_MONTH, con: duckdb.DuckDBPyConnection | None = None) -> dict:
    """Describe every dataset for ``month`` with rows, columns and freshness."""
    paths = resolve_paths(month)
    owned = con is None
    connection = con if con is not None else duckdb.connect()
    specs = [
        ("bronze", "Bronze", paths.raw),
        ("silver", "Silver", paths.silver),
        ("quarantine", "Quarantine", paths.quarantine),
    ] + [(model.name, "Gold", model.output) for model in paths.gold_models]

    datasets = []
    try:
        for name, layer, path in specs:
            info = {
                "name": name,
                "layer": layer,
                "path": str(path),
                "status": "available" if path.exists() else "missing",
                "rows": None,
                "bytes": None,
                "updated_at": None,
                "columns": [],
            }
            if path.exists():
                info["rows"] = connection.execute(
                    "SELECT COUNT(*) FROM read_parquet(?)", [str(path)]
                ).fetchone()[0]
                info["columns"] = [
                    row[0]
                    for row in connection.execute(
                        "DESCRIBE SELECT * FROM read_parquet(?)", [str(path)]
                    ).fetchall()
                ]
                info["bytes"] = path.stat().st_size
                info["updated_at"] = datetime.fromtimestamp(
                    path.stat().st_mtime, tz=timezone.utc
                ).isoformat()
            datasets.append(info)
    finally:
        if owned:
            connection.close()

    return {
        "month": paths.month,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "datasets": datasets,
        "last_run": recent_runs(1)[0] if recent_runs(1) else None,
    }


def write_catalog(month: str = DEFAULT_MONTH) -> Path:
    return _write_json(catalog_path(), build_catalog(month))


def alerts(runs: list[dict] | None = None) -> list[dict]:
    """Derive actionable alerts from recent run outcomes."""
    runs = recent_runs(5) if runs is None else runs
    found: list[dict] = []

    if not runs:
        return [{"severity": "INFO", "message": "No pipeline runs recorded yet"}]

    consecutive = 0
    for run in reversed(runs):
        if run.get("status") == "failed":
            consecutive += 1
        else:
            break
    if consecutive >= 2:
        found.append(
            {
                "severity": "ERROR",
                "message": f"{consecutive} consecutive pipeline runs failed",
            }
        )

    latest_failures = runs[-1].get("dq_failures") or []
    if latest_failures:
        found.append(
            {
                "severity": "ERROR",
                "message": "Quality gate failed for: " + ", ".join(latest_failures),
            }
        )
    return found


def run_recorded(
    month: str = DEFAULT_MONTH,
    ingest: bool = False,
    log_level: str = DEFAULT_LOG_LEVEL,
    full_refresh: bool = False,
    backfill_from: str | None = None,
) -> dict:
    """Run the pipeline and always record its outcome, catalog and alerts."""
    started_at = datetime.now(timezone.utc)
    clock = time.monotonic()
    status = "success"
    error_message = None
    summary: dict = {}

    try:
        summary = run_pipeline(
            month=month,
            ingest=ingest,
            log_level=log_level,
            full_refresh=full_refresh,
            backfill_from=backfill_from,
        )
        return summary
    except Exception as error:
        status = "failed"
        error_message = str(error)
        raise
    finally:
        record_run(
            {
                "month": month,
                "status": status,
                "started_at": started_at.isoformat(),
                "duration_seconds": round(time.monotonic() - clock, 3),
                "error": error_message,
                **summary,
            }
        )
        try:
            write_catalog(month)
        except Exception as error:
            logger.warning("Catalog generation failed: %s", error)
        for alert in alerts():
            level = getattr(logger, alert["severity"].lower(), logger.info)
            level("ALERT: %s", alert["message"])


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Generate the dataset catalog and show recent run alerts."
    )
    parser.add_argument(
        "--month",
        default=DEFAULT_MONTH,
        help="Dataset month in YYYY-MM format (default: %(default)s)",
    )
    parser.add_argument(
        "--history",
        action="store_true",
        help="Print recent run history",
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
        catalog = write_catalog(args.month)
        logger.info("Catalog written: %s", catalog)
        if args.history:
            for run in recent_runs():
                logger.info(
                    "Run %s %s (%ss) %s",
                    run.get("month"),
                    run.get("status"),
                    run.get("duration_seconds"),
                    run.get("error") or "",
                )
        for alert in alerts():
            level = getattr(logger, alert["severity"].lower(), logger.info)
            level("ALERT: %s", alert["message"])
        return 0
    except Exception as error:
        logger.error("CATALOG FAILED: %s", error)
        return 1


if __name__ == "__main__":
    sys.exit(main())
