"""Small JSON state ledger for watermarks and ingestion metadata.

State is per month and stored under the configured data directory. Writes are
atomic so an interrupted run cannot leave a half-written ledger.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path

from scripts.config import data_dir

STATE_FILE_ENV = "SHOPCART_STATE_FILE"


def state_path() -> Path:
    override = os.environ.get(STATE_FILE_ENV)
    if override:
        return Path(override).expanduser().resolve()
    return data_dir() / "meta" / "pipeline_state.json"


def load_state() -> dict:
    path = state_path()
    if not path.exists():
        return {}
    try:
        state = json.loads(path.read_text())
    except (json.JSONDecodeError, OSError) as error:
        raise ValueError(f"Corrupt state file {path}: {error}") from error
    if not isinstance(state, dict):
        raise ValueError(f"State file {path} must contain a JSON object")
    return state


def save_state(state: dict) -> Path:
    path = state_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(state, indent=2, sort_keys=True) + "\n")
    temporary.replace(path)
    return path


def month_state(month: str) -> dict:
    """Return the ledger entry for ``month`` (empty when unseen)."""
    return load_state().get("months", {}).get(month, {})


def update_month_state(month: str, **fields) -> dict:
    """Merge ``fields`` into a month's entry and persist the ledger."""
    state = load_state()
    entry = state.setdefault("months", {}).setdefault(month, {})
    entry.update(fields)
    entry["updated_at"] = datetime.now(timezone.utc).isoformat()
    save_state(state)
    return entry
