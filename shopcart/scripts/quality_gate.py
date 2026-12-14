"""Data quality gate evaluated on the Silver layer before Gold is built.

The gate checks rates of critical defects against configurable limits. It
never deletes data: quarantine is a separate, non-destructive layer.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import duckdb

# (check name, Silver boolean column). The reconciliation mismatch flag is
# deliberately excluded: it is a provisional diagnostic, not a proven defect.
CHECK_SPECS = (
    ("invalid_time", "is_invalid_time"),
    ("negative_total", "is_negative_total"),
    ("invalid_distance", "is_invalid_distance"),
    ("missing_financial_component", "has_missing_financial_component"),
)


@dataclass(frozen=True)
class QualityCheck:
    name: str
    violations: int
    total: int
    limit: float

    @property
    def rate(self) -> float:
        return self.violations / self.total if self.total else 0.0

    @property
    def passed(self) -> bool:
        return self.rate <= self.limit


def evaluate_quality_gate(
    silver_path: Path,
    limits: dict[str, float],
    con: duckdb.DuckDBPyConnection | None = None,
) -> list[QualityCheck]:
    """Return one check per critical defect, using an existing connection if given."""
    owns_connection = con is None
    connection = con if con is not None else duckdb.connect()
    try:
        aggregates = ",\n".join(
            f"COUNT(*) FILTER (WHERE {column}) AS {name}"
            for name, column in CHECK_SPECS
        )
        query = f"SELECT COUNT(*) AS total, {aggregates} FROM read_parquet(?)"
        total, *violations = connection.execute(query, [str(silver_path)]).fetchone()
        return [
            QualityCheck(name, count, total, limits[name])
            for (name, _), count in zip(CHECK_SPECS, violations)
        ]
    finally:
        if owns_connection:
            connection.close()
