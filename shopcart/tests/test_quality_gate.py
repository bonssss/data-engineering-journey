import duckdb
import pytest

from scripts.config import DEFAULT_QUALITY_LIMITS
from scripts.quality_gate import (
    CHECK_SPECS,
    QualityCheck,
    evaluate_quality_gate,
)


@pytest.fixture(scope="module")
def silver_file(tmp_path_factory):
    path = tmp_path_factory.mktemp("gate") / "silver.parquet"
    con = duckdb.connect()
    try:
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    (true,  false, false, false),
                    (false, true,  false, false),
                    (false, false, true,  false),
                    (false, false, false, true),
                    (false, false, false, false)
                ) AS t(
                    is_invalid_time,
                    is_negative_total,
                    is_invalid_distance,
                    has_missing_financial_component
                )
            ) TO '{path.as_posix()}' (FORMAT PARQUET)
            """
        )
    finally:
        con.close()
    return path


def test_gate_reports_every_critical_check(silver_file):
    limits = {name: 0.3 for name in DEFAULT_QUALITY_LIMITS}
    checks = evaluate_quality_gate(silver_file, limits)

    assert [check.name for check in checks] == [name for name, _ in CHECK_SPECS]
    assert all(check.violations == 1 and check.total == 5 for check in checks)
    assert all(check.passed for check in checks)


def test_gate_fails_only_checks_above_their_limit(silver_file):
    limits = {name: 0.3 for name in DEFAULT_QUALITY_LIMITS}
    limits["invalid_time"] = 0.1

    checks = evaluate_quality_gate(silver_file, limits)

    assert [check.name for check in checks if not check.passed] == ["invalid_time"]


def test_quality_check_handles_empty_population():
    check = QualityCheck("empty", 0, 0, 0.01)
    assert check.rate == 0.0
    assert check.passed
