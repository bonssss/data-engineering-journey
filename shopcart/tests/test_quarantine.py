import duckdb
import pytest

from scripts.config import DEFAULT_MONTH, render_sql, resolve_paths


PATHS = resolve_paths(DEFAULT_MONTH)


@pytest.fixture(scope="module")
def quarantine_file(tmp_path_factory):
    output = tmp_path_factory.mktemp("quarantine") / "quarantine.parquet"
    sql = render_sql(
        PATHS.quarantine_sql,
        __SILVER_PATH__=PATHS.silver,
        __QUARANTINE_PATH__=output,
    )
    con = duckdb.connect()
    try:
        con.execute(sql)
    finally:
        con.close()
    return output


def test_every_quarantined_row_has_a_reason(quarantine_file):
    con = duckdb.connect()
    try:
        unexplained = con.execute(
            """
            SELECT COUNT(*)
            FROM read_parquet(?)
            WHERE quarantine_reasons IS NULL OR quarantine_reasons = ''
            """,
            [str(quarantine_file)],
        ).fetchone()[0]
    finally:
        con.close()
    assert unexplained == 0


def test_every_quarantined_row_satisfies_a_rule(quarantine_file):
    con = duckdb.connect()
    try:
        unexpected = con.execute(
            """
            SELECT COUNT(*)
            FROM read_parquet(?)
            WHERE NOT (
                is_invalid_time
                OR is_negative_total
                OR has_missing_financial_component
                OR COALESCE(has_total_reconciliation_mismatch, false)
            )
            """,
            [str(quarantine_file)],
        ).fetchone()[0]
    finally:
        con.close()
    assert unexpected == 0


def test_quarantine_has_critical_and_review_categories(quarantine_file):
    con = duckdb.connect()
    try:
        categories = {
            row[0]
            for row in con.execute(
                """
                SELECT DISTINCT quarantine_category
                FROM read_parquet(?)
                """,
                [str(quarantine_file)],
            ).fetchall()
        }
    finally:
        con.close()
    assert categories == {"critical", "review"}
