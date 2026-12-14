import json

import duckdb
import pytest

from scripts import schema_contract
from scripts.config import resolve_paths
from scripts.schema_contract import (
    SchemaContractError,
    types_compatible,
    validate_schema,
)

RAW = resolve_paths("2025-01").raw


def derived_parquet(tmp_path, expression):
    output = tmp_path / "derived.parquet"
    con = duckdb.connect()
    try:
        con.execute(
            f"COPY (SELECT {expression} FROM read_parquet('{RAW.as_posix()}')) "
            f"TO '{output.as_posix()}' (FORMAT PARQUET)"
        )
    finally:
        con.close()
    return output


def test_committed_raw_matches_contract():
    report = validate_schema(RAW)
    assert report.ok
    assert not report.missing
    assert not report.incompatible
    assert not report.added


def test_missing_required_column_fails(tmp_path):
    path = derived_parquet(tmp_path, "* EXCLUDE (total_amount)")
    report = validate_schema(path)
    assert "total_amount" in report.missing
    assert not report.ok
    with pytest.raises(SchemaContractError, match="missing columns"):
        schema_contract.check_schema(path)


def test_new_column_is_recorded_as_evolution(tmp_path):
    path = derived_parquet(tmp_path, "*, 1 AS new_source_column")
    report = validate_schema(path)
    assert report.ok
    assert report.added == ("new_source_column",)
    assert schema_contract.check_schema(path).added == ("new_source_column",)


def test_type_mismatch_fails(tmp_path):
    path = derived_parquet(
        tmp_path, "* REPLACE (CAST(total_amount AS VARCHAR) AS total_amount)"
    )
    report = validate_schema(path)
    assert not report.ok
    assert any(name == "total_amount" for name, _, _ in report.incompatible)


def test_safe_integer_widening_is_allowed(tmp_path):
    path = derived_parquet(
        tmp_path, "* REPLACE (CAST(VendorID AS BIGINT) AS VendorID)"
    )
    assert validate_schema(path).ok


def test_custom_contract_override(monkeypatch, tmp_path):
    contract = tmp_path / "contract.json"
    contract.write_text(json.dumps({"VendorID": "INTEGER"}))
    monkeypatch.setenv(schema_contract.CONTRACT_ENV, str(contract))

    report = validate_schema(RAW)
    assert report.ok
    assert "VendorID" in report.observed
    assert len(report.added) == 19


def test_types_compatible_rules():
    assert types_compatible("INTEGER", "BIGINT")
    assert types_compatible("BIGINT", "DOUBLE")
    assert not types_compatible("DOUBLE", "VARCHAR")
    assert not types_compatible("TIMESTAMP", "VARCHAR")


def test_cli_validates_default_month():
    assert schema_contract.main(["--month", "2025-01"]) == 0
