import json

import pytest

from scripts import investigate_anomalies


def test_write_investigation_outputs_markdown_and_json(tmp_path):
    paths = investigate_anomalies.write_investigation("2025-01", output_dir=tmp_path)

    assert paths["markdown"].exists()
    assert paths["json"].exists()

    markdown = paths["markdown"].read_text()
    for snippet in [
        "# Anomaly Investigation - 2025-01",
        "144,118",
        "63,037",
        "391,164",
        "Payment type 0",
        "Conclusions and decisions",
    ]:
        assert snippet in markdown

    payload = json.loads(paths["json"].read_text())
    assert payload["month"] == "2025-01"
    assert payload["negative_fares"]["total"] == 144_118
    assert payload["negative_totals"]["total"] == 63_037
    assert payload["reconciliation"]["mismatches"] == 637_043
    assert payload["structural_nulls"]["congestion_null"] == 540_149
    assert len(payload["conclusions"]) == 4


def test_cli_regenerates_investigation(tmp_path):
    assert investigate_anomalies.main(
        ["--month", "2025-01", "--output-dir", str(tmp_path)]
    ) == 0
    assert (tmp_path / "anomalies_2025-01.md").exists()


def test_investigation_requires_silver_input(tmp_path):
    with pytest.raises(FileNotFoundError, match="Silver input not found"):
        investigate_anomalies.write_investigation("2025-12", output_dir=tmp_path)
