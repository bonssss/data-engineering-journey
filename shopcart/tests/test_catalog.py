import pytest

from scripts import catalog


@pytest.fixture
def catalog_env(monkeypatch, tmp_path):
    directory = tmp_path / "meta"
    monkeypatch.setenv(catalog.CATALOG_DIR_ENV, str(directory))
    return directory


def test_record_run_appends_and_trims_history(catalog_env):
    for index in range(60):
        catalog.record_run({"month": "2025-01", "status": "success", "index": index})

    runs = catalog.recent_runs(100)
    assert len(runs) == 50
    assert runs[-1]["index"] == 59
    assert (catalog_env / "run_history.json").exists()


def test_build_catalog_describes_every_layer(catalog_env):
    built = catalog.build_catalog("2025-01")
    datasets = {item["name"]: item for item in built["datasets"]}

    assert built["month"] == "2025-01"
    assert datasets["bronze"]["layer"] == "Bronze"
    assert datasets["bronze"]["rows"] == 3_475_226
    assert datasets["silver"]["layer"] == "Silver"
    assert datasets["quarantine"]["status"] in {"available", "missing"}
    gold = [item for item in built["datasets"] if item["layer"] == "Gold"]
    assert len(gold) == 3
    assert all(item["rows"] > 0 for item in gold)


def test_write_catalog_and_cli(catalog_env):
    assert catalog.main(["--month", "2025-01", "--history"]) == 0
    assert (catalog_env / "catalog.json").exists()


def test_alerts_without_runs(catalog_env):
    assert catalog.alerts() == [
        {"severity": "INFO", "message": "No pipeline runs recorded yet"}
    ]


def test_alerts_on_consecutive_failures(catalog_env):
    catalog.record_run({"month": "2025-01", "status": "success"})
    catalog.record_run({"month": "2025-01", "status": "failed", "error": "one"})
    catalog.record_run({"month": "2025-01", "status": "failed", "error": "two"})

    messages = [alert["message"] for alert in catalog.alerts()]
    assert any("2 consecutive pipeline runs failed" in message for message in messages)


def test_alerts_on_quality_gate_failure(catalog_env):
    catalog.record_run(
        {
            "month": "2025-01",
            "status": "failed",
            "dq_failures": ["invalid_time"],
        }
    )
    messages = [alert["message"] for alert in catalog.alerts()]
    assert any("Quality gate failed for: invalid_time" in message for message in messages)


def test_run_recorded_success_writes_history_and_catalog(monkeypatch, catalog_env):
    monkeypatch.setattr(
        catalog,
        "run_pipeline",
        lambda **kwargs: {"month": kwargs["month"], "mode": "incremental"},
    )

    result = catalog.run_recorded(month="2025-01")

    assert result["mode"] == "incremental"
    latest = catalog.recent_runs(1)[0]
    assert latest["status"] == "success"
    assert latest["mode"] == "incremental"
    assert (catalog_env / "catalog.json").exists()


def test_run_recorded_failure_is_recorded_and_reraised(monkeypatch, catalog_env):
    def fail(**kwargs):
        raise RuntimeError("broken source")

    monkeypatch.setattr(catalog, "run_pipeline", fail)

    with pytest.raises(RuntimeError, match="broken source"):
        catalog.run_recorded(month="2025-01")

    latest = catalog.recent_runs(1)[0]
    assert latest["status"] == "failed"
    assert latest["error"] == "broken source"
