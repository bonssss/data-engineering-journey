from scripts import scheduled_run


def test_scheduled_run_uses_environment_month(monkeypatch):
    calls = []
    monkeypatch.setenv("SHOPCART_SCHEDULED_MONTH", "2025-02")
    monkeypatch.setattr(scheduled_run, "run_recorded", lambda **kwargs: calls.append(kwargs))

    assert scheduled_run.main([]) == 0
    assert calls == [{"month": "2025-02", "ingest": True, "log_level": "INFO"}]


def test_scheduled_run_cli_month_overrides_environment(monkeypatch):
    calls = []
    monkeypatch.setenv("SHOPCART_SCHEDULED_MONTH", "2025-02")
    monkeypatch.setattr(scheduled_run, "run_recorded", lambda **kwargs: calls.append(kwargs))

    assert scheduled_run.main(["--month", "2025-03"]) == 0
    assert calls[0]["month"] == "2025-03"


def test_scheduled_run_reports_pipeline_failure(monkeypatch):
    def fail(**kwargs):
        raise RuntimeError("download unavailable")

    monkeypatch.setattr(scheduled_run, "run_recorded", fail)

    assert scheduled_run.main(["--month", "2025-02"]) == 1
