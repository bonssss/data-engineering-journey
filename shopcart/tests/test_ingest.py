import pytest

from scripts import ingest


class FakeResponse:
    def __init__(self, headers):
        self.headers = headers

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


def test_remote_size_uses_head_request_with_timeout(monkeypatch):
    captured = {}

    def fake_urlopen(request, *, timeout):
        captured["method"] = request.get_method()
        captured["url"] = request.full_url
        captured["timeout"] = timeout
        return FakeResponse({"Content-Length": "123"})

    monkeypatch.setattr(ingest, "urlopen", fake_urlopen)

    assert ingest.remote_size("2025-02") == 123
    assert captured == {
        "method": "HEAD",
        "url": ingest.source_url("2025-02"),
        "timeout": ingest.TIMEOUT_SECONDS,
    }


def test_open_url_retries_transient_failures(monkeypatch):
    attempts = []

    def fake_urlopen(request, *, timeout):
        attempts.append(timeout)
        if len(attempts) < 3:
            raise OSError("temporary network error")
        return FakeResponse({"Content-Length": "1"})

    monkeypatch.setattr(ingest, "urlopen", fake_urlopen)
    monkeypatch.setattr(ingest.time, "sleep", lambda seconds: None)

    response = ingest.open_url("https://example.test/file.parquet", retries=3)

    assert response.headers["Content-Length"] == "1"
    assert attempts == [ingest.TIMEOUT_SECONDS] * 3


def test_open_url_gives_up_after_all_retries(monkeypatch):
    def always_fails(*args, **kwargs):
        raise OSError("network down")

    monkeypatch.setattr(ingest, "urlopen", always_fails)
    monkeypatch.setattr(ingest.time, "sleep", lambda seconds: None)

    with pytest.raises(OSError, match="network down"):
        ingest.open_url("https://example.test/file.parquet", retries=2)


def test_open_url_rejects_zero_retries():
    with pytest.raises(ValueError, match="retries must be at least 1"):
        ingest.open_url("https://example.test/file.parquet", retries=0)


def test_ensure_raw_skips_existing_file(monkeypatch, tmp_path):
    def fail_if_called(*args, **kwargs):
        raise AssertionError("no download should be attempted")

    monkeypatch.setattr(ingest, "urlopen", fail_if_called)
    monkeypatch.setattr(ingest, "month_state", lambda month: {})
    monkeypatch.setattr(ingest, "update_month_state", lambda month, **fields: {})
    monkeypatch.setattr(ingest, "validate_schema", lambda path: None)

    target = tmp_path / "existing.parquet"
    target.write_bytes(b"placeholder")

    result = ingest.ensure_raw("2025-02", target=target)

    assert result.path == target
    assert result.downloaded is False
    assert result.sha256 is None
