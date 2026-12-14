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


def test_ensure_raw_skips_existing_file(monkeypatch, tmp_path):
    def fail_if_called(*args, **kwargs):
        raise AssertionError("no download should be attempted")

    monkeypatch.setattr(ingest, "urlopen", fail_if_called)

    target = tmp_path / "existing.parquet"
    target.write_bytes(b"placeholder")

    result = ingest.ensure_raw("2025-02", target=target)

    assert result.path == target
    assert result.downloaded is False
    assert result.sha256 is None
