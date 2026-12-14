import pytest

from scripts import state


@pytest.fixture
def state_file(monkeypatch, tmp_path):
    path = tmp_path / "meta" / "pipeline_state.json"
    monkeypatch.setenv(state.STATE_FILE_ENV, str(path))
    return path


def test_load_state_returns_empty_dict_when_missing(state_file):
    assert state.load_state() == {}


def test_update_month_state_merges_fields_and_persists(state_file):
    first = state.update_month_state("2025-01", watermark="2025-01-31T00:00:00")
    assert first["watermark"] == "2025-01-31T00:00:00"
    assert "updated_at" in first

    second = state.update_month_state("2025-01", silver_rows=10)
    assert second["watermark"] == "2025-01-31T00:00:00"
    assert second["silver_rows"] == 10

    assert state.month_state("2025-01") == second
    assert state.month_state("2025-02") == {}
    assert state_file.exists()


def test_corrupt_state_file_raises_value_error(state_file):
    state_file.parent.mkdir(parents=True, exist_ok=True)
    state_file.write_text("not json")
    with pytest.raises(ValueError, match="Corrupt state file"):
        state.load_state()
