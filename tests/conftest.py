import os
from pathlib import Path
import pytest


@pytest.fixture(autouse=True)
def _isolate_test_fs(tmp_path, monkeypatch):
    """M2: no test should write repo root / real cwd data files."""
    # set data dir env; avoid global chdir because it breaks subprocess/CLI tests
    monkeypatch.setenv("FTA_DATA_DIR", str(tmp_path / "data"))
    # also provide a safe cwd for tests that create relative paths
    # (do not chdir globally: breaks `python -m fta` subprocess tests)
    yield
