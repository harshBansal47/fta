import os
from pathlib import Path
import pytest


@pytest.fixture(autouse=True)
def _isolate_test_fs(tmp_path, monkeypatch):
    """M2: no test should write repo root / real cwd data files."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("FTA_DATA_DIR", str(tmp_path / "data"))
    yield
