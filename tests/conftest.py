import os
from pathlib import Path
import pytest

ROOT = Path(__file__).resolve().parents[1]
IGNORE = {"logs", ".pytest_cache", "__pycache__", ".git", ".venv", ".mypy_cache", ".ruff_cache", ".claude", ".uv-cache"}


def _snapshot_root(root: Path):
    items = {}
    for p in root.iterdir():
        if p.name in IGNORE:
            continue
        try:
            st = p.stat()
            items[p.name] = (st.st_size, st.st_mtime_ns, p.is_dir())
        except FileNotFoundError:
            pass
    return items


def _snapshot_tree(path: Path):
    out = {}
    if not path.exists():
        return None
    for p in sorted(path.rglob("*")):
        try:
            st = p.stat()
        except FileNotFoundError:
            continue
        rel = str(p.relative_to(path))
        out[rel] = (st.st_size, st.st_mtime_ns, p.is_dir())
    return out


@pytest.fixture(scope="session", autouse=True)
def _repo_root_snapshot():
    before = _snapshot_root(ROOT)
    data_before = _snapshot_tree(ROOT / "data")  # None if absent
    yield
    after = _snapshot_root(ROOT)
    new = sorted(set(after) - set(before))
    assert new == [], f"new repo-root entries created by tests: {new}"
    if data_before is not None:
        data_after = _snapshot_tree(ROOT / "data")
        assert data_after == data_before, "real ./data changed during tests"


@pytest.fixture(autouse=True)
def _isolate_test_fs(tmp_path, monkeypatch):
    """M2: no test should write repo root / real cwd data files."""
    monkeypatch.setenv("FTA_DATA_DIR", str(tmp_path / "data"))
    yield
