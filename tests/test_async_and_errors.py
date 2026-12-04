"""Async fan-out helpers and 'never silent' error logging."""
import asyncio
import time

import pytest

from fta.async_utils import gather_blocking, run_blocking, run_concurrently


def test_gather_blocking_runs_concurrently_and_preserves_order():
    def slow(x):
        time.sleep(0.2)
        return x * 2

    start = time.time()
    res = asyncio.run(gather_blocking([(slow, (i,), {}) for i in range(4)], max_concurrency=4))
    elapsed = time.time() - start
    assert res == [0, 2, 4, 6]
    assert elapsed < 0.6                 # ~0.2s concurrent, not 0.8s sequential


def test_concurrency_is_bounded():
    active = {"now": 0, "max": 0}

    def task():
        active["now"] += 1
        active["max"] = max(active["max"], active["now"])
        time.sleep(0.1)
        active["now"] -= 1
        return True

    asyncio.run(gather_blocking([(task, (), {}) for _ in range(6)], max_concurrency=2))
    assert active["max"] <= 2


def test_run_blocking_returns_value():
    assert asyncio.run(run_blocking(lambda a, b=0: a + b, 2, b=3)) == 5


def test_run_concurrently_sync_entry():
    assert run_concurrently([(abs, (-3,), {}), (len, ([1, 2],), {})]) == [3, 2]


def test_exception_log_includes_traceback(capsys):
    from fta.log import exception
    try:
        raise ValueError("boom-detail")
    except ValueError:
        exception("operation failed", color=False)
    err = capsys.readouterr().err
    assert "operation failed" in err and "ValueError: boom-detail" in err and "Traceback" in err


def test_gui_middleware_returns_json_500_and_logs(tmp_path, capsys, monkeypatch):
    from fastapi.testclient import TestClient
    import fta.gui as gui_mod
    c = TestClient(gui_mod.create_gui_app(skills_root="skills", memory_db=":memory:",
                                          config_path=str(tmp_path / "cfg.json")))

    def boom(o):
        raise RuntimeError("serializer exploded")

    monkeypatch.setattr(gui_mod, "_jsonable", boom)      # endpoint raises -> middleware must catch
    r = c.get("/api/status")
    assert r.status_code == 500
    body = r.json()
    assert body["ok"] is False and body["path"] == "/api/status"
    assert "serializer exploded" in body["error"]
    err = capsys.readouterr().err
    assert "unhandled error" in err and "serializer exploded" in err
