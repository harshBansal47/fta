import threading
"""Historical collection hardening: preflight, circuit breaker, persistence, resume."""
import io
import json
import re
import time
import zipfile

import pytest
from fastapi.testclient import TestClient

from fta.config import Config
from fta.data import CandleStore
from fta.data.connectivity import RestConnectivity
from fta.data.rest import build_history_from_bulk_then_rest
from fta.indicators import Candle

NOW = 1_800_000_000_000
BASE_MS = 60_000
SYM = "BTCUSDT"


def _candle(t_ms, px=100.0):
    return Candle(t=t_ms // 1000, o=px, h=px + 0.1, l=px - 0.1, c=px + 0.05, v=1.0)


class Broker:
    """Minimal public-data broker; `fail` simulates an unreachable REST endpoint."""

    def __init__(self, source, fail=False):
        self.source = source
        self.fail = fail
        self.calls = 0

    def rest_klines(self, symbol, interval="1m", start=None, end=None, limit=1000, timeout=None):
        self.calls += 1
        if self.fail:
            raise TimeoutError("fapi unreachable")
        ts = sorted(t for t in self.source if (start is None or t >= start) and (end is None or t <= end))
        return [self.source[t] for t in ts[:limit]]

    def book_ticker(self, symbol):
        return {"bid": 99.0, "ask": 101.0, "spread_pct": 0.02}

    def funding(self, symbol):
        return {"funding_rate": 0.0, "next_funding_time_ms": 0, "mark_price": 100.0}

    def order_book_depth_usd(self, symbol, levels=5):
        return 1e9

    def rest_klines_timeout(self):
        return True


def _bulk_fetcher(rows_by_date):
    """Return a zip for a requested daily/monthly file; empty bytes for checksum requests."""
    def fetch(url):
        if url.endswith(".CHECKSUM"):
            return b""
        m = re.search(r"(\d{4}-\d{2}-\d{2}|\d{4}-\d{2})", url)
        key = m.group(1) if m else ""
        rows = rows_by_date.get(key, [])
        csv = "open_time,open,high,low,close,volume,close_time,quote_volume,count,taker_buy_base,taker_buy_quote,ignore\n"
        csv += "\n".join(",".join(str(x) for x in r) for r in rows)
        out = io.BytesIO()
        with zipfile.ZipFile(out, "w") as z:
            z.writestr("data.csv", csv)
        return out.getvalue()
    return fetch


def _source(days=2):
    return {(NOW - i * BASE_MS) // 1000: _candle(NOW - i * BASE_MS) for i in range(1, days * 24 * 60 + 1)}


def test_rest_unavailable_is_preflighted_and_ranges_persisted(tmp_path):
    store = CandleStore(path=str(tmp_path / "c.db"))
    conn = RestConnectivity()
    broker = Broker({}, fail=True)
    try:
        stats = build_history_from_bulk_then_rest(broker, store, SYM, days=2, now_ms=NOW,
                                                  fetch_bytes=_bulk_fetcher({}), connectivity=conn)
        assert stats["history_ready"] is False
        assert stats["source"] == "bulk"
        assert conn.status()["available"] is False
        assert conn.status()["failures"] >= 1
        tasks = store.pending_history_tasks(SYM)
        assert tasks and tasks[0]["end"] - tasks[0]["start"] > 0
        saved = store.load_history_status(SYM)
        assert saved and saved["symbol"] == SYM
        assert "missing_ranges" in saved and "connectivity" in saved and "progress_pct" in saved
        assert broker.calls == 1                      # only the preflight; no 526-page storm
    finally:
        store.close()


def test_no_retry_while_circuit_open_and_repair_when_available(tmp_path):
    store = CandleStore(path=str(tmp_path / "c.db"))
    conn = RestConnectivity()
    bad = Broker({}, fail=True)
    good = Broker(_source())
    try:
        build_history_from_bulk_then_rest(bad, store, SYM, days=2, now_ms=NOW,
                                          fetch_bytes=_bulk_fetcher({}), connectivity=conn)
        calls_after_fail = bad.calls
        # second build in the same process: circuit is open -> no further preflight/retries
        store.close()
        store = CandleStore(path=str(tmp_path / "c.db"))
        stats2 = build_history_from_bulk_then_rest(bad, store, SYM, days=2, now_ms=NOW,
                                                   fetch_bytes=_bulk_fetcher({}), connectivity=conn)
        assert bad.calls == calls_after_fail          # no repeated retry every 300s
        assert stats2.get("skipped") is True or stats2["history_ready"] is False
        # connectivity returns -> only the persisted missing ranges are repaired
        conn.succeed()
        stats3 = build_history_from_bulk_then_rest(good, store, SYM, days=2, now_ms=NOW,
                                                   fetch_bytes=_bulk_fetcher({}), connectivity=conn)
        assert stats3["history_ready"] is True
        assert stats3["collected_candles"] == stats3["history_target_candles"] == 2 * 24 * 60
        assert not store.pending_history_tasks(SYM)
        assert store.duplicates(SYM) == 0
    finally:
        store.close()


def test_bulk_success_rest_failure_keeps_partial_data_usable(tmp_path):
    rows = []
    import datetime as dt
    end = dt.datetime.fromtimestamp(NOW / 1000, dt.timezone.utc)
    start_dt = dt.datetime.fromtimestamp((NOW - 2 * 24 * 60 * BASE_MS) / 1000, dt.timezone.utc)
    yesterday = start_dt.strftime("%Y-%m-%d")
    for t in range(NOW - 2 * 24 * 60 * BASE_MS, int(end.replace(hour=0, minute=0, second=0, microsecond=0).timestamp() * 1000), BASE_MS):
        rows.append([t, 100, 100.1, 99.9, 100.05, 1, t + 59999, 100, 1, 1, 1, 0])
    store = CandleStore(path=str(tmp_path / "c.db"))
    conn = RestConnectivity()
    try:
        stats = build_history_from_bulk_then_rest(Broker({}, fail=True), store, SYM, days=2,
                                                  now_ms=NOW, fetch_bytes=_bulk_fetcher({yesterday: rows}),
                                                  connectivity=conn)
        assert stats["bulk_rows"] > 0
        assert stats["collected_candles"] > 0
        assert stats["history_ready"] is False
        assert len(store.fetch_range(SYM, NOW - 2 * 24 * 60 * BASE_MS, NOW)) == stats["bulk_rows"]
    finally:
        store.close()


def test_no_redownload_of_existing_history(tmp_path):
    src = _source(days=2)
    calls = []

    def fetch(url):
        calls.append(url)
        return _bulk_fetcher({})(url)

    store = CandleStore(path=str(tmp_path / "c.db"))
    conn = RestConnectivity()
    try:
        first = build_history_from_bulk_then_rest(Broker(src), store, SYM, days=2, now_ms=NOW,
                                                  fetch_bytes=fetch, connectivity=conn)
        assert first["history_ready"] is True
        n = len(calls)
        second = build_history_from_bulk_then_rest(Broker(src), store, SYM, days=2, now_ms=NOW,
                                                   fetch_bytes=fetch, connectivity=conn)
        assert second.get("skipped") is True
        assert len(calls) == n                        # no bulk file downloaded twice
        assert store.duplicates(SYM) == 0
    finally:
        store.close()


def test_api_stays_responsive_during_rest_failures(tmp_path):
    from fta.gui import create_gui_app
    c = TestClient(create_gui_app(skills_root="skills", memory_db=":memory:",
                                  config_path=str(tmp_path / "cfg.json")))
    for _ in range(5):
        assert c.get("/health").status_code == 200
        assert c.get("/api/runner/status").status_code == 200
        assert c.get("/api/status").status_code == 200


def test_runner_api_responsive_with_failing_rest(tmp_path, monkeypatch):
    from fta.app import Application
    from fta.execution import ExecutionService
    from fta.gui import create_gui_app

    class FailingBroker(Broker):
        def set_margin_mode_and_leverage(self, *a, **k): return True
        def set_position_mode_one_way(self): return True
        def open_positions(self): return []
        def open_orders(self): return []
        def open_algo_orders(self, symbol=None): return []
        def balances(self): return {"USDT": 1000.0}
        def reconciliation_snapshot(self, symbols=None):
            return {"positions": [], "open_orders": [], "open_algo_orders": []}

    # avoid real downloads: the build itself fails instantly, as a dead REST endpoint would
    import fta.data.rest as rest_mod
    monkeypatch.setattr(rest_mod, "build_history_from_bulk_then_rest",
                        lambda *a, **k: (_ for _ in ()).throw(TimeoutError("fapi unreachable")))

    cfg = Config(symbols=(SYM,), testnet=True, data_source="embedded")
    broker = FailingBroker({}, fail=True)
    ex = ExecutionService(broker, cfg, log=lambda *_: None, sleep=lambda *_: None)
    app = Application(cfg, ex)
    c = TestClient(create_gui_app(app=app, skills_root="skills", memory_db=":memory:",
                                  config_path=str(tmp_path / "cfg.json")))
    r = c.post("/api/runner/start")
    assert r.status_code == 200 and r.json()["ok"] is True
    try:
        for _ in range(10):
            assert c.get("/health").status_code == 200
            assert c.get("/api/status").status_code == 200
            assert c.get("/api/runner/status").status_code == 200
    finally:
        assert c.post("/api/runner/stop").status_code == 200


def test_logger_shutdown_is_bounded(tmp_path):
    import time as _t
    from fta import log as L

    class SlowListener:
        def stop(self):
            _t.sleep(5)

    old = dict(L._sink)
    try:
        L._sink.update(listener=SlowListener(), logger=None, path="x")
        t0 = _t.monotonic()
        L.shutdown_logging(timeout_s=0.05)
        assert _t.monotonic() - t0 < 1.0
    finally:
        L._sink.update(old)


def test_history_manager_shutdown_cancels_worker():
    import time as _t
    from fta.data.history import HistoryManager

    calls = []

    def build(sym, **kw):
        calls.append(sym)
        for _ in range(100):
            if kw.get("stop") and kw["stop"].is_set():
                return {"stopped": True}
            _t.sleep(0.01)
        return {"history_ready": True}

    hm = HistoryManager(build, max_workers=1, retry_after_s=0)
    st, _ = hm.poll("BTCUSDT", stop=threading.Event())
    assert st == "loading"
    _t.sleep(0.05)
    hm.shutdown()
    _t.sleep(0.2)
    assert hm.poll("BTCUSDT", stop=hm._stop)[0] == "stopped"
    assert calls.count("BTCUSDT") == 1                 # no rebuild after shutdown


def test_stop_runner_actually_stops_thread_and_build(tmp_path, monkeypatch):
    import time as _t
    import fta.data.rest as rest_mod
    from fta.app import Application
    from fta.execution import ExecutionService
    from fta.gui import create_gui_app

    seen = {"stopped": False}

    def slow_build(*a, **k):
        stop = k.get("stop")
        for _ in range(200):
            if stop is not None and stop.is_set():
                seen["stopped"] = True
                return {"stopped": True, "history_ready": False}
            _t.sleep(0.01)
        return {"history_ready": False}

    monkeypatch.setattr(rest_mod, "build_history_from_bulk_then_rest", slow_build)

    class B(Broker):
        def set_margin_mode_and_leverage(self, *a, **k): return True
        def set_position_mode_one_way(self): return True
        def open_positions(self): return []
        def open_orders(self): return []
        def open_algo_orders(self, symbol=None): return []
        def balances(self): return {"USDT": 1000.0}
        def reconciliation_snapshot(self, symbols=None):
            return {"positions": [], "open_orders": [], "open_algo_orders": []}

    cfg = Config(symbols=(SYM,), testnet=True, data_source="embedded")
    ex = ExecutionService(B({}, fail=True), cfg, log=lambda *_: None, sleep=lambda *_: None)
    app = Application(cfg, ex)
    c = TestClient(create_gui_app(app=app, skills_root="skills", memory_db=":memory:",
                                  config_path=str(tmp_path / "cfg.json")))
    assert c.post("/api/runner/start").json()["ok"] is True
    _t.sleep(0.3)
    r = c.post("/api/runner/stop")
    assert r.status_code == 200 and r.json()["ok"] is True
    assert r.json()["status"]["thread_alive"] is False
    assert c.get("/api/runner/status").json()["running"] is False
    # build worker polls stop every 10ms; allow it to observe after stop
    for _ in range(200):
        if seen["stopped"]:
            break
        _t.sleep(0.01)
    assert seen["stopped"] is True                     # build observed the stop signal


def test_recorder_mode_stops_promptly_no_build_ws_sync(tmp_path, monkeypatch):
    import time as _t
    from fta.app import Application
    from fta.execution import ExecutionService
    from fta.gui import create_gui_app
    import fta.gui_runner as gr

    called = {"history": 0, "ws": 0, "sync": 0}

    class _HM:
        def __init__(self, *a, **k): called["history"] += 1
        def poll(self, *a, **k): return ("done", {"history_ready": False})
        def shutdown(self): pass
    class _WS:
        def __init__(self, *a, **k): called["ws"] += 1
        def start(self): called["ws"] += 1
        def stop(self): pass
        connected=False
        last_msg_ts=0.0
    def _sync(*a, **k): called["sync"] += 1; return {"fetched":0}

    monkeypatch.setattr(gr, "HistoryManager", _HM, raising=False)
    monkeypatch.setattr(gr, "KlineWS", _WS, raising=False)
    monkeypatch.setattr(gr, "_sync_candles", _sync, raising=False)

    class B(Broker):
        def set_margin_mode_and_leverage(self, *a, **k): return True
        def set_position_mode_one_way(self): return True
        def open_positions(self): return []
        def open_orders(self): return []
        def open_algo_orders(self, symbol=None): return []
        def balances(self): return {"USDT": 1000.0}
        def reconciliation_snapshot(self, symbols=None):
            return {"positions": [], "open_orders": [], "open_algo_orders": []}

    cfg = Config(symbols=(SYM,), testnet=True, data_source="recorder",
                 recorder_status_path=str(tmp_path / "recorder.status.json"))
    ex = ExecutionService(B({}, fail=True), cfg, log=lambda *_: None, sleep=lambda *_: None)
    app = Application(cfg, ex)
    c = TestClient(create_gui_app(app=app, skills_root="skills", memory_db=":memory:",
                                  config_path=str(tmp_path / "cfg.json")))
    assert c.post("/api/runner/start").json()["ok"] is True
    _t.sleep(0.2)
    r = c.post("/api/runner/stop")
    assert r.status_code == 200 and r.json()["ok"] is True
    assert r.json()["status"]["thread_alive"] is False
    assert c.get("/api/runner/status").json()["running"] is False
    assert called["history"] == 0
    assert called["ws"] == 0
    assert called["sync"] == 0


def test_stale_task_is_not_refetched(tmp_path):
    src = _source(days=2)
    store = CandleStore(path=str(tmp_path / "c.db"))
    conn = RestConnectivity()
    try:
        b = Broker(src)
        first = build_history_from_bulk_then_rest(b, store, SYM, days=2, now_ms=NOW,
                                                  fetch_bytes=_bulk_fetcher({}), connectivity=conn)
        assert first["history_ready"] is True
        start = first["start_ms"]
        # a stale failed task for an already-covered range
        store.upsert_history_task(SYM, start, start + 60 * BASE_MS, status="failed", attempts=3)
        calls_before = b.calls
        second = build_history_from_bulk_then_rest(b, store, SYM, days=2, now_ms=NOW,
                                                   fetch_bytes=_bulk_fetcher({}), connectivity=conn)
        assert second.get("skipped") is True or second["history_ready"] is True
        assert b.calls == calls_before                  # no REST request for covered minutes
        assert store.get_history_task(SYM, start, start + 60 * BASE_MS)["status"] == "done"
        assert store.duplicates(SYM) == 0
    finally:
        store.close()


def test_partially_covered_task_fetches_only_missing_minutes(tmp_path):
    start = NOW - 2 * 24 * 60 * BASE_MS
    store = CandleStore(path=str(tmp_path / "c.db"))
    conn = RestConnectivity()
    try:
        # half of the task range is already stored, the rest is missing
        covered = [_candle(start + i * BASE_MS) for i in range(1000)]
        store.write_many(covered, SYM, source="rest_bulk")
        task_end = start + 2000 * BASE_MS
        store.upsert_history_task(SYM, start, task_end, status="failed", attempts=1)
        seen = []

        class Recording(Broker):
            def rest_klines(self, symbol, interval="1m", start=None, end=None, limit=1000, timeout=None):
                seen.append((start, end))
                return super().rest_klines(symbol, interval=interval, start=start, end=end,
                                           limit=limit, timeout=timeout)

        src = {(NOW - i * BASE_MS) // 1000: _candle(NOW - i * BASE_MS) for i in range(1, 2881)}
        b = Recording(src)
        stats = build_history_from_bulk_then_rest(b, store, SYM, days=2, now_ms=NOW,
                                                  fetch_bytes=_bulk_fetcher({}), connectivity=conn)
        assert stats["history_ready"] is True
        pages = [(a, b) for a, b in seen if a is not None]
        assert pages, "expected one REST page"
        assert pages[0][0] * 1000 >= start + 1000 * BASE_MS     # skipped the covered prefix
        assert store.duplicates(SYM) == 0
        assert not store.pending_history_tasks(SYM)
    finally:
        store.close()


def test_backfill_range_skips_when_circuit_open(tmp_path):
    from fta.data.store import backfill_range
    from fta.data import CandleBook

    class CountingBroker(Broker):
        pass

    store = CandleStore(path=str(tmp_path/"noop.db"))
    book = CandleBook(store, SYM)
    conn = RestConnectivity()
    conn.fail(TimeoutError("dead"), source="test")
    b = CountingBroker({}, fail=True)
    n = backfill_range(b, store, book, SYM, NOW - 100 * BASE_MS, NOW,
                       connectivity=conn)
    assert n == 0 and b.calls == 0


def test_per_minute_sync_skips_when_circuit_open(tmp_path):
    from fta.data import CandleBook
    from fta.data.rest import sync_closed_1m

    store = CandleStore(path=str(tmp_path/"noop.db"))
    book = CandleBook(store, SYM)
    conn = RestConnectivity()
    conn.fail(TimeoutError("dead"), source="test")
    b = Broker({}, fail=True)
    res = sync_closed_1m(b, store, book, SYM, cfg=None, connectivity=conn)
    assert res.get("skipped") is True and b.calls == 0


def test_ws_gap_backfill_respects_circuit(tmp_path):
    from fta.data import KlineWS, CandleBook

    store = CandleStore(path=str(tmp_path/"noop.db"))
    book = CandleBook(store, SYM)
    conn = RestConnectivity()
    conn.fail(TimeoutError("dead"), source="test")
    b = Broker({}, fail=True)
    ws = KlineWS(b, store, book, SYM)
    calls = []
    ws._backfill = lambda *a, **k: calls.append(a)
    import fta.data.connectivity as conn_mod
    old = conn_mod._DEFAULT
    conn_mod._DEFAULT = conn
    try:
        ws._handle_kline({"k": {"t": NOW, "x": True, "o": 100, "h": 101,
                                "l": 99, "c": 100.5, "v": 1, "q": 1, "n": 1, "V": 1}})
        assert calls == []
    finally:
        conn_mod._DEFAULT = old
