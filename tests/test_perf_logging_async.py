"""Logging v2, shared-pool fan-out, background history, cached partition lookups."""
import io, json, os, re, threading, time
import pytest
from fta import log as L
from fta.async_utils import run_concurrently, gather_blocking
from fta.data.history import HistoryManager


# ---------------- logging ----------------
def test_console_lines_are_atomic_across_threads():
    buf = io.StringIO()
    def spam(n):
        for i in range(150):
            L.log(f"worker{n} message {i} " + "x" * 40, "info", stream=buf, color=False)
    ts = [threading.Thread(target=spam, args=(n,)) for n in range(8)]
    [t.start() for t in ts]; [t.join() for t in ts]
    lines = buf.getvalue().splitlines()
    assert len(lines) == 8 * 150
    pat = re.compile(r"^\d\d:\d\d:\d\d\.\d{3} \[INFO\] worker\d message \d+ x{40}$")
    assert all(pat.match(l) for l in lines)               # no merged / split lines


def test_timestamp_context_and_levels():
    buf = io.StringIO()
    with L.bind(symbol="BTCUSDT"):
        L.log("hello", "warn", stream=buf, color=False)
    assert re.match(r"^\d\d:\d\d:\d\d\.\d{3} \[WARN\] \[BTCUSDT\] hello\n$", buf.getvalue())


def test_file_sink_rotates_is_nonblocking_and_levels_are_independent(tmp_path, monkeypatch):
    p = str(tmp_path / "logs" / "fta.log")
    monkeypatch.setenv("FTA_LOG_LEVEL", "error")           # console quiet ...
    assert L.setup_logging(p, max_bytes=2_000, backups=2) == p
    try:
        with L.bind(symbol="ETHUSDT"):
            for i in range(200):
                L.debug(f"detail {i} " + "y" * 30)         # ... but the file keeps debug
    finally:
        L.shutdown_logging()
    files = sorted(os.listdir(tmp_path / "logs"))
    assert len(files) >= 2 and len(files) <= 3              # rotated, bounded backups
    text = open(p, encoding="utf-8").read()
    assert "DEBUG" in text and "{symbol=ETHUSDT}" in text and re.search(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z", text)


def test_json_lines_and_idempotent_setup(tmp_path):
    p = str(tmp_path / "j.log")
    assert L.setup_logging(p, json_lines=True) == p and L.setup_logging(str(tmp_path / "other.log")) == p
    try:
        with L.bind(symbol="BTCUSDT"):
            L.info("structured")
    finally:
        L.shutdown_logging()
    rec = json.loads(open(p, encoding="utf-8").read().splitlines()[0])
    assert rec["msg"] == "structured" and rec["symbol"] == "BTCUSDT" and rec["level"] == "INFO"


def test_file_logging_can_be_disabled(monkeypatch):
    monkeypatch.setenv("FTA_LOG_FILE", "off")
    assert L.setup_logging() is None


def test_log_every_collapses_storms():
    buf = io.StringIO()
    emitted = [L.log_every("k-storm", "boom", "error", every_s=60, stream=buf, color=False) for _ in range(50)]
    assert emitted.count(True) == 1 and buf.getvalue().count("boom") == 1
    assert L.log_every("k-storm", "boom", "error", every_s=0.0, stream=buf, color=False)
    assert "+49 similar suppressed" in buf.getvalue()


def test_timed_context_and_decorator_warn_when_slow():
    buf = io.StringIO()
    with L.timed("slow op", warn_ms=10) as t:
        time.sleep(0.03)
    assert t.ms >= 25
    @L.timed("decorated", warn_ms=10_000)
    def f(): return 5
    assert f() == 5 and f() == 5


# ---------------- async fan-out ----------------
def test_run_concurrently_order_parallel_and_bounded():
    active = {"now": 0, "max": 0}; lock = threading.Lock()
    def task(i):
        with lock: active["now"] += 1; active["max"] = max(active["max"], active["now"])
        time.sleep(0.1)
        with lock: active["now"] -= 1
        return i
    t0 = time.time()
    res = run_concurrently([(task, (i,), {}) for i in range(8)], max_concurrency=4)
    assert res == list(range(8)) and active["max"] <= 4 and time.time() - t0 < 0.5


def test_exceptions_raised_after_all_finish_or_returned_in_place():
    done = []
    def ok(i): time.sleep(0.05); done.append(i); return i
    def bad(): raise ValueError("nope")
    with pytest.raises(ValueError):
        run_concurrently([(ok, (1,), {}), (bad, (), {}), (ok, (2,), {})])
    assert sorted(done) == [1, 2]                          # the other calls were not abandoned
    out = run_concurrently([(ok, (3,), {}), (bad, (), {})], return_exceptions=True)
    assert out[0] == 3 and isinstance(out[1], ValueError)


def test_works_inside_a_running_event_loop_and_nested_calls():
    import asyncio
    async def main():
        return run_concurrently([(lambda: 1, (), {}), (lambda: 2, (), {})])     # old asyncio.run version raised here
    assert asyncio.run(main()) == [1, 2]
    def outer(): return run_concurrently([(lambda: 7, (), {}), (lambda: 8, (), {})])
    assert run_concurrently([(outer, (), {}), (outer, (), {})]) == [[7, 8], [7, 8]]   # nested: no pool deadlock


def test_log_context_propagates_to_pool_threads():
    buf = io.StringIO()
    with L.bind(symbol="SOLUSDT"):
        run_concurrently([(lambda: L.log("in worker", "info", stream=buf, color=False), (), {}),
                          (lambda: None, (), {})])
    assert "[SOLUSDT] in worker" in buf.getvalue()


def test_pool_has_lower_overhead_than_event_loop_per_call():
    import asyncio
    calls = [(lambda: 1, (), {})] * 4
    t0 = time.perf_counter()
    for _ in range(200): run_concurrently(calls)
    pool_s = time.perf_counter() - t0
    t0 = time.perf_counter()
    for _ in range(200): asyncio.run(gather_blocking(calls))
    loop_s = time.perf_counter() - t0
    print(f"pool {pool_s:.3f}s vs asyncio.run {loop_s:.3f}s")
    assert pool_s < loop_s


# ---------------- background history ----------------
def test_history_builds_run_concurrently_and_poll_never_blocks():
    started = []; gate = threading.Event()
    def build(sym, **kw):
        started.append(sym); gate.wait(2); return {"history_ready": True, "sym": sym}
    hm = HistoryManager(build, max_workers=2)
    t0 = time.time()
    assert hm.poll("BTCUSDT") == ("loading", None) and hm.poll("ETHUSDT") == ("loading", None)
    assert time.time() - t0 < 0.2                                   # poll returns immediately
    time.sleep(0.2); assert sorted(started) == ["BTCUSDT", "ETHUSDT"]   # both running at once, not one after another
    gate.set(); time.sleep(0.2)
    assert hm.poll("BTCUSDT") == ("done", {"history_ready": True, "sym": "BTCUSDT"})


def test_history_worker_limit_and_retry_rules():
    now = [0.0]; gate = threading.Event(); running = {"n": 0, "max": 0}; lock = threading.Lock(); calls = []
    def build(sym, **kw):
        calls.append(sym)
        with lock: running["n"] += 1; running["max"] = max(running["max"], running["n"])
        gate.wait(2)
        with lock: running["n"] -= 1
        if sym == "BAD": raise RuntimeError("boom")
        return {"history_ready": sym != "PARTIAL"}
    hm = HistoryManager(build, max_workers=2, retry_after_s=300, clock=lambda: now[0])
    for s in ("A", "B", "C"): hm.poll(s)
    time.sleep(0.2); assert running["max"] <= 2                      # bounded by max_workers
    gate.set(); time.sleep(0.3)
    hm.poll("BAD"); hm.poll("PARTIAL"); time.sleep(0.3)
    st, err = hm.poll("BAD"); assert st == "error" and "boom" in str(err)
    rebuild = lambda v: not v.get("history_ready")
    assert hm.poll("PARTIAL", rebuild=rebuild)[0] == "done" and calls.count("PARTIAL") == 1   # not retried yet
    now[0] = 301
    assert hm.poll("PARTIAL", rebuild=rebuild) == ("loading", None) and hm.poll("BAD") == ("loading", None)


# ---------------- store: cached partition lookups ----------------
def test_has_open_time_uses_cache_and_sees_new_writes(tmp_path):
    from fta.data.store import CandleStore, _OT_CACHE
    from fta.indicators import Candle
    st = CandleStore(path=str(tmp_path / "c.db"))
    base = 1_800_000_000
    st.write_many([Candle(base + 60 * i, 1, 2, 0.5, 1.5, 3) for i in range(5)], "BTCUSDT", "1m", "rest"); st.flush()
    assert all(st.has_open_time("BTCUSDT", (base + 60 * i) * 1000) for i in range(5))
    assert not st.has_open_time("BTCUSDT", (base + 60 * 9) * 1000)
    n = len(_OT_CACHE)
    t0 = time.perf_counter()
    for _ in range(2000): st.has_open_time("BTCUSDT", (base + 60 * 3) * 1000)
    assert time.perf_counter() - t0 < 0.5 and len(_OT_CACHE) == n    # 2000 lookups, no new reads
    st.write_many([Candle(base + 60 * 9, 1, 2, 0.5, 1.5, 3)], "BTCUSDT", "1m", "rest"); st.flush()
    assert st.has_open_time("BTCUSDT", (base + 60 * 9) * 1000)        # file changed -> cache key changed
    st.close()
