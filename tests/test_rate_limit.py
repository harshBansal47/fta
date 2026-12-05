"""Rate limiter pacing + async REST collection."""
import threading
import time

import pytest

from fta.data.rate_limit import RateLimiter


def test_min_interval_between_acquires():
    rl = RateLimiter(weight_per_min=10000, min_interval_s=0.05, window_s=1.0)
    t0 = time.monotonic()
    for _ in range(4):
        rl.acquire(weight=1)
    elapsed = time.monotonic() - t0
    assert elapsed >= 0.14                    # 3 gaps of 50ms
    assert rl.acquired == 4


def test_weight_cap_within_window():
    rl = RateLimiter(weight_per_min=10, min_interval_s=0.0, window_s=0.2)
    t0 = time.monotonic()
    for _ in range(4):                       # 4 x 5 = 20 weight > 10 cap -> must wait a window
        rl.acquire(weight=5)
    assert time.monotonic() - t0 >= 0.18
    st = rl.stats()
    assert st["weight_in_window"] <= 10 + 1e-9


def test_thread_safe_acquire_counts():
    rl = RateLimiter(weight_per_min=100000, min_interval_s=0.0, window_s=1.0)
    def worker():
        for _ in range(25):
            rl.acquire(weight=1)
    ts = [threading.Thread(target=worker) for _ in range(4)]
    [t.start() for t in ts]; [t.join() for t in ts]
    assert rl.acquired == 100


def test_fetch_page_uses_limiter(tmp_path):
    from fta.data.rest import _fetch_page
    from fta.indicators import Candle

    class B:
        def rest_klines(self, symbol, interval="1m", start=None, end=None, limit=1000):
            return [Candle(start, 1, 1, 1, 1, 1)]

    class L:
        def __init__(self): self.calls = []
        def acquire(self, weight=5): self.calls.append(weight); return 0.0

    lim = L()
    out = _fetch_page(B(), "BTCUSDT", 0, 60_000, 1000, timeout=None, max_retries=1, limiter=lim)
    assert len(out) == 1 and lim.calls == [5]


def test_async_collection_writes_in_order(tmp_path):
    import asyncio
    from fta.data import CandleStore
    from fta.data.rest import rest_fetch_range_async
    from fta.indicators import Candle
    from fta.data.rate_limit import RateLimiter

    now = 1_800_000_000_000
    src = {t // 1000: Candle(t // 1000, 100, 101, 99, 100.5, 1) for t in range(now - 3000 * 60_000, now, 60_000)}

    class B:
        def rest_klines(self, symbol, interval="1m", start=None, end=None, limit=1000):
            ts = sorted(t for t in src if t >= start and t <= end)
            return [src[t] for t in ts[:limit]]

    store = CandleStore(path=str(tmp_path / "c.db"))
    try:
        lim = RateLimiter(weight_per_min=100000, min_interval_s=0.0)
        r = asyncio.run(rest_fetch_range_async(B(), store, "BTCUSDT", now - 3000 * 60_000, now,
                                              page=1000, max_concurrency=3, limiter=lim))
        rows = store.fetch_range("BTCUSDT", now - 3000 * 60_000, now)
        assert r["fetched"] == 3000 and len(rows) == 3000
        assert [c.t for c in rows] == sorted(c.t for c in rows)
    finally:
        store.close()
