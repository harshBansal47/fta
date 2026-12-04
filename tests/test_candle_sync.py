"""Regression tests for the live data path: window size, paged backfill, holes, REST-wins, corrupt files, WS handler."""
import os, random, time
import pytest
from fta.indicators import Candle
from fta.candles import (CandleStore, CandleBook, KlineWS, sync_closed_1m, required_1m, BASE_MS)

NOW = 1_800_000_000_000            # minute-aligned "now" (ms)
SYM = "BTCUSDT"


def make_source(n, now_ms=NOW, seed=7, drop=()):
    """n closed 1m candles ending right before now_ms, plus the in-progress candle at now_ms."""
    rng, p, out = random.Random(seed), 100.0, {}
    for k in range(n, -1, -1):
        t_ms = now_ms - k * BASE_MS
        o = p; p *= 1 + rng.gauss(0, 0.0005)
        out[t_ms // 1000] = Candle(t_ms // 1000, o, max(o, p) * 1.0002, min(o, p) * 0.9998, p, 10 + rng.random())
    for t in drop:
        out.pop(t // 1000, None)
    return out


class FakeBroker:
    def __init__(self, source):
        self.source, self.calls = source, 0
    def rest_klines(self, symbol, interval="1m", start=None, end=None, limit=1000):
        self.calls += 1
        ts = sorted(t for t in self.source if (start is None or t >= start) and (end is None or t <= end))
        return [self.source[t] for t in ts[:limit]]          # like Binance: first `limit` candles after start


@pytest.fixture
def store(tmp_path):
    s = CandleStore(path=str(tmp_path / "candles.db"))
    yield s
    s.close()


def test_default_window_builds_all_required_frames_and_old_window_did_not(store):
    n = required_1m() + 200
    store.write_many([c for c in make_source(n).values() if c.t * 1000 < NOW], SYM, "1m", "rest"); store.flush()
    book = CandleBook(store, SYM); book.hydrate(end_ms=NOW)
    assert book.data_healthy()
    assert {"1m", "5m", "15m", "1h", "4h"} <= set(book.frames())
    # the previous 2000-candle window (and a 200-candle first sync) can never warm up 1h/4h -> "insufficient_frames"
    small = CandleBook(store, SYM, maxlen=2000, need_1m=100); small.hydrate(end_ms=NOW)
    assert not ({"1h", "4h"} <= set(small.frames()))


def test_30m_and_1w_strict_resampling_and_weekly_warmup_cache():
    class FrameStore:
        def __init__(self, daily, weekly):
            self.daily, self.weekly, self.calls = daily, weekly, []
        def derive_tf(self, symbol, tf, start_ms, end_ms):
            self.calls.append(tf)
            return self.daily if tf == "1d" else self.weekly

    def candles(count, step):
        out = []
        for i in range(count):
            px = 100 + i * 0.1
            out.append(Candle(i*step, px, px+1, px-1, px+0.2, 10+i%3))
        return out

    # One full UTC week exercises strict minute-to-30m/1w bucket boundaries.
    raw_week = candles(7*24*60, 60)
    for candle in raw_week:
        candle.t += 4*24*60*60  # 1970-01-05, Monday 00:00 UTC
    book = CandleBook(FrameStore([], []), SYM, need_1m=1)
    assert len(book._derive_strict(raw_week, "30m")) == 7*48
    assert len(book._derive_strict(raw_week, "1w")) == 1

    store = FrameStore(candles(105, 86400), candles(50, 7*86400))
    historical_book = CandleBook(store, SYM, need_1m=1)
    frames, status = historical_book.frames_with_status(
        history_start_ms=0, history_end_ms=365*24*60*60*1000)
    assert {"1d", "1w"} <= set(frames)
    assert status["1w"]["candles"] == 50
    historical_book.frames_with_status(
        history_start_ms=0, history_end_ms=365*24*60*60*1000)
    assert store.calls == ["1d", "1w"]

    short_store = FrameStore(candles(105, 86400), candles(49, 7*86400))
    short_book = CandleBook(short_store, SYM, need_1m=1)
    short_frames, _ = short_book.frames_with_status(
        history_start_ms=0, history_end_ms=365*24*60*60*1000)
    assert "1w" not in short_frames


def test_first_sync_pages_full_history_then_only_new_minute(store):
    src = make_source(required_1m() + 50)
    b = FakeBroker(src); book = CandleBook(store, SYM)
    r = sync_closed_1m(b, store, book, SYM, now_ms=NOW)
    assert r["healthy"] and r["candles"] >= book.need
    assert b.calls <= 45                                                  # ~26 pages + recent check, not thousands
    frames, status = book.frames_with_status()
    assert {"1m", "5m", "15m", "1h", "4h"} <= set(frames)
    assert {"1m", "5m", "15m", "1h", "4h"} <= set(status)
    assert all(status[tf]["candles"] >= 105 for tf in ("1m", "5m", "15m", "1h", "4h"))
    assert status["1m"]["last_close_time_ms"] == NOW
    assert max(c.t for c in book.snapshot_1m()) * 1000 == NOW - BASE_MS   # in-progress candle never stored
    store.flush(); assert store.duplicates(SYM) == 0
    # next minute: the previous minute is now closed; only ~2 calls
    b.calls = 0
    r2 = sync_closed_1m(b, store, book, SYM, now_ms=NOW + BASE_MS)
    assert r2["healthy"] and b.calls <= 3


def test_exchange_side_hole_is_recorded_once_not_refetched_forever(store):
    hole = [NOW - 5000 * BASE_MS + i * BASE_MS for i in range(5)]
    b = FakeBroker(make_source(required_1m() + 50, drop=hole)); book = CandleBook(store, SYM)
    r = sync_closed_1m(b, store, book, SYM, now_ms=NOW)
    assert not r["healthy"]                                               # trading must stay blocked
    assert store.open_gaps(SYM) or book.confirmed_holes
    b.calls = 0
    sync_closed_1m(b, store, book, SYM, now_ms=NOW)
    assert b.calls <= 2                                                   # confirmed hole is not hammered


def test_rest_overrides_ws_value_and_reports_mismatch(store):
    src = make_source(required_1m() + 50); b = FakeBroker(src); book = CandleBook(store, SYM)
    sync_closed_1m(b, store, book, SYM, now_ms=NOW)
    last_t = NOW // 1000 - 60
    bad = Candle(last_t, 1, 2, 0.5, 1.5, 3)
    book.merge_closed([bad], replace=True, end_ms=NOW)                     # pretend a WS candle disagreed
    r = sync_closed_1m(b, store, book, SYM, now_ms=NOW)
    assert r["mismatches"] >= 1
    assert [c for c in book.snapshot_1m() if c.t == last_t][0].c == src[last_t].c


def test_corrupt_partition_is_quarantined_not_overwritten(store):
    c1 = Candle(NOW // 1000 - 120, 1, 2, 0.5, 1.5, 3); c2 = Candle(NOW // 1000 - 60, 1.5, 2, 1, 1.8, 4)
    store.write_many([c1], SYM, "1m", "rest"); store.flush()
    path = store._partition_path(SYM, "1m", (NOW // 1000 - 120) * 1000)
    open(path, "wb").write(b"not a parquet file")
    store.write_many([c2], SYM, "1m", "rest"); store.flush()
    assert [f for f in os.listdir(os.path.dirname(path)) if ".corrupt-" in f]   # kept for inspection
    assert [c.t for c in store.fetch_range(SYM, 0, 2**62)] == [c2.t]


def test_ws_handler_closed_only_idempotent_and_gap_backfill(store):
    src = make_source(required_1m() + 50); b = FakeBroker(src); book = CandleBook(store, SYM)
    sync_closed_1m(b, store, book, SYM, now_ms=NOW)
    ws = KlineWS(b, store, book, SYM)
    def msg(t_ms, x=True, price=100.0):
        return {"k": {"t": t_ms, "x": x, "o": price, "h": price, "l": price, "c": price, "v": 1, "q": 1, "n": 1, "V": 1}}
    t1 = NOW                                                               # the next closed minute
    src[t1 // 1000] = Candle(t1 // 1000, 100, 100, 100, 100, 1)
    assert ws._handle_kline(msg(t1, x=False)) is False                    # in-progress ignored
    n0 = len(book.snapshot_1m())
    assert ws._handle_kline(msg(t1)) is True and len(book.snapshot_1m()) == n0 + 1
    ws._handle_kline(msg(t1)); assert len(book.snapshot_1m()) == n0 + 1   # duplicate message: no-op
    # WS skips 3 minutes: the handler must backfill them over REST first
    t5 = NOW + 4 * BASE_MS
    for k in range(1, 5):
        src[(NOW + k * BASE_MS) // 1000] = Candle((NOW + k * BASE_MS) // 1000, 100, 100, 100, 100, 1)
    ws._handle_kline(msg(t5))
    got = {c.t for c in book.snapshot_1m()}
    assert all((NOW + k * BASE_MS) // 1000 in got for k in range(0, 5))


def test_speed_budget(store):
    n = required_1m() + 200
    store.write_many([c for c in make_source(n).values() if c.t * 1000 < NOW], SYM, "1m", "rest"); store.flush()
    book = CandleBook(store, SYM)
    t0 = time.time(); book.hydrate(end_ms=NOW); hydrate_s = time.time() - t0
    t0 = time.time(); book.frames(); frames_s = time.time() - t0
    t0 = time.time(); store.write_many([Candle(NOW // 1000, 1, 1, 1, 1, 1)], SYM, "1m", "ws"); store.flush(); write_s = time.time() - t0
    print(f"hydrate {hydrate_s:.2f}s frames {frames_s:.2f}s write+flush {write_s:.2f}s")
    assert hydrate_s < 5 and frames_s < 3 and write_s < 2
