"""CandleBook incremental timeframe preparation == fresh recomputation, exactly."""
from fta.data.store import CandleStore, CandleBook, BASE_MS
from fta.indicators import Candle

SYM = "BTCUSDT"


def _mk(t_ms, px=100.0, v=1.0, step=1):
    return Candle(t=t_ms//1000, o=px, h=px+0.5, l=px-0.5, c=px+0.1*step, v=v)


def _book(tmp_path, n=400):
    s = CandleStore(path=str(tmp_path/"c.db"))
    b = CandleBook(s, SYM, warmup=100)
    start = 1_796_400_000_000
    rows = [_mk(start + i*BASE_MS, 100+i*0.01, v=1.0+i*0.001, step=i % 3) for i in range(n)]
    b.merge_closed(rows, end_ms=start + n*BASE_MS)
    return b, start, n


def _assert_equiv(book, tf):
    m1 = book.snapshot_1m()
    fresh = book._derive_strict(m1, tf)
    cached = book._derive_strict_cached(m1, tf)
    assert len(fresh) == len(cached), tf
    for a, b in zip(fresh, cached):
        assert (a.t, a.o, a.h, a.l, a.c, a.v) == (b.t, b.o, b.h, b.l, b.c, b.v), tf


def test_incremental_tf_exactly_matches_fresh_rebuild(tmp_path):
    book, start, n = _book(tmp_path)
    for tf in ("1m", "5m", "15m", "30m", "1h", "4h", "1d", "1w"):
        _assert_equiv(book, tf)
    # incremental append: one new closed 1m
    last = start + n*BASE_MS
    book.on_closed_1m(_mk(last, 200.0, v=5.0), end_ms=last + BASE_MS)
    for tf in ("1m", "5m", "15m", "30m", "1h", "4h", "1d", "1w"):
        _assert_equiv(book, tf)
    # cache returns identical object on repeat (memoized) and no stale state
    for tf in ("1m", "5m", "1h"):
        _assert_equiv(book, tf)


def test_no_forming_candle_leakage_and_alignment(tmp_path):
    book, start, n = _book(tmp_path, n=130)
    tf = "5m"
    m1 = book.snapshot_1m()
    last_end_ms = int(m1[-1].t)*1000 + BASE_MS
    series = book._derive_strict_cached(m1, tf)
    assert series
    assert all((int(c.t)*1000) + 5*60*1000 <= last_end_ms for c in series)          # complete buckets only
    assert series == book._derive_strict(m1, tf)


def test_rest_reconciliation_replace_is_reflected(tmp_path):
    book, start, n = _book(tmp_path)
    for tf in ("5m", "1h"):
        _assert_equiv(book, tf)
    epoch0 = book._m1_epoch
    # REST recheck last closed minute with a revised value (REST authoritative, replace=True)
    last = start + (n-1)*BASE_MS
    revised = _mk(last, 999.0, v=99.0); revised.o = 999.0; revised.h = 1000.0; revised.l = 998.0; revised.c = 999.5
    book.merge_closed([revised], replace=True, end_ms=start + n*BASE_MS)
    assert book._m1_epoch > epoch0                                                  # mutation bumps epoch -> cache invalidated
    for tf in ("1m", "5m", "1h"):
        _assert_equiv(book, tf)


def test_gap_hole_fill_is_reflected(tmp_path):
    book, start, n = _book(tmp_path, n=130)
    # introduce a hole by removing one 1m from inside, then verify cached == fresh (incomplete bucket excluded)
    with book._lock:
        book._m1 = [c for c in book._m1 if int(c.t)*1000 != start + 65*BASE_MS]
        book._bump_epoch()
    _assert_equiv(book, "5m"); _assert_equiv(book, "1m")
    # fill the hole -> bucket can become complete again
    book.merge_closed([_mk(start + 65*BASE_MS, 101.0, v=2.0)], end_ms=start + 131*BASE_MS)
    _assert_equiv(book, "5m"); _assert_equiv(book, "1m")


def test_frame_memoization_exact_and_invalidates_on_change(tmp_path, monkeypatch):
    book, start, n = _book(tmp_path)
    import fta.data.store as store_mod
    calls = {"n": 0}
    orig = store_mod.compute_frame
    def counting(series, swing_lookback=10, warmup=100):
        calls["n"] += 1
        return orig(series, swing_lookback=swing_lookback, warmup=warmup)
    monkeypatch.setattr(store_mod, "compute_frame", counting)
    f1, _ = book.frames_with_status(warmup=100, history_start_ms=start, history_end_ms=start + n*BASE_MS)
    c1 = calls["n"]
    # second call, no _m1 change -> NOT recomputed (memoized); output identical
    f2, _ = book.frames_with_status(warmup=100, history_start_ms=start, history_end_ms=start + n*BASE_MS)
    assert calls["n"] == c1
    assert set(f1) == set(f2)
    for tf in f1:
        assert (f1[tf].close, f1[tf].ema20, f1[tf].ema50, f1[tf].rsi, f1[tf].hist, f1[tf].adx) == \
               (f2[tf].close, f2[tf].ema20, f2[tf].ema50, f2[tf].rsi, f2[tf].hist, f2[tf].adx)
    # latest closed data still used: new closed 1m -> recomputed, newest data reflected
    last = start + n*BASE_MS
    book.on_closed_1m(_mk(last, 999.0, v=9.0), end_ms=last + BASE_MS)
    f3, _ = book.frames_with_status(warmup=100, history_start_ms=start, history_end_ms=last + BASE_MS)
    assert calls["n"] > c1                                                # invalidated + recomputed
    assert f3["1m"].close == 999.1   # _mk sets c=px+0.1*step; latest closed used                                        # latest closed candle used for trading analysis
    assert "1m" in f3 and calls["n"] > c1   # recomputed with latest; closed-only strict re-derivation
