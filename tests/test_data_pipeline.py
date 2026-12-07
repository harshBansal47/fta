import os, time
import pytest
from fta.indicators import Candle
from fta.data import CandleStore, CandleBook
from fta.data.store import sync_closed_1m
from fta.data.rest import (rest_fetch_range_resumable, build_history_from_bulk_then_rest,
                           _parse_binance_kline_csv)

BASE_MS = 60_000
NOW = 1_800_000_000_000
SYM = "BTCUSDT"


def mk(ts_ms, px=100.0, v=1.0):
    c = Candle(t=ts_ms//1000, o=px, h=px+0.1, l=px-0.1, c=px+0.05, v=v)
    return c


class FakeBroker:
    def __init__(self, source):
        self.source = dict(source)
        self.calls = 0
    def rest_klines(self, symbol, interval="1m", start=None, end=None, limit=1000):
        self.calls += 1
        ts = sorted(t for t in self.source if (start is None or t >= start) and (end is None or t <= end))
        return [self.source[t] for t in ts[:limit]]


def test_chunking_and_resumability(tmp_path):
    # 2500 minutes => multiple 1000-candle chunks
    src = { (NOW - i*BASE_MS)//1000: mk(NOW - i*BASE_MS, 100+i*0.01) for i in range(1, 2501) }
    b = FakeBroker(src)
    store = CandleStore(path=str(tmp_path/"c.db"))
    try:
        r1 = rest_fetch_range_resumable(b, store, SYM, NOW-2500*BASE_MS, NOW, page=1000, pause_s=0)
        assert r1["fetched"] > 0
        rows = store.fetch_range(SYM, NOW-2500*BASE_MS, NOW)
        assert len(rows) == 2500
        calls_after_first = b.calls
        # resumable: rerun should fetch nothing new
        r2 = rest_fetch_range_resumable(b, store, SYM, NOW-2500*BASE_MS, NOW, page=1000, pause_s=0)
        rows2 = store.fetch_range(SYM, NOW-2500*BASE_MS, NOW)
        assert len(rows2) == 2500
        assert r2["fetched"] == 0
        assert store.duplicates(SYM) == 0
    finally:
        store.close()


def test_rest_stops_after_empty_page_instead_of_scanning_minute_by_minute(tmp_path):
    class EmptyBroker:
        calls = 0
        def rest_klines(self, symbol, **kwargs):
            self.calls += 1
            return []

    broker = EmptyBroker()
    store = CandleStore(path=str(tmp_path/"c.db"))
    try:
        result = rest_fetch_range_resumable(
            broker, store, SYM, NOW-1000*BASE_MS, NOW, pause_s=0, resume_existing=False)
        assert result["requests"] == broker.calls == 1
        assert result["fetched"] == 0
    finally:
        store.close()


def test_history_builder_repairs_long_rest_gap_and_reports_complete_history(tmp_path):
    store = CandleStore(path=str(tmp_path/"c.db"))
    try:
        source = {
            t: mk(t*1000)
            for t in range((NOW-2*24*60*BASE_MS)//1000, NOW//1000, 60)
        }
        gap_start = NOW - 100*BASE_MS
        gap_end = gap_start + 30*BASE_MS
        store.write_many(
            [c for t, c in source.items() if not gap_start <= t*1000 < gap_end],
            SYM, interval="1m", source="rest")
        broker = FakeBroker(source)

        result = build_history_from_bulk_then_rest(
            broker, store, SYM, days=2, now_ms=NOW, pause_s=0)

        assert result["history_ready"]
        assert result["history_candles"] == result["history_target_candles"] == 2*24*60
        assert result["missing_after"] == result["filled_after"] == 0
        assert result["gap_rest"] and result["gap_rest"][0]["fetched"] == 30
        assert len(store.fetch_range(SYM, gap_start, gap_end)) == 30
    finally:
        store.close()


def test_dedup_conflict_rest_wins(tmp_path):
    store = CandleStore(path=str(tmp_path/"c.db"))
    try:
        t = NOW - BASE_MS
        c_ws = mk(t, 100.0); c_ws.v = 1
        c_rest = mk(t, 200.0); c_rest.v = 9
        store.write_many([c_ws], SYM, source="ws")
        store.write_many([c_rest], SYM, source="rest")
        rows = store.fetch_range(SYM, t-BASE_MS, t+BASE_MS)
        assert len(rows) == 1
        assert rows[0].c == c_rest.c
        assert store.duplicates(SYM) == 0
        assert store.conflict_count(SYM) >= 1
    finally:
        store.close()


def test_gap_fill_small_and_block_large(tmp_path):
    store = CandleStore(path=str(tmp_path/"c.db"))
    try:
        # build base: 20 candles with a small gap of 3 minutes and a large gap of 12 minutes
        base = []
        for i in range(40, 0, -1):
            ts = NOW - i*BASE_MS
            # create gaps: missing 3 candles at -30..-28 and 12 candles at -20..-9
            if 28 <= i <= 30: continue  # small gap (3)
            if 9 <= i <= 20: continue   # large gap (12)
            base.append(mk(ts, 100+i))
        store.write_many(base, SYM, source="rest")
        start = NOW - 41*BASE_MS; end = NOW
        missing = store.missing_minutes(SYM, start, end)
        assert len(missing) == 16
        res = store.fill_small_gaps(SYM, start, end, max_fill=9)
        assert res["filled"] == 3
        # large gap remains
        missing2 = store.missing_minutes(SYM, start, end)
        assert len(missing2) == 13
        assert store.has_blocking_gaps(SYM, start, end)
        filled = store.filled_count(SYM, start, end)
        assert filled == 3
        # filled candles have is_filled flag
        rows = store.fetch_range(SYM, start, end)
        filled_rows = [r for r in rows if getattr(r, 'is_filled', False)]
        assert len(filled_rows) == 3
        assert all(r.v == 0.0 for r in filled_rows)
        assert all(r.o == r.h == r.l == r.c for r in filled_rows)
    finally:
        store.close()


def test_has_blocking_gaps_detects_live_missing_runs(tmp_path):
    store = CandleStore(path=str(tmp_path/"c.db"))
    try:
        start = NOW - 41*BASE_MS; end = NOW
        base = [mk(start + i*BASE_MS, 100+i) for i in range(41) if not (9 <= i <= 20)]  # 12 consecutive missing -> blocking
        store.write_many(base, SYM, source="rest")
        assert len(store.missing_minutes(SYM, start, end)) == 12
        assert store.has_blocking_gaps(SYM, start, end)
        # small gap (3 min) -> forward-fillable, not blocking
        rows_small = [mk(start + i*BASE_MS, 100+i) for i in range(41) if not (9 <= i <= 11)]  # 3 missing
        store.write_many(rows_small, SYM, source="rest")
        assert not store.has_blocking_gaps(SYM, start, end)
    finally:
        store.close()


def test_resampling_complete_buckets_only(tmp_path):
    store = CandleStore(path=str(tmp_path/"c.db"))
    try:
        start = NOW - 60*BASE_MS
        rows = [mk(start + i*BASE_MS, 100+i) for i in range(60) if i != 7]  # missing one 1m candle
        store.write_many(rows, SYM, source="rest")
        m5 = store.derive_tf(SYM, "5m", start, NOW)
        # bucket containing minute 7 should be missing (incomplete)
        bad_bucket = ((start + 7*BASE_MS)//(5*BASE_MS))*(5*BASE_MS)
        assert all(int(c.t)*1000 != bad_bucket for c in m5)
        # other complete buckets exist
        assert len(m5) >= 10
    finally:
        store.close()


def test_rest_replaces_filled_candle_and_derived_frame_excludes_fill(tmp_path):
    store = CandleStore(path=str(tmp_path/"c.db"))
    try:
        rows = [mk(i*BASE_MS) for i in range(5)]
        rows[2].is_filled = True
        store.write_many(rows, SYM, source="rest")
        assert store.has_open_time(SYM, 2*BASE_MS, include_filled=True)
        assert not store.has_open_time(SYM, 2*BASE_MS, include_filled=False)
        assert store.derive_tf(SYM, "5m", 0, 5*BASE_MS) == []

        store.write_many([mk(2*BASE_MS)], SYM, source="rest")
        store.flush()
        assert store.filled_count(SYM, 0, 5*BASE_MS) == 0
        assert len(store.derive_tf(SYM, "5m", 0, 5*BASE_MS)) == 1
    finally:
        store.close()


def test_live_rest_reconciliation_records_mismatch(tmp_path):
    # seed store with WS-like value, then sync_closed_1m should reconcile recent with REST
    src = { (NOW - i*BASE_MS)//1000: mk(NOW - i*BASE_MS, 100.0) for i in range(1, 400) }
    b = FakeBroker(src)
    store = CandleStore(path=str(tmp_path/"c.db"))
    try:
        book = CandleBook(store, SYM)
        # prefill with wrong value for last closed candle
        wrong = mk(NOW-BASE_MS, 999.0)
        store.write_many([wrong], SYM, source="ws")
        book.hydrate(end_ms=NOW)
        r = sync_closed_1m(b, store, book, SYM, now_ms=NOW)
        assert r["mismatches"] >= 1
        rows = store.fetch_range(SYM, NOW-2*BASE_MS, NOW)
        last = [c for c in rows if int(c.t)*1000 == NOW-BASE_MS][0]
        assert last.c == 100.05  # REST value
        assert store.conflict_count(SYM) >= 1
    finally:
        store.close()


def test_parse_bulk_csv():
    csv = b"open_time,open,high,low,close,volume,close_time,quote_volume,count,taker_buy_volume,taker_buy_quote_volume,ignore\n" \
          b"1717200000000,1,2,0.5,1.5,10,1717200059999,20,5,6,7,0\n"
    rows = _parse_binance_kline_csv(csv, SYM)
    assert len(rows) == 1
    assert rows[0].t == 1717200000
    assert rows[0].o == 1.0 and rows[0].v == 10.0


def test_rest_retries_timeout_then_succeeds(tmp_path, capsys):
    src = {(NOW - i * BASE_MS) // 1000: mk(NOW - i * BASE_MS, 100 + i * 0.01) for i in range(1, 1201)}

    class FlakyBroker(FakeBroker):
        def __init__(self, source):
            super().__init__(source)
            self.failures = 2

        def rest_klines(self, symbol, interval="1m", start=None, end=None, limit=1000):
            if self.failures:
                self.failures -= 1
                raise TimeoutError("read timed out")
            return super().rest_klines(symbol, interval=interval, start=start, end=end, limit=limit)

    store = CandleStore(path=str(tmp_path / "c.db"))
    try:
        b = FlakyBroker(src)
        from fta_data import log as dlog
        msgs=[]; old_sink=dlog._sink
        dlog.set_sink(lambda msg, level=None: msgs.append(str(msg)))
        try:
            r = rest_fetch_range_resumable(b, store, SYM, NOW - 1200 * BASE_MS, NOW, page=1000,
                                          pause_s=0, max_retries=4, max_concurrency=1)
        finally:
            dlog.set_sink(old_sink)
        assert r["fetched"] > 0 and b.failures == 0
        assert len(store.fetch_range(SYM, NOW - 1200 * BASE_MS, NOW)) > 0
        err = "\n".join(msgs)
        assert "retry" in err and "TimeoutError" in err       # retries are visible, not silent
    finally:
        store.close()


def test_rest_permanent_error_is_logged_and_raised(tmp_path, capsys):
    class BrokenBroker(FakeBroker):
        def rest_klines(self, *a, **k):
            raise ValueError("bad request")

    store = CandleStore(path=str(tmp_path / "c.db"))
    try:
        from fta_data import log as dlog
        msgs=[]; old_sink=dlog._sink
        dlog.set_sink(lambda msg, level=None: msgs.append(str(msg)))
        try:
            with pytest.raises(ValueError):
                rest_fetch_range_resumable(BrokenBroker({}), store, SYM, NOW - 10 * BASE_MS, NOW,
                                           pause_s=0, max_retries=2)
        finally:
            dlog.set_sink(old_sink)
        err = "\n".join(msgs)
        assert "failed permanently" in err and "bad request" in err
    finally:
        store.close()


def test_rest_pages_fetched_concurrently_are_written_in_order(tmp_path):
    src = {(NOW - i * BASE_MS) // 1000: mk(NOW - i * BASE_MS, 100.0) for i in range(1, 3501)}
    b = FakeBroker(src)
    store = CandleStore(path=str(tmp_path / "c.db"))
    try:
        r = rest_fetch_range_resumable(b, store, SYM, NOW - 3500 * BASE_MS, NOW, page=1000,
                                      pause_s=0, max_concurrency=3)
        rows = store.fetch_range(SYM, NOW - 3500 * BASE_MS, NOW)
        assert r["fetched"] == 3500 and len(rows) == 3500
        assert [c.t for c in rows] == sorted(c.t for c in rows)
        assert store.duplicates(SYM) == 0
    finally:
        store.close()
