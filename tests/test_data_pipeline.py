import os, time
from fta.indicators import Candle
from fta.data import CandleStore, CandleBook
from fta.data.store import sync_closed_1m
from fta.data.rest import rest_fetch_range_resumable, _parse_binance_kline_csv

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
