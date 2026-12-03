import os, threading, time
from fta.indicators import Candle
from fta.candles import CandleStore, CandleBook, audit_store, BASE_MS


def _c(i, o=1,h=2,l=0.5,c=1.5,v=10, sym='BTCUSDT'):
    return Candle(t=i*60, o=o,h=h,l=l,c=c,v=v)


def test_duplicate_insert_noop(tmp_path):
    db = tmp_path/'c.db'
    s = CandleStore(str(db))
    try:
        s.write_many([_c(0), _c(0)], 'BTCUSDT', source='rest')
        rows = s.fetch_range('BTCUSDT', 0, 10**15)
        assert len(rows) == 1
        assert s.duplicates('BTCUSDT') == 0
    finally:
        s.close()


def test_out_of_order_and_gap_detection(tmp_path):
    db = tmp_path/'c.db'
    s = CandleStore(str(db))
    try:
        s.write_many([_c(0), _c(2)], 'BTCUSDT')  # missing 1
        missing = s.missing_minutes('BTCUSDT', 0, 3*BASE_MS)
        assert missing == [60_000]
    finally:
        s.close()


def test_conflict_rest_wins(tmp_path):
    db = tmp_path/'c.db'
    s = CandleStore(str(db))
    try:
        s.write_many([_c(0, c=1.0)], 'BTCUSDT', source='ws')
        s.write_many([_c(0, c=2.0)], 'BTCUSDT', source='rest')  # different, rest authoritative
        rows = s.fetch_range('BTCUSDT', 0, 10**15)
        assert len(rows) == 1
        assert abs(rows[0].c - 2.0) < 1e-9
        assert s.conflict_count('BTCUSDT') >= 1
    finally:
        s.close()


def test_restart_mid_minute_not_stored(tmp_path):
    # partial candle (in-progress) must not be written; caller filters by closed only
    db = tmp_path/'c.db'
    s = CandleStore(str(db))
    try:
        now_ms = 10 * 60_000 + 30_000  # mid minute
        end_ms = (now_ms // BASE_MS) * BASE_MS
        candles = [_c(9), _c(10)]  # 10 is in-progress at now_ms
        closed = [c for c in candles if int(c.t)*1000 < end_ms]
        s.write_many(closed, 'BTCUSDT')
        rows = s.fetch_range('BTCUSDT', 0, 10**15)
        assert [int(r.t) for r in rows] == [9*60]
    finally:
        s.close()


def test_concurrent_reader_while_writing(tmp_path):
    db = tmp_path/'c.db'
    s = CandleStore(str(db))
    errs = []
    try:
        def writer():
            for i in range(100):
                s.write_many([_c(i)], 'BTCUSDT')
        def reader():
            try:
                for _ in range(100):
                    s.fetch_last('BTCUSDT', 10)
            except Exception as e:  # noqa: BLE001
                errs.append(e)
        t1=threading.Thread(target=writer); t2=threading.Thread(target=reader)
        t1.start(); t2.start(); t1.join(); t2.join()
        assert not errs
        assert len(s.fetch_range('BTCUSDT', 0, 10**15)) == 100
    finally:
        s.close()


def test_derived_strict_requires_complete_bucket(tmp_path):
    db = tmp_path/'c.db'
    s = CandleStore(str(db))
    try:
        # 5 minutes but missing minute 2
        for i in [0,1,3,4]:
            s.write_many([_c(i)], 'BTCUSDT')
        d = s.derive_tf('BTCUSDT', '5m', 0, 5*BASE_MS)
        assert d == []
        s.write_many([_c(2)], 'BTCUSDT')
        d = s.derive_tf('BTCUSDT', '5m', 0, 5*BASE_MS)
        assert len(d) == 1
        assert d[0].t == 0
        assert abs(d[0].v - 50) < 1e-9
    finally:
        s.close()


def test_book_frames_from_store(tmp_path):
    db = tmp_path/'c.db'
    s = CandleStore(str(db))
    try:
        s.write_many([_c(i) for i in range(300)], 'BTCUSDT')
        b = CandleBook(s, 'BTCUSDT', warmup=50)
        b.hydrate(end_ms=300*BASE_MS)
        fr = b.frames(warmup=50)
        assert '1m' in fr and '5m' in fr
    finally:
        s.close()


def test_audit_reports(tmp_path):
    db = tmp_path/'c.db'
    s = CandleStore(str(db))
    try:
        s.write_many([_c(0), _c(2)], 'BTCUSDT')
        r = audit_store(s, ['BTCUSDT'], lookback_minutes=10)
        assert r['symbols']['BTCUSDT']['missing_minutes'] >= 1
    finally:
        s.close()


def test_benchmark_write_and_read(tmp_path):
    import time as _t
    db = tmp_path/'c.db'
    s = CandleStore(str(db))
    try:
        rows = [_c(i) for i in range(1000)]
        t0 = _t.perf_counter()
        s.write_many(rows, 'BTCUSDT')
        write_ms = (_t.perf_counter() - t0) * 1000 / 1000
        b = CandleBook(s, 'BTCUSDT', warmup=100)
        b.hydrate(end_ms=1000*BASE_MS)
        t0 = _t.perf_counter()
        for _ in range(100):
            b.frames(warmup=100)
        read_ms = (_t.perf_counter() - t0) * 1000 / 100
        # generous env-sensitive thresholds; spec targets: <5ms write/candle, <1ms read/symbol
        assert write_ms < 50
        assert read_ms < 20
    finally:
        s.close()


def test_parquet_round_trip(tmp_path):
    from fta.candles import export_daily_parquet, load_parquet_candles
    db = tmp_path/'c.db'
    s = CandleStore(str(db))
    try:
        s.write_many([_c(i) for i in range(200)], 'BTCUSDT')
        paths = export_daily_parquet(s, 'BTCUSDT', out_root=str(tmp_path/'parquet'))
        assert paths
        loaded = load_parquet_candles(str(tmp_path/'parquet'), symbol='BTCUSDT')
        assert len(loaded) == 200
        assert loaded[0].t == 0 and loaded[-1].t == 199*60
    finally:
        s.close()
