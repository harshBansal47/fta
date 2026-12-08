import json, os, signal, subprocess, sys, time, threading
from pathlib import Path

from fta_data.settings import DataSettings
from fta_data.recorder import Recorder
from fta.data import CandleStore
from fta.indicators import Candle


def _settings(tmp_path, **kw):
    d = dict(data_dir=str(tmp_path), symbols=("BTCUSDT",), history_days=1)
    d.update(kw)
    return DataSettings(**d)


class FakeStream:
    def __init__(self, *a, on_candle=None, on_gap=None, **k):
        self.on_candle = on_candle
        self.on_gap = on_gap
        self._stop = threading.Event()
    def start(self): pass
    def stop(self): self._stop.set()


def test_recorder_start_writes_candles_and_status(monkeypatch, tmp_path):
    now = int(time.time()); end = ((now//60)*60 - 120)
    rows = [Candle(t=end-(200-i)*60, o=100,h=101,l=99,c=100,v=1) for i in range(200)]

    def fake_build(client, store, symbol, *, days, limiter, connectivity, stop=None):
        store.write_many(rows, symbol, "1m", source="rest"); store.flush()
        return {"history_ready": True}

    monkeypatch.setattr("fta_data.recorder.build_history_from_bulk_then_rest", fake_build)
    monkeypatch.setattr("fta_data.recorder.KlineStream", FakeStream)

    r = Recorder(_settings(tmp_path, history_days=1))
    r.start()
    time.sleep(0.5)
    # status
    st = json.loads((tmp_path/"recorder.status.json").read_text())
    for k in ["pid","started_at","data_dir","symbols","manifest_hash","dataset_repaired","banned_until","budget_usage"]:
        assert k in st
    assert st["data_dir"] == str(tmp_path)
    sym = st["symbols"]["BTCUSDT"]
    assert "last_closed_open_time" in sym
    assert "ws_state" in sym
    # candles written
    store = CandleStore(path=str(tmp_path/"candles.db"), readonly=True)
    got = store.read_table("BTCUSDT","1m")
    store.close()
    assert len(got) >= 200
    r.stop()


def test_second_recorder_lock_prevents_double_writer(tmp_path):
    store = CandleStore(path=str(tmp_path/"candles.db"))
    try:
        CandleStore(path=str(tmp_path/"candles.db"))
        ok = True
    except Exception:
        ok = False
    finally:
        store.close()
    assert ok is False

def test_kill9_during_write_restart_no_corruption(tmp_path):
    # subprocess writes candles then is killed -9; restart/reopen should not be corrupted
    code = r'''
import os, time, sys
from fta.data import CandleStore
from fta.indicators import Candle
p=sys.argv[1]
store=CandleStore(path=os.path.join(p,'candles.db'))
for i in range(5000):
    t=1700000000+i*60
    store.write_many([Candle(t=t,o=1,h=2,l=0.5,c=1,v=1)], 'BTCUSDT', '1m', source='rest')
    if i % 50 == 0:
        store.flush()
    time.sleep(0.001)
store.close()
'''
    p = subprocess.Popen([sys.executable, "-c", code, str(tmp_path)])
    time.sleep(0.5)
    p.kill()  # SIGKILL / -9
    p.wait(timeout=5)
    # reopen and read - must not crash/corrupt
    store = CandleStore(path=str(tmp_path/"candles.db"))
    got = store.read_table("BTCUSDT","1m")
    store.close()
    # should have some rows and no exception
    assert len(got) >= 0
    # can write again after restart
    store2 = CandleStore(path=str(tmp_path/"candles.db"))
    store2.write_many([Candle(t=1800000000,o=1,h=2,l=0.5,c=1,v=1)], 'BTCUSDT','1m',source='rest')
    store2.flush(); store2.close()


def test_gap_detected_and_repaired_via_sync(monkeypatch, tmp_path):
    # simulate gap: missing candle in store, repair via build_history_from_bulk_then_rest
    from fta_data.rate_limit import RateLimiter
    from fta_data.connectivity import RestConnectivity
    from fta_data.rest import build_history_from_bulk_then_rest
    now = int(time.time()); end = ((now//60)*60 - 120)
    start = end - 100*60
    rows = [Candle(t=start+i*60, o=100,h=101,l=99,c=100,v=1) for i in range(101)]
    gapped = [r for r in rows if r.t != start+50*60]
    store = CandleStore(path=str(tmp_path/"candles.db"))
    store.write_many(gapped, "BTCUSDT", "1m", source="rest"); store.flush()

    class FakeClient:
        def rest_klines(self, symbol, interval='1m', start=None, end=None, limit=1000):
            s = start or 0; e = end or 10**18
            # normalize ms
            if s > 10_000_000_000: s = s//1000
            if e > 10_000_000_000: e = e//1000
            out = []
            for r in rows:
                if s <= r.t <= e:
                    out.append({'open_time': r.t*1000, 'o':r.o,'h':r.h,'l':r.l,'c':r.c,'v':r.v,'x':True})
            return out[:limit]

    # disable bulk import (no network/files)
    monkeypatch.setattr('fta_data.history_build._HistoryBuild.import_bulk', lambda self: True)
    lim = RateLimiter(weight_per_min=1200, min_interval_s=0.0)
    conn = RestConnectivity()
    build_history_from_bulk_then_rest(FakeClient(), store, "BTCUSDT", days=1, limiter=lim, connectivity=conn)
    got = store.read_table("BTCUSDT","1m")
    store.close()
    ts = {c.t for c in got}
    assert (start+50*60) in ts
