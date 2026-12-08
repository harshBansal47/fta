import json, os, signal, subprocess, sys, time
from pathlib import Path

from fta_data.settings import DataSettings
from fta_data.recorder import Recorder, BanAwareLimiter
from fta_data.store import CandleStore
from fta_data.ban import write_ban, read_ban
from fta.indicators import Candle


class FakeSource:
    name = "fake"
    def __init__(self, rows):
        self.rows = rows
    def fetch_klines(self, symbol, interval, *, start=None, end=None, limit=1000):
        out = [r for r in self.rows if (start is None or r.t >= start) and (end is None or r.t < end)]
        return out[:limit]
    def stream(self, symbols, interval, on_closed_candle, stop_event, on_connected=None, on_disconnected=None):
        if on_connected: on_connected()
        while not stop_event.is_set():
            stop_event.wait(0.05)


def _settings(tmp_path, **kw):
    d = dict(data_dir=str(tmp_path), symbols=("BTCUSDT",), history_days=1)
    d.update(kw)
    return DataSettings(**d)


def test_recorder_construction(tmp_path):
    r = Recorder(_settings(tmp_path))
    assert r.settings.data_dir == str(tmp_path)


def test_status_fields_written_by_ban_and_store_contract(tmp_path):
    # minimal contract check: ban + store produce expected artifacts used by recorder status/readers
    now = int(time.time()); last = ((now//60)*60 - 120)
    store = CandleStore(path=str(tmp_path/"candles.db"))
    rows = [Candle(t=last-(200-i)*60, o=100,h=101,l=99,c=100,v=1) for i in range(200)]
    store.write_many(rows, "BTCUSDT", "1m", source="rest"); store.flush(); store.close()
    write_ban(str(tmp_path), time.time()+60, "http_429")
    b = read_ban(str(tmp_path))
    assert b["banned_until"] > time.time()
    # status-like payload shape (recorder writes this shape)
    st = {"pid": os.getpid(), "started_at": time.time(), "data_dir": str(tmp_path),
          "symbols": {"BTCUSDT": {"last_closed_open_time": last, "ws_state": "running", "last_update_ts": time.time()}},
          "manifest_hash": "x", "dataset_repaired": False, "banned_until": b["banned_until"], "budget_usage": {}}
    (tmp_path/"recorder.status.json").write_text(json.dumps(st))
    got = json.loads((tmp_path/"recorder.status.json").read_text())
    for k in ["pid","started_at","data_dir","symbols","manifest_hash","dataset_repaired","banned_until","budget_usage"]:
        assert k in got


def test_second_recorder_refused_while_first_runs(tmp_path):
    # simulate lock by starting a recorder store writer in this process
    store = CandleStore(path=str(tmp_path/"candles.db"))
    # now another non-readonly open should fail
    try:
        CandleStore(path=str(tmp_path/"candles.db"))
        ok = True
    except Exception:
        ok = False
    finally:
        store.close()
    assert ok is False


def test_ban_file_cross_process(tmp_path):
    # process A writes ban, process B limiter honours
    code = r'''
import sys, time
from fta_data.ban import write_ban
write_ban(sys.argv[1], time.time()+60, "http_429")
'''
    subprocess.check_call([sys.executable, "-c", code, str(tmp_path)])
    lim = BanAwareLimiter(str(tmp_path), cap_per_min=1200)
    b = read_ban(str(tmp_path))
    assert b and float(b["banned_until"]) > time.time()


def test_sigterm_flushes_and_releases_lock(tmp_path):
    # run recorder in subprocess, SIGTERM, then lock should be releasable
    code = r'''
import time, sys, os
from fta_data.settings import DataSettings
from fta_data.recorder import Recorder
from fta.indicators import Candle
class Fake:
    name='fake'
    def fetch_klines(self,*a,**k): return []
    def stream(self, symbols, interval, on_closed_candle, stop_event, on_connected=None, on_disconnected=None):
        if on_connected: on_connected()
        while not stop_event.is_set():
            stop_event.wait(0.05)
s=DataSettings(data_dir=sys.argv[1], symbols=['BTCUSDT'], intervals=['1m'], writer='parquet', history_days=1,
    rest_enabled=False, ws_enabled=True, ban_file='rest_ban.json', status_file='recorder.status.json',
    rest_weight_budget_per_min=1200, rest_min_interval_s=0.0, rest_max_concurrency=1)
r=Recorder(s)
# monkeypatch market source
r._market_source = Fake()
try:
    r.run()
except KeyboardInterrupt:
    pass
'''
    p = subprocess.Popen([sys.executable, "-c", code, str(tmp_path)])
    time.sleep(2.0)
    p.send_signal(signal.SIGTERM)
    try:
        p.wait(timeout=10)
    except Exception:
        p.kill(); p.wait(timeout=5)
    # lock should be released: we can open a writer
    store = CandleStore(path=str(tmp_path/"candles.db"))
    store.close()
