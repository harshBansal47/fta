import json, os, time
from pathlib import Path
from fastapi.testclient import TestClient

from fta.config import Config
from fta.data import CandleStore
from fta.indicators import Candle
from fta.app import Application
from fta.execution import ExecutionService
from fta.gui import create_gui_app

SYM="BTCUSDT"

class B:
    def set_margin_mode_and_leverage(self, *a, **k): return True
    def set_position_mode_one_way(self): return True
    def open_positions(self): return []
    def open_orders(self): return []
    def open_algo_orders(self, symbol=None): return []
    def balances(self): return {"USDT": 1000.0}
    def reconciliation_snapshot(self, symbols=None):
        return {"positions": [], "open_orders": [], "open_algo_orders": []}

def _seed(store, end_ts, n=4000):
    rows = [Candle(t=end_ts-(n-1-i)*60, o=100,h=101,l=99,c=100,v=1) for i in range(n)]
    store.write_many(rows, SYM, "1m", source="rest"); store.flush()

def _status(tmp_path, last_ot_s, data_dir=None):
    data_dir = str(tmp_path) if data_dir is None else data_dir
    (tmp_path/"recorder.status.json").write_text(json.dumps({"pid":1,"started_at":time.time(),"data_dir":data_dir,
        "symbols":{SYM:{"last_closed_open_time":int(last_ot_s),"ws_state":"running","last_update_ts":time.time()}},
        "manifest_hash":"x","dataset_repaired":False,"banned_until":None,"budget_usage":{}}))

def _client(tmp_path, *, data_source="recorder", history_days=2):
    cfg = Config(symbols=(SYM,), testnet=True, data_source=data_source,
                 recorder_status_path=str(tmp_path/"recorder.status.json"),
                 data_dir=str(tmp_path), recorder_stale_s=120, recorder_wait_s=1)
    ex = ExecutionService(B(), cfg, log=lambda *_: None, sleep=lambda *_: None)
    app = Application(cfg, ex)
    captured={}
    import fta.gui_runner as gr, fta.gui as gui_mod
    orig=gui_mod.BackgroundRunner
    class C(gr.BackgroundRunner):
        def __init__(self,*a,**k): super().__init__(*a,**k); captured['r']=self
    gui_mod.BackgroundRunner=C
    try:
        c = TestClient(create_gui_app(app=app, skills_root="skills", memory_db=":memory:", config_path=str(tmp_path/"cfg.json")))
    finally:
        gui_mod.BackgroundRunner=orig
    runner=captured.get('r')
    if runner: runner.history_days = history_days
    return c, runner


def test_recorder_stopped_gives_recorder_down_no_entries(tmp_path):
    # no status file => recorder_down
    store = CandleStore(path=str(tmp_path/"candles.db"))
    now = int(time.time()); last = ((now//60)*60 - 120)
    _seed(store, last, n=4000); store.close()
    c, runner = _client(tmp_path)
    c.post('/api/runner/start')
    for _ in range(30):
        time.sleep(0.2)
        st=c.get('/api/runner/status').json()
        if (st.get('data_status',{}).get(SYM) or {}).get('reason') or st.get('last_reason'):
            break
    st=c.get('/api/runner/status').json(); c.post('/api/runner/stop')
    reason = (st.get('data_status',{}).get(SYM) or {}).get('reason') or st.get('last_reason')
    assert reason == 'recorder_down'


def test_data_dir_mismatch_blocked(tmp_path):
    store = CandleStore(path=str(tmp_path/"candles.db"))
    now = int(time.time()); last = ((now//60)*60 - 120)
    _seed(store, last, n=4000); store.close()
    _status(tmp_path, last, data_dir=str(tmp_path/'other'))  # mismatch
    c, runner = _client(tmp_path)
    c.post('/api/runner/start')
    for _ in range(30):
        time.sleep(0.2)
        st=c.get('/api/runner/status').json()
        if (st.get('data_status',{}).get(SYM) or {}).get('reason') or st.get('last_reason'):
            break
    st=c.get('/api/runner/status').json(); c.post('/api/runner/stop')
    reason = (st.get('data_status',{}).get(SYM) or {}).get('reason') or st.get('last_reason')
    assert reason == 'recorder_data_dir_mismatch'


def test_missing_store_gives_data_missing(tmp_path):
    # no candles.db created, but status exists
    now = int(time.time()); last = ((now//60)*60 - 120)
    _status(tmp_path, last)
    c, runner = _client(tmp_path)
    c.post('/api/runner/start')
    for _ in range(30):
        time.sleep(0.2)
        st=c.get('/api/runner/status').json()
        if (st.get('data_status',{}).get(SYM) or {}).get('reason') or st.get('last_reason'):
            break
    st=c.get('/api/runner/status').json(); c.post('/api/runner/stop')
    reason = (st.get('data_status',{}).get(SYM) or {}).get('reason') or st.get('last_reason')
    assert reason in ('data_missing','recorder_down','historical_data_incomplete')


def test_engine_never_takes_writer_lock_recorder_mode(tmp_path):
    # start engine in recorder mode (opens readonly store), then a writable store should open fine
    store = CandleStore(path=str(tmp_path/"candles.db"))
    now = int(time.time()); last = ((now//60)*60 - 120)
    _seed(store, last, n=4000); store.close()
    _status(tmp_path, last)
    c, runner = _client(tmp_path)
    c.post('/api/runner/start')
    time.sleep(0.8)
    # should be able to open writer store (engine must not hold exclusive lock)
    w = CandleStore(path=str(tmp_path/"candles.db"))
    w.write_many([Candle(t=last+60,o=1,h=2,l=0.5,c=1,v=1)], SYM, "1m", source="rest")
    w.flush(); w.close()
    c.post('/api/runner/stop')


def test_smoke_embedded_mode_starts(tmp_path):
    c, runner = _client(tmp_path, data_source="embedded")
    r=c.post('/api/runner/start'); assert r.json()['ok'] is True
    time.sleep(0.5)
    c.post('/api/runner/stop')


def test_smoke_recorder_mode_starts(tmp_path):
    store = CandleStore(path=str(tmp_path/"candles.db"))
    now = int(time.time()); last = ((now//60)*60 - 120)
    _seed(store, last, n=4000); store.close()
    _status(tmp_path, last)
    c, runner = _client(tmp_path, data_source="recorder")
    r=c.post('/api/runner/start'); assert r.json()['ok'] is True
    time.sleep(0.5)
    c.post('/api/runner/stop')

def test_read_cost_under_100ms_per_symbol_per_minute(tmp_path):
    # realistic: 365 days * 1440 rows (1m). Measure incremental per-minute cost.
    store = CandleStore(path=str(tmp_path/"candles.db"))
    now = int(time.time()); last = ((now//60)*60 - 120)
    n = 365 * 1440
    chunk = 1440*10
    start = last - (n-1)*60
    for off in range(0, n, chunk):
        m = min(chunk, n-off)
        rows = [Candle(t=start+(off+i)*60, o=100,h=101,l=99,c=100,v=1) for i in range(m)]
        store.write_many(rows, SYM, "1m", source="rest")
        store.flush()
    store.close()
    ro = CandleStore(path=str(tmp_path/"candles.db"), readonly=True)
    from fta.features import CandleBook
    book = CandleBook(ro, SYM, warmup=100)
    book.hydrate(end_ms=((last-60)//60)*60*1000)
    # incremental per-minute: tail read + merge (data cost)
    t0 = time.perf_counter()
    rows = ro.read_table(SYM, "1m", start_ms=(last-60)*1000, end_ms=last*1000)
    if rows:
        book.merge_closed(rows, replace=False)
    dt = (time.perf_counter() - t0) * 1000.0
    ro.close()
    assert dt < 100, f"data cost {dt:.1f}ms >= 100ms"
