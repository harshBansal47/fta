import json, time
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

def _status(tmp_path, last_ot_s):
    (tmp_path/"recorder.status.json").write_text(json.dumps({"pid":1,"started_at":time.time(),"data_dir":str(tmp_path),
        "symbols":{SYM:{"last_closed_open_time":int(last_ot_s),"ws_state":"running","last_update_ts":time.time()}},
        "manifest_hash":"x","dataset_repaired":False,"banned_until":None,"budget_usage":{}}))

def _client(tmp_path):
    cfg = Config(symbols=(SYM,), testnet=True, data_source="recorder",
                 recorder_status_path=str(tmp_path/"recorder.status.json"),
                 data_dir=str(tmp_path), recorder_stale_s=500, recorder_wait_s=1)
    ex = ExecutionService(B(), cfg, log=lambda *_: None, sleep=lambda *_: None)
    app = Application(cfg, ex)
    return TestClient(create_gui_app(app=app, skills_root="skills", memory_db=":memory:", config_path=str(tmp_path/"cfg.json")))


def test_ready_when_history_covered(tmp_path):
    store = CandleStore(path=str(tmp_path/"candles.db"))
    now = int(time.time()); last = ((now//60)*60 - 120)
    _seed(store, last, n=4000)  # covers >2 days; we'll use history_days=2 via runner
    store.close()
    _status(tmp_path, last)
    # use small history_days by capturing runner
    cfg = Config(symbols=(SYM,), testnet=True, data_source="recorder",
                 recorder_status_path=str(tmp_path/"recorder.status.json"),
                 data_dir=str(tmp_path), recorder_stale_s=500, recorder_wait_s=1)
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
    runner=captured['r']; runner.history_days=2
    c.post('/api/runner/start')
    for _ in range(30):
        time.sleep(0.2)
        st=c.get('/api/runner/status').json()
        if (st.get('data_status',{}).get(SYM) or {}).get('reason') is not None or st.get('last_reason') is not None:
            break
    st=c.get('/api/runner/status').json()
    c.post('/api/runner/stop')
    reason = (st.get('data_status',{}).get(SYM) or {}).get('reason')
    assert reason != 'historical_data_incomplete', reason


def test_not_ready_when_history_missing(tmp_path):
    store = CandleStore(path=str(tmp_path/"candles.db"))
    now = int(time.time()); last = ((now//60)*60 - 120)
    _seed(store, last, n=500)  # not enough for 2 days
    store.close()
    _status(tmp_path, last)
    cfg = Config(symbols=(SYM,), testnet=True, data_source="recorder",
                 recorder_status_path=str(tmp_path/"recorder.status.json"),
                 data_dir=str(tmp_path), recorder_stale_s=500, recorder_wait_s=1)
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
    runner=captured['r']; runner.history_days=2
    c.post('/api/runner/start')
    for _ in range(30):
        time.sleep(0.2)
        st=c.get('/api/runner/status').json()
        if (st.get('data_status',{}).get(SYM) or {}).get('reason') or st.get('last_reason'):
            break
    st=c.get('/api/runner/status').json()
    c.post('/api/runner/stop')
    reason = (st.get('data_status',{}).get(SYM) or {}).get('reason') or st.get('last_reason')
    assert reason == 'historical_data_incomplete'
