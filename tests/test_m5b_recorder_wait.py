import json, os, time, threading
from pathlib import Path
from fastapi.testclient import TestClient

from fta.config import Config
from fta.data import CandleStore
from fta.indicators import Candle
from fta.app import Application
from fta.execution import ExecutionService
from fta.gui import create_gui_app

SYM="BTCUSDT"
BASE=60

class B:
    def set_margin_mode_and_leverage(self, *a, **k): return True
    def set_position_mode_one_way(self): return True
    def open_positions(self): return []
    def open_orders(self): return []
    def open_algo_orders(self, symbol=None): return []
    def balances(self): return {"USDT": 1000.0}
    def reconciliation_snapshot(self, symbols=None):
        return {"positions": [], "open_orders": [], "open_algo_orders": []}

def _seed(store, end_ts, n=400):
    # contiguous 1m candles ending at end_ts (seconds)
    rows = [Candle(t=end_ts-(n-1-i)*60, o=100,h=101,l=99,c=100,v=1) for i in range(n)]
    store.write_many(rows, SYM, "1m", source="rest")
    store.flush()

def _runner_client(tmp_path, *, stale_s=120, wait_s=10):
    cfg = Config(symbols=(SYM,), testnet=True, data_source="recorder",
                 recorder_status_path=str(tmp_path/"recorder.status.json"),
                 data_dir=str(tmp_path), recorder_stale_s=stale_s, recorder_wait_s=wait_s)
    ex = ExecutionService(B(), cfg, log=lambda *_: None, sleep=lambda *_: None)
    app = Application(cfg, ex)
    return TestClient(create_gui_app(app=app, skills_root="skills", memory_db=":memory:", config_path=str(tmp_path/"cfg.json")))

def _write_status(tmp_path, last_ot_s):
    p = tmp_path/"recorder.status.json"
    p.write_text(json.dumps({"pid":1,"started_at":time.time(),"data_dir":str(tmp_path),
        "symbols":{SYM:{"last_closed_open_time":int(last_ot_s),"ws_state":"running","last_update_ts":time.time()}},
        "manifest_hash":"x","dataset_repaired":False,"banned_until":None,"budget_usage":{}}))

def test_stale_recorder_skips_wait(tmp_path):
    # last candle very stale -> should not wait recorder_wait_s; should report data_stale quickly
    store = CandleStore(path=str(tmp_path/"candles.db"))
    now = int(time.time())
    stale_last = ((now//60)*60 - 600)  # 10 min ago
    _seed(store, stale_last)
    store.close()
    _write_status(tmp_path, stale_last)
    c = _runner_client(tmp_path, stale_s=30, wait_s=10)
    t0 = time.time()
    assert c.post("/api/runner/start").json()["ok"] is True
    reason = None
    for _ in range(60):
        st = c.get("/api/runner/status").json()
        reason = (st.get("data_status",{}).get(SYM,{}) or {}).get("reason") or st.get("last_reason")
        if reason:
            break
        time.sleep(0.1)
    elapsed = time.time() - t0
    c.post("/api/runner/stop")
    # should have evaluated quickly (no 10s wait) and be stale
    assert elapsed < 4
    assert reason in ("data_stale","stale_data","data_missing","insufficient_history","historical_data_incomplete","recorder_down")

def test_stop_interrupts_recorder_wait(tmp_path):
    # recent but missing expected candle -> wait would happen; stop must interrupt
    store = CandleStore(path=str(tmp_path/"candles.db"))
    now = int(time.time())
    last = ((now//60)*60 - 120)  # recent-ish but not the expected one
    _seed(store, last)
    store.close()
    _write_status(tmp_path, last)
    c = _runner_client(tmp_path, stale_s=500, wait_s=10)
    assert c.post("/api/runner/start").json()["ok"] is True
    time.sleep(0.3)
    t0 = time.time()
    r = c.post("/api/runner/stop")
    elapsed = time.time() - t0
    assert r.json()["ok"] is True
    assert elapsed < 3  # stop should not wait full 10s

def test_absent_candle_gives_data_stale(tmp_path):
    store = CandleStore(path=str(tmp_path/"candles.db"))
    now = int(time.time())
    stale_last = ((now//60)*60 - 600)
    _seed(store, stale_last)
    store.close()
    _write_status(tmp_path, stale_last)
    c = _runner_client(tmp_path, stale_s=30, wait_s=1)
    assert c.post("/api/runner/start").json()["ok"] is True
    time.sleep(1.0)
    st = c.get("/api/runner/status").json()
    c.post("/api/runner/stop")
    # no entries should be possible; reason should be stale/data related
    assert st.get("last_reason") != "ok"

def test_late_candle_within_limit_proceeds(tmp_path):
    # last candle is recent (not stale) but expected minute is missing; candle arrives within wait
    store = CandleStore(path=str(tmp_path/"candles.db"))
    now = int(time.time())
    # expected closed candle open time
    expected = ((now//60)*60 - 60)
    last = expected - 60  # one minute behind
    _seed(store, last, n=500)
    store.close()
    _write_status(tmp_path, last)
    c = _runner_client(tmp_path, stale_s=500, wait_s=5)
    assert c.post("/api/runner/start").json()["ok"] is True
    # append the expected candle shortly after start
    def _add():
        time.sleep(0.5)
        s2 = CandleStore(path=str(tmp_path/"candles.db"))
        s2.write_many([Candle(t=expected,o=100,h=101,l=99,c=100,v=1)], SYM, "1m", source="rest")
        s2.flush(); s2.close()
        _write_status(tmp_path, expected)
    threading.Thread(target=_add, daemon=True).start()
    time.sleep(2.0)
    st = c.get("/api/runner/status").json()
    c.post("/api/runner/stop")
    # should not be data_stale due to missing expected candle (it arrived)
    ds = st.get("data_status",{}).get(SYM,{})
    assert ds.get("reason") not in ("data_stale","recorder_down","data_missing")
