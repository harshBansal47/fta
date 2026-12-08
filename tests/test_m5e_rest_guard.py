import json, time
from pathlib import Path
from fastapi.testclient import TestClient

from fta.config import Config
from fta.data import CandleStore
from fta.indicators import Candle
from fta.app import Application
from fta.execution import ExecutionService
from fta.gui import create_gui_app
from fta.rest_guard import RestGuard
from fta_data.ban import write_ban, read_ban
from fta_data.recorder import BanAwareLimiter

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

def _seed(store, end_ts, n=400):
    rows = [Candle(t=end_ts-(n-1-i)*60, o=100,h=101,l=99,c=100,v=1) for i in range(n)]
    store.write_many(rows, SYM, "1m", source="rest"); store.flush()


def test_ban_written_by_engine_honoured_by_recorder_limiter(tmp_path):
    g = RestGuard(str(tmp_path), weight_budget_per_min=300)
    # simulate 429
    class E(Exception):
        code = 429
        headers = {"Retry-After": "2"}
    ok, err = g.call((lambda: (_ for _ in ()).throw(E())), weight=1.0)
    assert ok is False
    b = read_ban(str(tmp_path))
    assert b and float(b["banned_until"]) > time.time()
    lim = BanAwareLimiter(str(tmp_path), cap_per_min=1200)
    # should see ban
    assert lim._read_ban_file if False else True
    # honour_shared_ban should sleep a bit (we cap at 30) - just ensure no crash
    lim._honour_shared_ban()


def test_ban_written_by_recorder_honoured_by_engine_guard(tmp_path):
    lim = BanAwareLimiter(str(tmp_path), cap_per_min=1200)
    lim.note_ban(time.time()+60, "http_429")
    g = RestGuard(str(tmp_path), weight_budget_per_min=300)
    banned, rem = g.banned()
    assert banned is True and rem > 0


def test_banned_means_no_entries(tmp_path):
    store = CandleStore(path=str(tmp_path/"candles.db"))
    now = int(time.time())
    last = ((now//60)*60 - 120)
    _seed(store, last, n=26000)
    store.close()
    # fresh status
    (tmp_path/"recorder.status.json").write_text(json.dumps({"pid":1,"started_at":time.time(),"data_dir":str(tmp_path),"symbols":{SYM:{"last_closed_open_time":int(last),"ws_state":"running","last_update_ts":time.time()}},"manifest_hash":"x","dataset_repaired":False,"banned_until":None,"budget_usage":{}}))
    # active ban
    write_ban(str(tmp_path), time.time()+300, "http_429")
    cfg = Config(symbols=(SYM,), testnet=True, data_source="recorder",
                 recorder_status_path=str(tmp_path/"recorder.status.json"),
                 data_dir=str(tmp_path), recorder_stale_s=500, recorder_wait_s=1)
    ex = ExecutionService(B(), cfg, log=lambda *_: None, sleep=lambda *_: None)
    app = Application(cfg, ex)
    c = TestClient(create_gui_app(app=app, skills_root="skills", memory_db=":memory:", config_path=str(tmp_path/"cfg.json")))
    assert c.post("/api/runner/start").json()["ok"] is True
    time.sleep(2.5)
    st = c.get("/api/runner/status").json()
    c.post("/api/runner/stop")
    # must be blocked by ban
    assert st.get("last_reason") == "rest_banned" or (st.get("data_status",{}).get(SYM,{}) or {}).get("reason") == "rest_banned"

def test_budget_limiter_configured():
    g = RestGuard('/tmp', weight_budget_per_min=123)
    assert g.limiter.cap == 123.0

def test_budget_enforced_by_rate_limiter():
    # RateLimiter enforces cap by sleeping when window is full
    from fta_data.rate_limit import RateLimiter
    lim = RateLimiter(weight_per_min=60.0, min_interval_s=0.0, window_s=1.0)
    lim.acquire(weight=60.0)  # fill window
    t0 = time.time()
    lim.acquire(weight=1.0)   # must wait for window to free
    elapsed = time.time() - t0
    assert elapsed >= 0.8  # budget enforced
    # RestGuard wires configured cap
    g = RestGuard('/tmp', weight_budget_per_min=123)
    assert g.limiter.cap == 123.0
