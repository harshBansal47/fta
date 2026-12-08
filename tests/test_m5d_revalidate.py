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


def _client(tmp_path, *, reval_min=0.0001):
    cfg = Config(symbols=(SYM,), testnet=True, data_source="recorder",
                 recorder_status_path=str(tmp_path/"recorder.status.json"),
                 data_dir=str(tmp_path), recorder_stale_s=500, recorder_wait_s=1,
                 recorder_revalidate_min=reval_min)
    ex = ExecutionService(B(), cfg, log=lambda *_: None, sleep=lambda *_: None)
    app = Application(cfg, ex)
    captured = {}
    import fta.gui_runner as gr, fta.gui as gui_mod
    real = gr.BackgroundRunner
    class Capturing(real):
        def __init__(self, *a, **k):
            super().__init__(*a, **k)
            captured["runner"] = self
    orig = gui_mod.BackgroundRunner
    gui_mod.BackgroundRunner = Capturing
    try:
        c = TestClient(create_gui_app(app=app, skills_root="skills", memory_db=":memory:", config_path=str(tmp_path/"cfg.json")))
    finally:
        gui_mod.BackgroundRunner = orig
    runner = captured["runner"]
    runner.history_days = 2
    return c, app, runner


def _status(tmp_path, last_ot_s):
    (tmp_path/"recorder.status.json").write_text(json.dumps({"pid":1,"started_at":time.time(),"data_dir":str(tmp_path),
        "symbols":{SYM:{"last_closed_open_time":int(last_ot_s),"ws_state":"running","last_update_ts":time.time()}},
        "manifest_hash":"x","dataset_repaired":False,"banned_until":None,"budget_usage":{}}))


def test_corrected_old_candle_triggers_rehydrate(tmp_path):
    store = CandleStore(path=str(tmp_path/"candles.db"))
    now = int(time.time()); last = ((now//60)*60 - 120)
    _seed(store, last, n=4000)
    store.close()
    _status(tmp_path, last)
    c, app, runner = _client(tmp_path, reval_min=0.0001)
    assert c.post('/api/runner/start').json()['ok'] is True
    for _ in range(60):
        time.sleep(0.2)
        if SYM in runner.books:
            break
    assert SYM in runner.books
    book1 = runner.books[SYM]
    # build baseline hashes
    ro = CandleStore(path=str(tmp_path/"candles.db"), readonly=True)
    runner._maybe_revalidate_recent(SYM, ro, book1, _recorder_mode=True)
    assert (runner._last_partition_hashes or {}).get(SYM)
    # corrupt a candle on disk (corrected old candle) -> hash changes
    ro.close()
    s2 = CandleStore(path=str(tmp_path/"candles.db"))
    fix_ts = last - 60*60
    s2.write_many([Candle(t=fix_ts, o=100,h=101,l=99,c=111.0,v=9)], SYM, "1m", source="rest")
    s2.flush(); s2.close()
    ro2 = CandleStore(path=str(tmp_path/"candles.db"), readonly=True)
    runner._last_revalidate_ts = {}  # force check
    changed = runner._maybe_revalidate_recent(SYM, ro2, runner.books[SYM], _recorder_mode=True)
    ro2.close()
    c.post('/api/runner/stop')
    assert changed is True
    assert runner.books.get(SYM) is not book1


def test_backfilled_gap_triggers_rehydrate(tmp_path):
    store = CandleStore(path=str(tmp_path/"candles.db"))
    now = int(time.time()); last = ((now//60)*60 - 120)
    rows = [Candle(t=last-(4000-1-i)*60, o=100,h=101,l=99,c=100,v=1) for i in range(4000)]
    gap_ts = last - 30*60
    rows = [r for r in rows if not (gap_ts <= r.t < gap_ts + 5*60)]
    store.write_many(rows, SYM, "1m", source="rest"); store.flush(); store.close()
    _status(tmp_path, last)
    c, app, runner = _client(tmp_path, reval_min=0.0001)
    assert c.post('/api/runner/start').json()['ok'] is True
    for _ in range(60):
        time.sleep(0.2)
        if SYM in runner.books:
            break
    assert SYM in runner.books
    book1 = runner.books[SYM]
    ro = CandleStore(path=str(tmp_path/"candles.db"), readonly=True)
    runner._maybe_revalidate_recent(SYM, ro, book1, _recorder_mode=True)
    ro.close()
    # backfill gap
    s2 = CandleStore(path=str(tmp_path/"candles.db"))
    fill = [Candle(t=gap_ts + i*60, o=100,h=101,l=99,c=100,v=1) for i in range(5)]
    s2.write_many(fill, SYM, "1m", source="rest"); s2.flush(); s2.close()
    ro2 = CandleStore(path=str(tmp_path/"candles.db"), readonly=True)
    runner._last_revalidate_ts = {}
    changed = runner._maybe_revalidate_recent(SYM, ro2, runner.books[SYM], _recorder_mode=True)
    ro2.close()
    c.post('/api/runner/stop')
    assert changed is True
    assert runner.books.get(SYM) is not book1
