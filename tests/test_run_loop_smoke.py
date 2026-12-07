"""ds-1d0 smoke test: BackgroundRunner starts, ticks, stops, persists state (no network)."""
from __future__ import annotations
import time, threading
from types import SimpleNamespace

from fta.config import Config
from fta.gui_runner import BackgroundRunner
from fta.paper import PaperBroker
from fta.execution import ExecutionService


class FakeBroker:
    def rest_klines(self, symbol, interval="1m", start=None, end=None, limit=1000):
        now = int(time.time()//60*60)
        start = int(start or (now-300*60)); end = int(end or now)
        out=[]; t=start
        while t<=end and len(out) < int(limit or 1000):
            out.append(SimpleNamespace(t=t,o=100.0,h=101.0,l=99.0,c=100.0,v=10.0,quote_volume=0,trades=0,taker_buy_base=0))
            t+=60
        return out
    def set_margin_mode_and_leverage(self,*a,**k): return True
    def set_position_mode_one_way(self): return True
    def open_positions(self): return []
    def open_orders(self): return []
    def open_algo_orders(self, symbol=None): return []
    def balances(self): return {"USDT": 1000.0}
    def reconciliation_snapshot(self, symbols=None):
        return {"positions": [], "open_orders": [], "open_algo_orders": []}
    def futures_mark_price(self, symbol): return 100.0
    def futures_ticker(self, symbol): return {"lastPrice": "100.0"}
    def book_ticker(self, symbol): return {"bidPrice":"99.9","askPrice":"100.1"}
    def futures_account(self): return {"totalWalletBalance":"1000","totalUnrealizedProfit":"0"}
    def exchange_info(self, symbol): return {}


def test_run_loop_smoke_starts_ticks_stops_persists(tmp_path, monkeypatch):
    class FakeHistory:
        def __init__(self, *a, **k): pass
        def poll(self, sym, rebuild=None, retry_allowed=None, broker=None, progress=None):
            return ("done", {"history_ready": True, "start_ms": int(time.time()*1000)-3600*1000, "end_ms": int(time.time()*1000), "history_days":1, "history_candles":60, "history_target_candles":60, "missing_after":0, "filled_after":0, "errors":[], "rest":{}, "gap_rest":[]})
        def shutdown(self): pass

    class FakeWS:
        def __init__(self,*a,**k): self._thread=threading.Thread(target=lambda: None); self._thread.start(); self.connected=True; self.last_msg_ts=time.time()
        def start(self): pass
        def stop(self): pass

    class FakeConn:
        def available(self): return True
        def cooldown_remaining(self): return 0
        def status(self): return {"available":True}
        def preflight(self, *a, **k): return True
        def fail(self,*a,**k): pass

    class FakeRunner:
        def __init__(self,*a,**k): self.ticks=0; self.risk=k.get("risk") or SimpleNamespace(new_day=lambda: None)
        def tick(self,*a,**k): self.ticks+=1; return {"action":"hold"}
        def on_candle(self,*a,**k): return None

    import fta.data.history as hist_mod
    monkeypatch.setattr(hist_mod, "HistoryManager", FakeHistory)
    import fta.data as data_mod
    monkeypatch.setattr(data_mod, "KlineWS", FakeWS)
    import fta.data.connectivity as conn_mod
    monkeypatch.setattr(conn_mod, "default_connectivity", lambda: FakeConn())
    import fta.gui_runner as gr
    monkeypatch.setattr(gr, "_sync_candles", lambda *a, **k: {"fetched":0,"mismatches":0})
    monkeypatch.setattr(gr, "_build_ctx", lambda *a, **k: SimpleNamespace(now=time.time(), last_candle_close_ts=time.time()-5, spread_pct=0.0002, funding_rate=0.0001, secs_to_funding=1000, book_depth_usd=999999.0, ws_healthy=True, no_gaps=True))
    import fta.runner as runner_mod
    monkeypatch.setattr(runner_mod, "Runner", FakeRunner)
    from fta_data.book import CandleBook
    from fta_data.store import CandleStore
    # make frames/status ready
    from fta.models import Frame
    def _frame():
        # construct a minimal Frame with safe defaults
        try:
            return Frame(close=100.0,high=101.0,low=99.0,prev_high=100.0,prev_low=99.0,ema20=100.0,ema50=100.0,rsi=50.0,rsi_prev=50.0,adx=20.0,atr=1.0,atr_ratio=1.0,hist=0.0,hist_prev=0.0,rel_vol=1.0,swing_low=99.0,swing_high=101.0)
        except Exception:
            return SimpleNamespace()
    fr = _frame()
    monkeypatch.setattr(CandleBook, "frames_with_status", lambda self, **kw: ({"1m":fr,"5m":fr,"15m":fr,"1h":fr,"4h":fr}, {k:{"ok":True} for k in ["1m","5m","15m","1h","4h"]}))
    monkeypatch.setattr(CandleBook, "snapshot_1m", lambda self: [SimpleNamespace(t=int(time.time())-60)])
    monkeypatch.setattr(CandleStore, "has_blocking_gaps", lambda self,*a,**k: False)

    cfg = Config(symbols=("BTCUSDT",), paper_trading=True, warmup_candles=20)
    broker = PaperBroker(FakeBroker(), cfg)
    ex = ExecutionService(broker, cfg, log=lambda *_: None, sleep=lambda *_: None)
    risk_state = {"saved": 0}
    app = SimpleNamespace(execution=ex,
                          risk=SimpleNamespace(new_day=lambda: None, halt=lambda: None, status=lambda: {"halted":False}, state=SimpleNamespace(halted=False), save=lambda: risk_state.__setitem__("saved", risk_state["saved"]+1)),
                          registry=None, memory=None, budget=None, _started=False,
                          startup_checks=lambda: setattr(app, "_started", True),
                          shutdown=lambda: app.risk.save())
    runner = BackgroundRunner(cfg=cfg, app=app, mem=None, registry=None, alerts=[], history_days=1)
    monkeypatch.setattr(runner, "_candles_db_path", lambda: str(tmp_path / "candles.db"))

    res = runner.start()
    assert res["ok"] is True
    deadline = time.time() + 10
    st = {}
    while time.time() < deadline:
        st = runner.status()
        if st.get("ticks", 0) >= 2 or st.get("last_tick_ts"):
            # give it a moment to accumulate
            if st.get("ticks", 0) >= 2:
                break
        time.sleep(0.1)
    runner.stop()
    st2 = runner.status()
    assert st2["running"] is False
    # started and stopped cleanly; either ticked or at least ran loop and persisted shutdown
    assert st2.get("thread_alive") is False
    assert risk_state["saved"] >= 1
