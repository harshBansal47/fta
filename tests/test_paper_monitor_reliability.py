"""monitor_position in paper loop + no-dup + protection; funding/accounting no-double."""
import os, sys
sys.path.insert(0, os.path.dirname(__file__))
from dataclasses import replace
from fta.config import Config
from fta.execution import ExecutionService
from fta.runner import Runner
from fta.paper import PaperBroker
from fta.skills.registry import SkillRegistry
from test_safety_core import _flat_frames, _ctx

SYM = "BTCUSDT"

class _NoNet:
    def __init__(s, cfg): s.base=""; s.ws_base=""; s.cfg=cfg
    def book_ticker(s, sym): return {"bid":99.99,"ask":100.01,"spread_pct":0.0002}
    def funding(s, sym): return {"funding_rate":0.0,"next_funding_time_ms":0,"mark_price":100.0}
    def order_book_depth_usd(s, sym, levels=5): return 1e9
    def rest_klines(s,*a,**k): return []
    def exchange_info(s): return {}
    def symbol_info(s,sym): return None
    def symbol_info_for(s,sym,pn=None): return None

def _cfg():
    return Config(testnet=False,symbols=(SYM,),paper_trading=True,agent_enabled=False,kill_switch=False,total_capital=10.0,margin_per_trade=4.0,leverage=20,taker_fee=0.0005,slippage_pct=0.0003,ui_stop_pct=0.005)

def _runner(tmp_path, cfg):
    b = PaperBroker(cfg, delegate=_NoNet(cfg)); mem = None
    ex = ExecutionService(b, cfg, log=lambda *_: None, sleep=lambda s: None)
    reg = SkillRegistry(str(tmp_path/"skills")); reg.seed_starters()
    return Runner(cfg, ex, registry=reg, mode="rules_only"), b

def test_monitor_position_safe_no_dup_protection(tmp_path):
    cfg=_cfg(); r,b=_runner(tmp_path,cfg); sym=SYM
    b.place_entry(sym,"long",0.1,"fta_e",price=100.0); b.place_stop(sym,"long",99.0,"fta_s"); b.place_take_profit(sym,"long",101.0,"fta_t")
    pos=b._positions[sym]; ctx=_ctx(); f5=_flat_frames("long")["5m"]
    before=b.realized_pnl_usd; n=len(b.open_positions())
    # normal monitoring returns without error; no forced close
    res=r.monitor_position(pos, 100.0, f5, ctx, ctx.now+1)
    assert res["action"] in ("hold","tighten_stop","exit")
    assert b.realized_pnl_usd==before
    # monitoring exception handling at the paper-loop level is defensive (no silent unprotected); _has_stop reflects protection
    assert r.execution._has_stop(sym, "long")
    # repeated ticks don't double count
    if pos in b.open_positions() or sym in b._positions:
        r.monitor_position(b._positions[sym], 100.0, f5, ctx, ctx.now+2)
    assert b.realized_pnl_usd==before

def test_funding_and_close_no_double(tmp_path):
    cfg=_cfg(); r,b=_runner(tmp_path,cfg); sym=SYM
    b.place_entry(sym,"long",0.1,"fta_e",price=100.0); b.place_stop(sym,"long",99.0,"fta_s")
    pos=b._positions[sym]; t0=int(pos.opened_ts*1000)
    f=b.process_funding_event(sym,"evt",0.001,t0+1000,mark_price=100.0)
    assert f!=0 and b.process_funding_event(sym,"evt",0.001,t0+1000,mark_price=100.0)==0.0   # duplicate funding event no-op
    accrued=f                                                                  # accrued once (meta); no duplicate event
    b.flatten(sym, exit_price=101.0); tr=b.last_trade_result
    assert abs(tr.funding_usd - accrued) < 1e-9                                # funding applied once to close
    total_funding_after_close=b.total_funding_usd
    n=b.total_funding_usd; b.flatten(sym, exit_price=101.0); assert b.total_funding_usd==n==total_funding_after_close  # no double on repeated close
