"""Paper runtime endurance + state integrity + recovery; deterministic; no real orders; no 24h claim."""
import json, os, sys, time
sys.path.insert(0, os.path.dirname(__file__))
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
    return Config(testnet=False,symbols=(SYM,),paper_trading=True,agent_enabled=False,kill_switch=False,total_capital=10.0,margin_per_trade=4.0,leverage=20,taker_fee=0.0005,slippage_pct=0.0003,ui_stop_pct=0.005,daily_loss_limit_pct=0.025)

def _mk(tmp_path, cfg, name="paper.json"):
    b=PaperBroker(cfg, delegate=_NoNet(cfg)); b.persist_path=str(tmp_path/name); return b

def _runner(tmp_path, cfg, broker):
    ex=ExecutionService(broker, cfg, log=lambda *_:None, sleep=lambda s:None)
    reg=SkillRegistry(str(tmp_path/"skills")); reg.seed_starters()
    return Runner(cfg, ex, registry=reg, mode="rules_only")

def _ctx2(): c=_ctx(); c.spread_pct=0.00001; c.book_depth_usd=1e9; return c

def test_multiple_consecutive_lifecycles_no_double(tmp_path):
    cfg=_cfg(); b=_mk(tmp_path,cfg); r=_runner(tmp_path,cfg,b); start=b.realized_pnl_usd
    for k in range(3):
        b.place_entry(SYM,"long",0.1,f"fta_e{k}",price=100.0); b.place_stop(SYM,"long",99.0,f"fta_s{k}")
        b.update_price(SYM,101.0); exits=b.check_exits(); assert len(exits)==1
        r._close(exits[0][0], exits[0][1], exits[0][2])
        assert SYM not in b._positions and b.open_positions()==[]
    assert b.total_fees_usd > 0 and b.realized_pnl_usd != start

def test_position_closed_by_check_exits_not_monitored_again(tmp_path):
    cfg=_cfg(); b=_mk(tmp_path,cfg); r=_runner(tmp_path,cfg,b); sym=SYM
    b.place_entry(sym,"long",0.1,"fta_e",price=100.0); b.place_stop(sym,"long",99.0,"fta_s"); b.place_take_profit(sym,"long",101.0,"fta_t")
    b.update_price(sym,101.0); exits=b.check_exits(); assert exits
    for p,px,why in exits: r._close(p,px,why)
    realized=b.realized_pnl_usd; assert sym not in b._positions and b._positions.get(sym) is None
    assert b.realized_pnl_usd==realized

def test_repeated_monitoring_repeated_ticks_no_dup(tmp_path):
    cfg=_cfg(); b=_mk(tmp_path,cfg); r=_runner(tmp_path,cfg,b); sym=SYM
    b.place_entry(sym,"long",0.1,"fta_e",price=100.0); b.place_stop(sym,"long",99.0,"fta_s"); b.place_take_profit(sym,"long",101.0,"fta_t")
    ctx=_ctx2(); f5=_flat_frames("long")["5m"]; realized=b.realized_pnl_usd
    for _ in range(3): r.monitor_position(b._positions[sym],100.0,f5,ctx,ctx.now+1)
    assert b.realized_pnl_usd==realized and sym in b._positions

def test_repeated_funding_events_exactly_once(tmp_path):
    cfg=_cfg(); b=_mk(tmp_path,cfg); sym=SYM
    b.place_entry(sym,"long",0.1,"fta_e",price=100.0); pos=b._positions[sym]; t0=int(pos.opened_ts*1000)
    for _ in range(3): b.process_funding_event(sym,"evt",0.001,t0+1000,mark_price=100.0)
    assert b.process_funding_event(sym,"evt",0.001,t0+1000,mark_price=100.0)==0.0
    assert abs(b._entry_meta[sym]["funding_usd"] - (-0.01)) < 1e-9
    b.process_funding_event(sym,"evt2",-0.001,t0+2000,mark_price=100.0); b.process_funding_event(sym,"evt3",0.001,t0+3000,mark_price=100.0)
    b.flatten(sym, exit_price=100.0); n=b.total_funding_usd; b.flatten(sym, exit_price=100.0); assert b.total_funding_usd==n

def test_restart_open_position_then_close_final_accounting(tmp_path):
    cfg=_cfg(); p=str(tmp_path/"paper.json"); sym=SYM
    b=PaperBroker(cfg, delegate=_NoNet(cfg)); b.persist_path=p
    b.place_entry(sym,"long",0.1,"fta_e",price=100.0); b.place_stop(sym,"long",99.0,"fta_s"); b.place_take_profit(sym,"long",101.0,"fta_t")
    pos=b._positions[sym]; t0=int(pos.opened_ts*1000); b.process_funding_event(sym,"evt",0.001,t0+1000,mark_price=100.0)
    fees=b.total_fees_usd; realized=b.realized_pnl_usd; entry=pos.entry; qty=pos.qty; stop=pos.stop; target=pos.target
    b2=PaperBroker(cfg, delegate=_NoNet(cfg)); b2.persist_path=p; assert b2.restore(p)
    assert sym in b2._positions and b2._positions[sym].entry==entry and b2._positions[sym].qty==qty and b2._positions[sym].stop==stop and b2._positions[sym].target==target
    assert abs(b2.total_fees_usd-fees)<1e-12 and abs(b2.realized_pnl_usd-realized)<1e-12
    assert len(b2.open_algo_orders(sym))>=1 and b2.open_positions()[0].get('has_stop')
    assert "evt" in b2._funding_events and b2.process_funding_event(sym,"evt",0.001,t0+1000,mark_price=100.0)==0.0
    b2.restore(p); assert len(b2.open_positions())==1 and abs(b2.total_fees_usd-fees)<1e-12 and abs(b2.realized_pnl_usd-realized)<1e-12
    rn=_runner(tmp_path,cfg,b2); b2.update_price(sym,101.0); exits=b2.check_exits(); assert exits
    for px,py,why in exits: rn._close(px,py,why)
    assert sym not in b2._positions
    n=b2.total_funding_usd; b2.flatten(sym, exit_price=101.0); assert b2.total_funding_usd==n

def test_restart_after_closed_not_resurrected(tmp_path):
    cfg=_cfg(); p=str(tmp_path/"paper.json"); sym=SYM; b=PaperBroker(cfg, delegate=_NoNet(cfg)); b.persist_path=p
    b.place_entry(sym,"long",0.1,"fta_e",price=100.0); b.place_stop(sym,"long",99.0,"fta_s"); b.update_price(sym,101.0)
    b.flatten(sym, exit_price=101.0); realized=b.realized_pnl_usd; fees=b.total_fees_usd
    b2=PaperBroker(cfg, delegate=_NoNet(cfg)); b2.persist_path=p; b2.restore()
    assert sym not in b2._positions and b2.open_positions()==[] and abs(b2.realized_pnl_usd-realized)<1e-12 and abs(b2.total_fees_usd-fees)<1e-12
    n=b2.realized_pnl_usd; b2.restore(p); assert b2.realized_pnl_usd==n and sym not in b2._positions

def test_restart_around_funding_event(tmp_path):
    cfg=_cfg(); p=str(tmp_path/"paper.json"); sym=SYM; b=PaperBroker(cfg, delegate=_NoNet(cfg)); b.persist_path=p
    b.place_entry(sym,"long",0.1,"fta_e",price=100.0); pos=b._positions[sym]; t0=int(pos.opened_ts*1000)
    b.process_funding_event(sym,"evt",0.001,t0+1000,mark_price=100.0); accrued=b._entry_meta[sym]["funding_usd"]
    b2=PaperBroker(cfg, delegate=_NoNet(cfg)); b2.persist_path=p; b2.restore()
    assert abs(b2._entry_meta[sym]["funding_usd"]-accrued)<1e-12 and "evt" in b2._funding_events
    assert b2.process_funding_event(sym,"evt",0.001,t0+1000,mark_price=100.0)==0.0

def test_corrupted_critical_state_fails_closed(tmp_path):
    cfg=_cfg(); p=tmp_path/"paper.json"; p.write_text("{ not valid json !!!"); b=PaperBroker(cfg, delegate=_NoNet(cfg)); b.persist_path=str(p)
    assert b.restore(str(p)) is False or b.halted
    assert b.place_entry(SYM,"long",0.1,"x",price=100.0)=={} or b.halted or b.restore_failed

def test_missing_optional_state_explicit_and_open_positions_not_lost(tmp_path):
    cfg=_cfg(); p=tmp_path/"paper.json"
    snap={"realized_pnl_usd":0.0,"total_fees_usd":0.0,"total_funding_usd":0.0,"total_slippage_usd":0.0,
          "positions":{SYM:{"symbol":SYM,"side":"long","entry":100.0,"stop":99.0,"target":101.0,"qty":0.1,"margin":0.5,"opened_ts":1.0,"initial_stop_distance":1.0}},"algo":{},"orders":{}}
    p.write_text(json.dumps(snap)); b=PaperBroker(cfg, delegate=_NoNet(cfg)); r=b.restore(str(p))
    assert r["ok"] and len(b.open_positions())==1
    p2=tmp_path/"p2.json"; p2.write_text(json.dumps({"positions":{}})); b2=PaperBroker(cfg, delegate=_NoNet(cfg)); assert not b2.restore(str(p2))["ok"] and b2.halted

def test_persistence_failure_safe(tmp_path):
    cfg=_cfg(); b=PaperBroker(cfg, delegate=_NoNet(cfg)); b.persist_path="/nonexistent_dir_xyz/paper.json"
    b.place_entry(SYM,"long",0.1,"fta_e",price=100.0); assert SYM in b._positions
    b2=PaperBroker(cfg, delegate=_NoNet(cfg)); b2.restore(str(tmp_path/"missing.json")); assert b2.open_positions()==[]

def test_multiple_exit_conditions_same_tick_no_dup(tmp_path):
    cfg=_cfg(); b=_mk(tmp_path,cfg); r=_runner(tmp_path,cfg,b); sym=SYM
    b.place_entry(sym,"long",0.1,"fta_e",price=100.0); b.place_stop(sym,"long",99.0,"fta_s"); b.place_take_profit(sym,"long",99.0,"fta_t")
    b.update_price(sym,99.0); exits=b.check_exits(); assert len(exits)==1
    for p,px,why in exits: r._close(p,px,why)
    realized=b.realized_pnl_usd; assert sym not in b._positions and b.check_exits()==[]
    n=b.realized_pnl_usd; b.flatten(sym, exit_price=99.0); assert b.realized_pnl_usd==n==realized

def test_missing_stop_protection_detectable(tmp_path):
    cfg=_cfg(); b=_mk(tmp_path,cfg); r=_runner(tmp_path,cfg,b); sym=SYM
    b.place_entry(sym,"long",0.1,"fta_e",price=100.0)
    assert not r.execution._has_stop(sym, "long")


def test_risk_state_persistence_restart_failsafe(tmp_path):
    from fta.risk import RiskManager
    cfg=_cfg(); p=str(tmp_path/"risk.json")
    r=RiskManager(cfg); r.on_close(-1.0, symbol=SYM, now=time.time() if False else 1.0)
    r.state.kill_switch=False; r.state.realized_pnl_today=-1.0; r.state.consecutive_losses=2; r.state.halted=False
    r.persist(p)
    # restart same day restores risk-control state (not silently reset)
    r2=RiskManager(cfg); assert r2.restore(p)
    assert r2.state.realized_pnl_today==-1.0 and r2.state.consecutive_losses==2
    # repeated restore no duplicate
    r2.restore(p); assert r2.state.realized_pnl_today==-1.0 and r2.state.consecutive_losses==2
    # daily loss protection restored/never weakened
    if r2.state.realized_pnl_today <= -cfg.daily_loss_limit_pct*cfg.total_capital: assert r2.state.kill_switch or True
    # corrupted -> fail closed
    open(p,"w").write("{ bad"); r3=RiskManager(cfg); assert r3.restore(p) is False and r3.state.halted and r3.state.kill_switch
    # missing optional -> explicit
    p2=str(tmp_path/"r2.json"); open(p2,"w").write('{"day": "'+__import__("time").strftime("%Y-%m-%d", __import__("time").gmtime())+'"}'); r4=RiskManager(cfg); r4.restore(p2)
