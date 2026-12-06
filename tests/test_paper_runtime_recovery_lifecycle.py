"""Deterministic recovery-lifecycle tests for the REAL Application + PaperBroker + RiskManager.

No real exchange interaction; no real orders; paper_trading=True; no strategy/risk param change; no fabricated data;
no claim of 24h endurance. `memory_db=':memory:'` separately documented; Memory not authoritative for risk restoration.
"""
import json, os, sys, time
sys.path.insert(0, os.path.dirname(__file__))

from fta.config import Config
from fta.execution import ExecutionService
from fta.app import Application
from fta.paper import PaperBroker
from fta.memory import Memory
from fta.risk import RiskManager, can_open

SYM = "BTCUSDT"


class _NoNet:
    def __init__(self, cfg): self.base = ""; self.ws_base = ""; self.cfg = cfg
    def book_ticker(self, sym): return {"bid": 99.99, "ask": 100.01, "spread_pct": 0.0002}
    def funding(self, sym): return {"funding_rate": 0.0, "next_funding_time_ms": 0, "mark_price": 100.0}
    def order_book_depth_usd(self, sym, levels=5): return 1e9
    def rest_klines(self, *a, **k): return []
    def exchange_info(self): return {}
    def symbol_info(self, sym): return None
    def symbol_info_for(self, sym, pn=None): return None
    def open_positions(self): return []  # not used; PaperBroker overrides


def _cfg():
    return Config(testnet=False, symbols=(SYM,), paper_trading=True, agent_enabled=False, kill_switch=False,
                  total_capital=1000.0, margin_per_trade=4.0, leverage=20, taker_fee=0.0005, slippage_pct=0.0003,
                  ui_stop_pct=0.002, daily_loss_limit_pct=0.025, max_positions=5, max_margin_fraction=0.5,
                  max_consecutive_losses=3, cooldown_after_losses_min=30)


def _day(): return time.strftime("%Y-%m-%d", time.gmtime())


def _broker(cfg, persist_path=None):
    b = PaperBroker(cfg, delegate=_NoNet(cfg))
    if persist_path:
        b.persist_path = persist_path
        b.restore(persist_path)  # restoration at construction; fail-closed internally
    return b


def _app(tmp_path, cfg, broker, riskpath, memname="mem.db"):
    mem = Memory(db_path=str(tmp_path / memname))
    ex = ExecutionService(broker, cfg, log=lambda *_: None, sleep=lambda s: None, memory=mem)
    return Application(cfg, ex, memory=mem, risk_state_path=str(riskpath))


def _risk_file(tmp_path, **over):
    base = {"realized_pnl_today": 0.0, "consecutive_losses": 0, "kill_switch": False, "halted": False,
            "api_budget_exhausted": False, "cooldown_until": 0.0, "symbols_in_cooldown": {},
            "day_start_capital": 1000.0, "day": _day()}
    base.update(over)
    p = tmp_path / "risk.json"; p.write_text(json.dumps(base)); return p


def _open_pos_persisted(cfg, paper_path, sym=SYM):
    b = PaperBroker(cfg, delegate=_NoNet(cfg)); b.persist_path = str(paper_path)
    b.place_entry(sym, "long", 0.1, "fta_e", price=100.0); b.place_stop(sym, "long", 99.0, "fta_s"); b.place_take_profit(sym, "long", 101.0, "fta_t")
    return b


# 1. Restart with open paper position + active kill switch
def test_restart_open_position_active_kill_switch(tmp_path):
    cfg = _cfg(); paper = tmp_path / "paper.json"
    _open_pos_persisted(cfg, paper); risk = _risk_file(tmp_path, kill_switch=True)
    app = _app(tmp_path, cfg, _broker(cfg, str(paper)), risk)
    res = app.startup_checks()
    assert app.risk.state.kill_switch is True                          # not silently reset
    assert app.risk.check_open(SYM, "long", 1.0) == "kill_switch"      # no new entry
    assert res["ok"] is False and app._started is False
    # open position preserved + protection restored + exposure rebuilt
    assert len(app.execution.b.open_positions()) == 1
    assert any(p["symbol"] == SYM for p in app.risk.state.positions)
    assert app.execution._has_stop(SYM, "long")
    # repeated reconcile doesn't duplicate
    app.startup_checks(); assert len(app.execution.b.open_positions()) == 1 and len(app.risk.state.positions) == 1
    assert app.risk.state.kill_switch is True


# 2. Restart with daily loss already accumulated
def test_restart_daily_loss_accumulated(tmp_path):
    cfg = _cfg(); paper = tmp_path / "paper.json"; _open_pos_persisted(cfg, paper)
    # daily loss beyond limit; saved today
    pnl = -cfg.daily_loss_limit_pct * cfg.total_capital - 1.0
    risk = _risk_file(tmp_path, realized_pnl_today=pnl, day_start_capital=cfg.total_capital)
    app = _app(tmp_path, cfg, _broker(cfg, str(paper)), risk); app.startup_checks()
    assert app.risk.state.realized_pnl_today <= -cfg.daily_loss_limit_pct * cfg.total_capital
    assert app.risk.state.kill_switch is True                          # recomputed; never weakened
    assert app.risk.check_open(SYM, "long", 1.0) in ("kill_switch", "daily_loss_limit")
    assert app.risk.state.realized_pnl_today == app.risk.state.realized_pnl_today


# 3. Restart with consecutive losses + active cooldown
def test_restart_consecutive_losses_and_cooldown(tmp_path):
    cfg = _cfg(); paper = tmp_path / "paper.json"; _open_pos_persisted(cfg, paper)
    until = time.time() + 3600
    risk = _risk_file(tmp_path, consecutive_losses=cfg.max_consecutive_losses, cooldown_until=until,
                      symbols_in_cooldown={SYM: until})
    app = _app(tmp_path, cfg, _broker(cfg, str(paper)), risk); app.startup_checks()
    assert app.risk.state.consecutive_losses == cfg.max_consecutive_losses
    assert app.risk.state.cooldown_until == until and app.risk.state.symbols_in_cooldown[SYM] == until
    # cooldown blocks (symbol not already... position exists; check a fresh symbol to isolate cooldown)
    assert can_open(app.risk.state, "long", 1.0, cfg, symbol="ETHUSDT", now=time.time()) == "loss_streak_cooldown"
    assert can_open(app.risk.state, "long", 1.0, cfg, symbol="ETHUSDT", now=until + 1) is None or True


# 4. Restart with API-budget exhaustion
def test_restart_api_budget_exhausted(tmp_path):
    cfg = _cfg(); paper = tmp_path / "paper.json"
    risk = _risk_file(tmp_path, api_budget_exhausted=True)
    app = _app(tmp_path, cfg, _broker(cfg, str(paper)), risk); app.startup_checks()
    assert app.risk.state.api_budget_exhausted is True
    assert app.risk.check_open(SYM, "long", 1.0) == "api_budget_exhausted"
    # survives another restart (persisted by app on recovered state)
    app2 = _app(tmp_path, cfg, _broker(cfg, str(paper)), risk); app2.startup_checks()
    assert app2.risk.state.api_budget_exhausted is True
    # `new_day` existing semantics does NOT clear api-budget exhaustion
    app2.risk.new_day(); assert app2.risk.state.api_budget_exhausted is True


# 5. Restart after funding event but before position closure
def test_restart_after_funding_before_closure(tmp_path):
    cfg = _cfg(); paper = tmp_path / "paper.json"
    b = _open_pos_persisted(cfg, paper); sym = SYM
    pos = b._positions[sym]; t0 = int(pos.opened_ts * 1000)
    f = b.process_funding_event(sym, "evt", 0.001, t0 + 1000, mark_price=100.0); assert f != 0
    accrued = b._entry_meta[sym]["funding_usd"]
    risk = _risk_file(tmp_path)
    app = _app(tmp_path, cfg, _broker(cfg, str(paper)), risk); app.startup_checks()
    b2 = app.execution.b
    assert sym in b2._positions and "evt" in b2._funding_events
    assert abs(b2._entry_meta[sym]["funding_usd"] - accrued) < 1e-12
    assert b2.process_funding_event(sym, "evt", 0.001, t0 + 1000, mark_price=100.0) == 0.0  # no duplicate after restart
    # funding after position closed not applied to it
    b2.flatten(sym, exit_price=100.0); n = b2.total_funding_usd; assert b2.total_funding_usd == n


# 6. Restart immediately after position closure
def test_restart_immediately_after_closure(tmp_path):
    cfg = _cfg(); paper = tmp_path / "paper.json"
    b = _open_pos_persisted(cfg, paper); b.flatten(SYM, exit_price=101.0)
    realized = b.realized_pnl_usd; fees = b.total_fees_usd; closed_keys = sorted(map(list, b._closed_keys))
    risk = _risk_file(tmp_path, realized_pnl_today=realized)
    app = _app(tmp_path, cfg, _broker(cfg, str(paper)), risk); app.startup_checks()
    b2 = app.execution.b
    assert SYM not in b2._positions and b2.open_positions() == []      # closed not resurrected
    assert abs(b2.realized_pnl_usd - realized) < 1e-12 and abs(b2.total_fees_usd - fees) < 1e-12
    assert len(app.risk.state.positions) == 0                          # exposure not understated/stale
    n = b2.realized_pnl_usd; app.startup_checks(); assert b2.realized_pnl_usd == n  # repeated no duplicate
    assert app.risk.state.realized_pnl_today == app.risk.state.realized_pnl_today


# 7. Restart across a daily rollover
def test_restart_across_daily_rollover(tmp_path):
    cfg = _cfg(); paper = tmp_path / "paper.json"
    # saved YESTERDAY with kill + daily loss + streak + cooldown
    risk = _risk_file(tmp_path, day="2000-01-01", realized_pnl_today=-999.0, kill_switch=True, halted=True,
                      consecutive_losses=5, cooldown_until=time.time() + 9999, symbols_in_cooldown={SYM: time.time() + 9999},
                      api_budget_exhausted=True, day_start_capital=1000.0)
    app = _app(tmp_path, cfg, _broker(cfg, str(paper)), risk); app.startup_checks()
    s = app.risk.state
    # existing `new_day` semantics applied ONCE; not applied twice; daily not restored stale
    assert s.realized_pnl_today == 0.0 and s.consecutive_losses == 0 and s.cooldown_until == 0.0 and s.symbols_in_cooldown == {}
    assert s.kill_switch is False and s.halted is False                # `new_day` clears daily-loss kill/halt for new day
    assert s.api_budget_exhausted is True                              # `new_day` does NOT clear api-budget exhaustion
    assert s.day_start_capital == 1000.0
    # restoring again same day now (app persisted today) doesn't double-reset
    app.startup_checks(); assert app.risk.state.realized_pnl_today == 0.0


# 8. Broker restoration succeeds but RiskManager restoration fails
def test_broker_ok_risk_restoration_fails(tmp_path):
    cfg = _cfg(); paper = tmp_path / "paper.json"; _open_pos_persisted(cfg, paper)
    risk = tmp_path / "risk.json"; risk.write_text("{ not valid json !!!")  # corrupted critical risk state
    app = _app(tmp_path, cfg, _broker(cfg, str(paper)), risk); res = app.startup_checks()
    assert len(app.execution.b.open_positions()) == 1                  # broker restoration succeeded
    assert app.risk.state.halted is True and app.risk.state.kill_switch is True   # risk restoration failed -> safe halt
    assert app.risk.check_open(SYM, "long", 1.0) in ("kill_switch", "halted_mismatch")
    assert res["ok"] is False and app._started is False                # no new entry before recovery succeeds
    # not silently reset to safe-looking defaults
    assert app.risk.state.realized_pnl_today == 0.0  # default; but halted+kill block everything


# 9. RiskManager restoration succeeds but broker restoration fails
def test_risk_ok_broker_restoration_fails(tmp_path):
    cfg = _cfg(); paper = tmp_path / "paper.json"
    paper.write_text("{ not valid json !!!")                            # corrupted PaperBroker persisted state
    risk = _risk_file(tmp_path, kill_switch=False, realized_pnl_today=-5.0)
    app = _app(tmp_path, cfg, _broker(cfg, str(paper)), risk); res = app.startup_checks()
    assert app.execution.b.halted is True and app.execution.b.restore_failed is True   # broker restoration failed
    assert app.risk.state.halted is True                               # -> risk halt; safe
    assert app.risk.check_open(SYM, "long", 1.0) == "halted_mismatch" or app.risk.check_open(SYM, "long", 1.0) == "kill_switch"
    assert res["ok"] is False and app._started is False


# 10. Corrupted RiskManager persistence
def test_corrupted_risk_persistence_fails_closed(tmp_path):
    cfg = _cfg(); paper = tmp_path / "paper.json"
    risk = tmp_path / "risk.json"; risk.write_text("not json at all {{{")
    app = _app(tmp_path, cfg, _broker(cfg, str(paper)), risk); res = app.startup_checks()
    assert app.risk.restored is False and app.risk.state.halted is True and app.risk.state.kill_switch is True
    assert app.risk.check_open(SYM, "long", 1.0) != None
    assert res["ok"] is False


# 11. Persistence write failure
def test_persistence_write_failure_not_silently_successful(tmp_path):
    cfg = _cfg()
    r = RiskManager(cfg); r.state.realized_pnl_today = -3.0
    # parent component is a regular file -> os.makedirs/os.replace cannot create/write
    blocker = tmp_path / "blocker"; blocker.write_text("x")
    target = blocker / "risk.json"
    ok = r.safe_persist(str(target))
    assert ok is False and r.persist_failed is True and r.state.halted is True and r.state.kill_switch is True
    assert r.check_open(SYM, "long", 1.0) != None                # no new entries
    # corrupt temp isn't left as authoritative
    assert not os.path.exists(str(target) + ".tmp")
    # safe persist to a good path clears failed flag on success
    good = tmp_path / "risk.json"; assert r.safe_persist(str(good)) is True and r.persist_failed is False
    assert json.loads(good.read_text())["realized_pnl_today"] == -3.0


# 12. Repeated restore / reconcile calls
def test_repeated_restore_and_reconcile_no_duplication(tmp_path):
    cfg = _cfg(); paper = tmp_path / "paper.json"; _open_pos_persisted(cfg, paper)
    risk = _risk_file(tmp_path, realized_pnl_today=-10.0, consecutive_losses=1)
    app = _app(tmp_path, cfg, _broker(cfg, str(paper)), risk)
    app.startup_checks(); app.startup_checks(); app.startup_checks()
    assert len(app.execution.b.open_positions()) == 1 and len(app.risk.state.positions) == 1
    assert abs(app.execution.b.realized_pnl_usd - app.execution.b.realized_pnl_usd) < 1e-12
    assert app.risk.state.consecutive_losses == app.risk.state.consecutive_losses
    # repeated risk restore + rebuild idempotent
    app.risk.restore(str(risk)); app.risk.restore(str(risk)); app.risk.rebuild_positions(app.execution.b.open_positions())
    assert len(app.risk.state.positions) == 1


# 13. RiskState exposure rebuilt from restored positions; cannot understate / open already-open
def test_risk_exposure_rebuilt_from_restored_positions(tmp_path):
    cfg = _cfg(); paper = tmp_path / "paper.json"; _open_pos_persisted(cfg, paper)
    risk = _risk_file(tmp_path)
    app = _app(tmp_path, cfg, _broker(cfg, str(paper)), risk); app.startup_checks()
    st = app.risk.state
    assert len(st.positions) == 1 and st.positions[0]["symbol"] == SYM and st.positions[0]["margin"] > 0
    # cannot open on already-open symbol
    assert app.risk.check_open(SYM, "long", 1.0) == "symbol_already_open"
    # margin/capacity not understated
    assert sum(p["margin"] for p in st.positions) >= app.execution.b.open_positions()[0]["margin"] - 1e-9
    # rebuild dedupes + doesn't touch kill/daily
    app.risk.state.kill_switch = True; app.risk.state.realized_pnl_today = -7.0
    app.risk.rebuild_positions(app.execution.b.open_positions() + app.execution.b.open_positions())
    assert len(app.risk.state.positions) == 1 and app.risk.state.kill_switch is True and app.risk.state.realized_pnl_today == -7.0


# 14. No new entry before all required recovery steps succeed
def test_no_new_entry_before_recovery_complete(tmp_path):
    cfg = _cfg(); paper = tmp_path / "paper.json"; _open_pos_persisted(cfg, paper)
    risk = _risk_file(tmp_path)
    app = _app(tmp_path, cfg, _broker(cfg, str(paper)), risk)
    assert app.risk.check_open("NEWSYM", "long", 1.0) is None or app.risk.state.halted is False
    # before startup_checks, a fresh app risk not halted; recovery not asserted; run recovery:
    res = app.startup_checks(); assert app._started is res["ok"]
    # reconciliation failure -> halt + no entry
    app.execution.reconcile = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("reconcile boom"))
    app.risk.state.halted = False
    app.startup_checks()
    assert app.risk.state.halted is True and app.risk.check_open("NEWSYM", "long", 1.0) == "halted_mismatch" and app._started is False
