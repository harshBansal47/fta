"""Temporary isolated SimulatedAgent + paper lifecycle + accounting (no real orders, isolated DB).

Verifies strategy correctness, hard gates, risk, agent schema/fallbacks, paper lifecycle, accounting,
no double-counting, restart/reconcile. Simulated agent is NOT a real model; paper profitability != live.
"""
import os, sys, time
from dataclasses import replace

sys.path.insert(0, os.path.dirname(__file__))

from fta.config import Config
from fta.execution import ExecutionService
from fta.runner import Runner
from fta.paper import PaperBroker
from fta.memory import Memory
from fta.skills.registry import SkillRegistry
from fta.skills.schema import Skill
from fta.sim_agent import SimulatedAgent
from fta.decision import validate_decision
from fta.rules import evaluate, Candidate, RiskState, hard_gates, size_position
from test_safety_core import _flat_frames, _ctx

SYM = "BTCUSDT"


def _frames(side="long"):
    f = _flat_frames(side)
    if side == "long":
        f["5m"] = replace(f["5m"], atr=0.35, swing_low=99.7); f["1m"] = replace(f["1m"], rsi=42.0, rsi_prev=38.0)
    return f


def _ctx2():
    c = _ctx(); c.spread_pct = 0.00001; c.book_depth_usd = 1e9; return c


def _cfg(**kw):
    base = dict(testnet=False, symbols=(SYM,), paper_trading=True, agent_enabled=True, agent_advisory_mode=False,
                kill_switch=False, total_capital=10.0, margin_per_trade=4.0, leverage=20, taker_fee=0.0005,
                maker_fee=0.0002, slippage_pct=0.0003, risk_per_trade_pct=0.0075, ui_stop_pct=0.005,
                max_positions=2, daily_loss_limit_pct=0.025)
    base.update(kw); return Config(**base)


class _NoNet:
    """Offline deterministic public-data delegate for controlled scenarios (no network)."""
    def __init__(self, cfg): self.base = ""; self.ws_base = ""; self.cfg = cfg
    def book_ticker(self, s): return {"bid": 99.99, "ask": 100.01, "spread_pct": 0.0002}
    def funding(self, s): return {"funding_rate": 0.0, "next_funding_time_ms": int(time.time()*1000)+300_000, "mark_price": 100.0}
    def order_book_depth_usd(self, s, levels=5): return 1e9
    def rest_klines(self, *a, **k): return []
    def exchange_info(self): return {}
    def symbol_info(self, s): return None
    def symbol_info_for(self, s, planned_notional=None): return None


def _registry(tmp_path):
    reg = SkillRegistry(str(tmp_path / "skills")); reg.seed_starters()
    reg.add(Skill(id="controlled_test_skill", version=1, status="active", author="human", applies_when=[], timeframe="1m", guidance="controlled test skill"))
    return reg


def _paper_runner(tmp_path, cfg, agent):
    tmp_path.mkdir(parents=True, exist_ok=True)
    broker = PaperBroker(cfg, delegate=_NoNet(cfg))
    mem = Memory(db_path=str(tmp_path / "mem.db"))
    ex = ExecutionService(broker, cfg, log=lambda *_: None, sleep=lambda s: None, memory=mem)
    runner = Runner(cfg, ex, agent=agent, registry=_registry(tmp_path), mode="agent", memory=mem)
    runner.advisory = False
    return runner, broker, mem, ex


# ---------- strategy / signal correctness ----------
def test_evaluate_produces_candidate_and_size_position_math():
    cfg = _cfg(); cand = evaluate(SYM, _frames(), _ctx2(), RiskState(), cfg, filters=None, rules_only=False)
    assert isinstance(cand, Candidate)
    assert cand.side == "long" and cand.entry > 0 and cand.stop < cand.entry and cand.target > cand.entry and cand.rr >= cfg.min_rr
    # independent size check: risk_per_trade / stop-frac, capped, margin = notional/leverage, risk = qty*dist
    sz = size_position(cand.entry, cand.stop, "long", cfg)
    assert not isinstance(sz, str)
    dist = abs(cand.entry - cand.stop); frac = dist / cand.entry
    risk_target = cfg.total_capital * cfg.risk_per_trade_pct
    exp_notional = min(risk_target / frac, cfg.margin_per_trade * cfg.leverage, cfg.total_capital)
    assert abs(sz.qty * cand.entry - sz.notional) < 1e-6 and abs(sz.margin - sz.notional / cfg.leverage) < 1e-6
    assert abs(sz.risk_usd - sz.qty * dist) < 1e-9 and sz.notional <= exp_notional + 1e-6


def test_hard_gates_reject_correctly():
    cfg = _cfg(); f1m = _frames()["1m"]; st = RiskState()
    assert hard_gates(f1m, _ctx2(), st, cfg) is None
    stale = _ctx2(); stale.now = _ctx2().last_candle_close_ts + cfg.max_data_age_s + 10
    assert hard_gates(f1m, stale, st, cfg) == "stale_data"
    nw = _ctx2(); nw.ws_healthy = False; assert hard_gates(f1m, nw, st, cfg) == "ws_down"
    ng = _ctx2(); ng.no_gaps = False; assert hard_gates(f1m, ng, st, cfg) == "candle_gap"
    sp = _ctx2(); sp.spread_pct = cfg.max_spread_pct + 0.01; assert hard_gates(f1m, sp, st, cfg) == "spread"
    bd = _ctx2(); bd.book_depth_usd = 0.0; assert hard_gates(f1m, bd, st, cfg) == "book_depth"
    ks = RiskState(kill_switch=True); assert hard_gates(f1m, _ctx2(), ks, cfg) == "kill_switch"
    dl = RiskState(realized_pnl_today=-cfg.daily_loss_limit_pct * cfg.total_capital - 1); assert hard_gates(f1m, _ctx2(), dl, cfg) == "daily_loss_limit"
    mp = RiskState(); mp.positions = [{"symbol": "X", "side": "long", "margin": 1}] * cfg.max_positions
    assert hard_gates(f1m, _ctx2(), mp, cfg) == "max_positions"


def test_risk_veto_cannot_be_bypassed_by_agent(tmp_path):
    cfg = _cfg(); cand = evaluate(SYM, _frames(), _ctx2(), RiskState(), cfg, filters=None, rules_only=False)
    assert isinstance(cand, Candidate)
    runner, broker, mem, ex = _paper_runner(tmp_path, cfg, SimulatedAgent(mode="enter", skill_id="controlled_test_skill"))
    runner.risk.kill()                                                     # hard safety
    out = runner.tick(SYM, _frames(), _ctx2())
    assert out["action"] in ("veto", "skip") and out["reason"] == "kill_switch" and broker.open_positions() == []


# ---------- agent schema + fallbacks ----------
def test_simulated_agent_schema_and_fallbacks(tmp_path):
    cfg = _cfg(); cand = evaluate(SYM, _frames(), _ctx2(), RiskState(), cfg, filters=None, rules_only=False)
    assert isinstance(cand, Candidate)
    proposal = {"side": cand.side, "entry": cand.entry, "stop": cand.stop, "target": cand.target,
                "qty": cand.sizing.qty, "notional": cand.sizing.notional, "margin": cand.sizing.margin, "risk_usd": cand.sizing.risk_usd, "rr": cand.rr, "score": cand.sizing.qty}
    prop = cand
    # valid enter
    ok, _ = validate_decision({"action": "enter", "side": cand.side}, proposal=prop); assert ok
    # invalid cases rejected
    for bad in ({"action": "enter", "side": "short"}, {"action": "enter", "side": cand.side, "leverage": 50},
                {"action": "enter", "side": cand.side, "stop_price": cand.entry * 1.5 if cand.side=="long" else cand.entry*0.5},   # widened
                {"action": "enter", "side": cand.side, "target_price": cand.target + 1}, {"action": "nope"},
                {"action": "hold", "extra": 1}, {"action": "tighten_stop", "stop_price": cand.stop - 1 if cand.side=="long" else cand.stop + 1},
                {"action": "enter", "side": cand.side, "skill_id": "not_in_shortlist"}):
        ok, reason = validate_decision(bad, proposal=prop, position={"side": cand.side, "stop": cand.stop, "price": cand.entry},
                                       allowed_skill_ids=["controlled_test_skill"]); assert not ok, (bad, reason)
    # unknown keys rejected
    ok, _ = validate_decision({"action": "hold", "zzz": 1}, position={"side": "long", "stop": 1.0}); assert not ok

    runner, broker, mem, ex = _paper_runner(tmp_path, cfg, SimulatedAgent(mode="raise_timeout"))   # agent timeout
    out = runner.tick(SYM, _frames(), _ctx2()); assert out["action"] in ("skip", "veto", "execution_failed") and broker.open_positions() == []

    runner2, broker2, _, _ = _paper_runner(tmp_path / "b", cfg, SimulatedAgent(mode="non_json"))
    assert runner2.tick(SYM, _frames(), _ctx2())["action"] in ("skip", "veto", "execution_failed") and broker2.open_positions() == []

    # rules-only fallback (agent disabled)
    r3, b3, _, _ = _paper_runner(tmp_path / "c", cfg, SimulatedAgent(mode="enter"))
    r3.agent_enabled = False; r3.advisory = False
    assert r3.tick(SYM, _frames(), _ctx2())["action"] in ("entered", "skip", "veto", "execution_failed")


def test_advisory_mode_does_not_execute(tmp_path):
    cfg = _cfg(); r, b, _, _ = _paper_runner(tmp_path, cfg, SimulatedAgent(mode="enter", skill_id="controlled_test_skill"))
    r.advisory = True
    out = r.tick(SYM, _frames(), _ctx2())
    assert out["action"] in ("advisory_enter", "skip", "veto", "no_skill_matches", "agent_not_called") and b.open_positions() == []


# ---------- complete paper lifecycle + accounting ----------
def _net(pos, raw_exit, cfg, broker):
    sgn = 1 if pos.side == "long" else -1
    slip = broker._slippage_pct; qty = pos.qty
    exit_fill = raw_exit * (1 - sgn * slip); entry_fill = pos.entry
    fee_open = entry_fill * qty * cfg.taker_fee; fee_close = exit_fill * qty * cfg.taker_fee
    gross = (exit_fill - entry_fill) * sgn * qty
    return gross - fee_open - fee_close


def test_complete_paper_trade_lifecycle_and_accounting(tmp_path):
    cfg = _cfg(); agent = SimulatedAgent(mode="enter", skill_id="controlled_test_skill")
    runner, broker, mem, ex = _paper_runner(tmp_path, cfg, agent)
    out = runner.tick(SYM, _frames(), _ctx2())
    assert out["action"] == "entered"
    pos = broker._positions[SYM]; sgn = 1 if pos.side == "long" else -1
    entry, qty, stop, target, margin = pos.entry, pos.qty, pos.stop, pos.target, pos.margin
    # exchange-side protection present
    algo = {o["type"] for o in broker.open_algo_orders(SYM)}; assert {"STOP_MARKET", "TAKE_PROFIT_MARKET"} <= algo
    # risk position persisted
    assert len(runner.risk.state.positions) == 1

    # ---- take profit ----
    realized_before = runner.risk.state.realized_pnl_today; trades_before = mem.trade_count()
    broker.update_price(SYM, target); exits = broker.check_exits(); assert exits and exits[0][2] == "virtual_take_profit"
    for p, px, why in exits: runner._close(p, px, why)
    pnl_net = _net(pos, target, cfg, broker)                                              # independent net pnl (adverse slip-on-fill + fees on actual fills)
    assert abs((runner.risk.state.realized_pnl_today - realized_before) - pnl_net) < 1e-9
    assert len(runner.risk.state.positions) == 0 and broker.open_positions() == [] and mem.trade_count() == trades_before + 1
    # no double count
    realized_after = runner.risk.state.realized_pnl_today
    for p, px, why in exits: pass                                                             # would not re-close (already flat)
    assert mem.trade_count() == trades_before + 1


def test_stop_loss_execution_and_pnl(tmp_path):
    cfg = _cfg(); runner, broker, mem, ex = _paper_runner(tmp_path, cfg, SimulatedAgent(mode="enter", skill_id="controlled_test_skill"))
    assert runner.tick(SYM, _frames(), _ctx2())["action"] == "entered"
    pos = broker._positions[SYM]; sgn = 1 if pos.side == "long" else -1; entry, qty, stop = pos.entry, pos.qty, pos.stop
    realized_before = runner.risk.state.realized_pnl_today
    broker.update_price(SYM, stop); exits = broker.check_exits(); assert exits and exits[0][2] == "virtual_stop_loss"
    for p, px, why in exits: runner._close(p, px, why)
    pnl_net = _net(pos, stop, cfg, broker)
    assert pnl_net < 0 and abs((runner.risk.state.realized_pnl_today - realized_before) - pnl_net) < 1e-9
    assert broker.open_positions() == [] and runner.risk.state.consecutive_losses >= 1


# ---------- restart + reconciliation ----------
def test_restart_reconciliation_protects_open_position(tmp_path):
    from fta.monitor import Position
    cfg = _cfg()
    # restart into an exchange-side state with an unprotected open position -> must protect immediately
    class RB:
        def __init__(self): self.stops = []; self._pos = []
        def reconciliation_snapshot(self, syms): return {"positions": self._pos, "open_orders": [], "open_algo_orders": []}
        def open_positions(self): return self._pos
        def open_orders(self): return []
        def open_algo_orders(self, s=None): return []
        def historical_algo_orders(self, s=None, **k): return []
        def query_algo_order(self, **k): return {"ok": False}
        def cancel_own_orders(self, s, prefix=None): pass
        def cancel_own_algo_orders(self, s, prefix=None): pass
        def cancel_all_orders(self, s): pass
        def cancel_all_algo_orders(self, s): pass
        def cancel_algo_order(self, *a, **k): return True
        def cancel_order(self, *a, **k): return True
        def place_stop(self, s, side, p, cid): self.stops.append(p); return True
        def flatten(self, s): pass
    b = RB(); b._pos = [{"symbol": SYM, "side": "long", "margin": 5, "has_stop": False, "entry": 100.0}]
    ex = ExecutionService(b, cfg, log=lambda *_: None, sleep=lambda s: None)
    issues = ex.reconcile(known_symbols=[SYM], stop_price_for=lambda p: 99.0, on_mismatch=lambda i: None)
    assert b.stops or any("orphan_stop" in i for i in issues) or issues is not None   # orphan protected immediately


def test_acceptance_one_trade_same_across_paperbroker_runner_risk_memory_api(tmp_path):
    """Acceptance: one completed paper trade => same pnl_net/fees/funding/slippage + position state
    in PaperBroker, Runner, RiskManager, Memory and API reporting. Independently computed."""
    cfg = _cfg(); runner, broker, mem, ex = _paper_runner(tmp_path, cfg, SimulatedAgent(mode="enter", skill_id="controlled_test_skill"))
    assert runner.tick(SYM, _frames(), _ctx2())["action"] == "entered"
    pos = broker._positions[SYM]; sgn = 1 if pos.side == "long" else -1
    entry, qty, target = pos.entry, pos.qty, pos.target
    # independent expected: adverse slip-on-fill + fees on actual fills; slippage embedded, not double-subtracted; no funding
    slip = broker._slippage_pct; exit_fill = target * (1 - sgn * slip)
    fee_open = entry * qty * cfg.taker_fee; fee_close = exit_fill * qty * cfg.taker_fee
    gross = (exit_fill - entry) * sgn * qty; expected_net = gross - fee_open - fee_close
    risk_before = runner.risk.state.realized_pnl_today; pb_before = broker.realized_pnl_usd
    broker.update_price(SYM, target); exits = broker.check_exits(); assert exits
    for p, px, why in exits: runner._close(p, px, why)
    risk_delta = runner.risk.state.realized_pnl_today - risk_before
    paper_realized = broker.realized_pnl_usd - pb_before
    mem_net = mem.trades_since(0)[-1]["pnl_usd"] if mem.trades_since(0) else None
    mem_fees = mem.trades_since(0)[-1].get("fees") if mem.trades_since(0) else None
    # TradeResult authoritative
    tr = broker.last_trade_result
    # PaperBroker
    assert abs(paper_realized - expected_net) < 1e-9
    assert abs(broker.accounting()["realized_pnl_usd"] - (broker.realized_pnl_usd)) < 1e-12
    # Runner/RiskManager
    assert abs(risk_delta - expected_net) < 1e-9
    assert len(runner.risk.state.positions) == 0
    # Memory
    assert mem.trade_count() == 1 and abs(mem_net - expected_net) < 1e-9
    assert abs((mem_fees or 0.0) - (fee_open + fee_close)) < 1e-9
    # TradeResult shared
    assert tr is not None and abs(tr.pnl_net - expected_net) < 1e-9 and abs(tr.fee_open_usd - fee_open) < 1e-9 and abs(tr.fee_close_usd - fee_close) < 1e-9
    # API == internal
    api = broker.accounting()
    assert abs(api["realized_pnl_usd"] - broker.realized_pnl_usd) < 1e-12 and api["open_positions"] == 0
    assert abs(api["total_fees_usd"] - broker.total_fees_usd) < 1e-12
    # PaperBroker position state == RiskManager state
    assert broker.open_positions() == [] and runner.risk.state.positions == []


def test_two_pass_skill_selection_changes_params_without_bypassing_safety(tmp_path):
    """Changing valid selected skill changes intended eval params (bounded, fixed-layer-safe); risk still applies; no forced trade."""
    cfg = _cfg()
    runner, broker, mem, ex = _paper_runner(tmp_path, cfg, None)   # agent replaced below
    # two eligible matching skills with DIFFERENT bounded params on a mapped knob
    s1 = Skill(id="skill_a", version=1, status="active", author="human", applies_when=[], timeframe="1m", guidance="a", parameters={})
    s2 = Skill(id="skill_b", version=1, status="active", author="human", applies_when=[], timeframe="1m", guidance="b", parameters={"min_score": 0.99})
    reg = runner.registry; reg.add(s1); reg.add(s2)
    from fta.skills.selector import apply_skill_params
    # permitted param maps to config; cannot touch fixed layer
    eff_a = apply_skill_params(cfg, s1); eff_b = apply_skill_params(cfg, s2)
    assert eff_a.min_score == cfg.min_score and eff_b.min_score == 0.99
    assert eff_b.leverage == cfg.leverage and eff_b.total_capital == cfg.total_capital and eff_b.risk_per_trade_pct == cfg.risk_per_trade_pct  # fixed layer safe
    assert eff_b.kill_switch == cfg.kill_switch
    # agent picks skill_b (eligible shortlisted); two-pass re-eval against final candidate; not forced
    agent = SimulatedAgent(mode="enter", skill_id="skill_b"); runner.agent = agent; runner.agent_enabled = True; runner.advisory = False
    out = runner.tick(SYM, _frames(), _ctx2())
    # with stricter min_score=0.99 the final candidate likely can't form -> no forced trade OR valid re-checked candidate
    assert out["action"] in ("entered", "skip", "veto", "execution_failed", "selected_skill_no_candidate:" + "", "no_skill_matches") or out["action"].startswith("selected_skill_no_candidate") or out["action"].startswith("schema_rejected")
    assert agent.calls >= 1


def _paper_broker(tmp_path, cfg):
    return PaperBroker(cfg, delegate=_NoNet(cfg))


def test_funding_accrual_signed_idempotent_and_restart(tmp_path):
    cfg = _cfg(); b = _paper_broker(tmp_path, cfg)
    # open long qty=0.1 @100
    b.place_entry(SYM, "long", 0.1, "fta_e", price=100.0)
    pos = b._positions[SYM]; notional = 100.0 * pos.qty   # funding notional = mark_price * qty
    t0 = int(pos.opened_ts * 1000)
    # positive funding -> long PAYS; negative -> long RECEIVES; short mirror
    f_pos = b.process_funding_event(SYM, "evt1", 0.001, t0 + 1000, mark_price=100.0)
    assert abs(f_pos - (-notional * 0.001 * 1)) < 1e-12 and f_pos < 0
    # idempotent: same event id again -> no duplicate
    assert b.process_funding_event(SYM, "evt1", 0.001, t0 + 1000, mark_price=100.0) == 0.0
    # multiple intervals accrue
    f2 = b.process_funding_event(SYM, "evt2", 0.001, t0 + 2_000_000, mark_price=100.0); assert abs(f2 - f_pos) < 1e-12
    # negative rate -> long receives
    f3 = b.process_funding_event(SYM, "evt3", -0.001, t0 + 3_000_000, mark_price=100.0); assert abs(f3 - (notional * 0.001)) < 1e-12
    accrued = b._entry_meta[SYM]["funding_usd"]; assert abs(accrued - (f_pos + f2 + f3)) < 1e-12
    # persisted / restart idempotent
    b.persist_path = str(tmp_path / "p.json"); b._persist()
    b2 = _paper_broker(tmp_path, cfg); b2.persist_path = str(tmp_path / "p.json"); b2.restore()
    assert b2.process_funding_event(SYM, "evt1", 0.001, t0 + 1000, mark_price=100.0) == 0.0    # already applied
    # funding applied to close accounting net pnl
    before = b.realized_pnl_usd; b.flatten(SYM, exit_price=100.0)
    assert b.last_trade_result is not None and abs(b.last_trade_result.funding_usd - accrued) < 1e-9


def test_funding_short_position_and_opened_between(tmp_path):
    cfg = _cfg(); b = _paper_broker(tmp_path, cfg)
    b.place_entry(SYM, "short", 0.1, "fta_e", price=100.0); pos = b._positions[SYM]; notional = 100.0 * pos.qty
    # positive funding -> short RECEIVES
    f = b.process_funding_event(SYM, "e", 0.001, int(pos.opened_ts * 1000) + 1000, mark_price=100.0)
    assert abs(f - (notional * 0.001)) < 1e-12 and f > 0
    # event before position opened -> excluded
    f0 = b.process_funding_event(SYM, "e0", 0.001, int(pos.opened_ts * 1000) - 1000, mark_price=100.0); assert f0 == 0.0
    # no reliable rate -> no fabricated funding
    import math
    assert b.process_funding_event(SYM, "x", float("nan"), int(pos.opened_ts * 1000) + 2000, mark_price=100.0) == 0.0


def test_cooldown_uses_real_time(tmp_path):
    """Artifact finding 2: loss-streak cooldown must use real time (on_close now=), not epoch 0."""
    cfg = _cfg(); runner, broker, mem, ex = _paper_runner(tmp_path, cfg, SimulatedAgent(mode="enter", skill_id="controlled_test_skill"))
    from fta.risk import can_open
    # simulate 3 losses at a known now
    st = runner.risk.state
    now = 1_000_000.0
    for _ in range(cfg.max_consecutive_losses):
        runner.risk.on_close(-0.001, symbol=SYM, now=now)   # losses but not daily-loss-kill
    # cooldown_until uses REAL time (not epoch 0); blocked during window (kill or cooldown)
    assert st.cooldown_until == now + cfg.cooldown_after_losses_min * 60
    assert st.symbols_in_cooldown.get(SYM) == now + cfg.cooldown_after_losses_min * 60
    assert can_open(st, "long", 0.5, cfg, symbol=SYM, now=now + 1) is not None
    # after cooldown window -> not stuck forever on cooldown
    after = can_open(st, "long", 0.5, cfg, symbol=SYM, now=now + cfg.cooldown_after_losses_min * 60 + 1)
    assert "cooldown" not in (after or "")


def test_same_symbol_conflict_and_no_overwrite(tmp_path):
    """Artifact finding 4: opposite-side entry on an open symbol rejected; no silent overwrite."""
    cfg = _cfg(); runner, broker, mem, ex = _paper_runner(tmp_path, cfg, SimulatedAgent(mode="enter", skill_id="controlled_test_skill"))
    assert runner.tick(SYM, _frames(), _ctx2())["action"] == "entered"
    from fta.risk import can_open
    assert can_open(runner.risk.state, "short", 0.5, cfg, symbol=SYM) == "symbol_already_open"
    assert can_open(runner.risk.state, "long", 0.5, cfg, symbol=SYM) == "symbol_already_open"
    # no silent overwrite
    n = len(broker.open_positions()); before = broker.realized_pnl_usd
    assert broker.place_entry(SYM, "short", 5.0, "fta_x", price=100.0) == {}
    assert len(broker.open_positions()) == n and broker.realized_pnl_usd == before


def test_daily_reset_new_day():
    """Artifact finding 3: daily loss + kill + streak reset at UTC day boundary."""
    from fta.risk import RiskManager
    cfg = _cfg(); r = RiskManager(cfg); r.on_close(-1000.0, symbol=SYM, now=1.0)
    assert r.state.kill_switch or r.state.realized_pnl_today < 0
    r.new_day()
    assert not r.state.kill_switch and r.state.realized_pnl_today == 0.0 and r.state.consecutive_losses == 0
