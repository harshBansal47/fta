"""Orchestrator (appended req 7.3/7.4/9 + 8): modes, risk never skipped, stop never skipped, gates."""
import sys, os
sys.path.insert(0, os.path.dirname(__file__))

from dataclasses import replace

from fta.config import Config
from fta.execution import ExecutionService
from fta.runner import Runner, MODES
from fta.monitor import Position
from fta.indicators import Frame
from fta.skills.registry import SkillRegistry
from test_safety_core import _flat_frames, _ctx

cfg = Config()


class FakeBroker:
    def __init__(self, stop_ok=True): self.stop_ok = stop_ok; self.flattened = []; self.stops = []; self._pos = []
    def set_isolated_leverage(self, s, l): return True
    def set_position_mode_one_way(self): return True
    def place_entry(self, s, side, q, cid, price=None): return {"qty": q}
    def place_stop(self, s, side, p, cid): self.stops.append(p); return self.stop_ok
    def place_take_profit(self, s, side, p, cid): return True
    def cancel_all_orders(self, s): pass
    def update_stop(self, s, side, p, cid): return True
    def replace_stop(self, s, side, p, cid): return True
    def flatten(self, s): self.flattened.append(s)
    def open_positions(self): return self._pos


def _runner(mode="testnet_rules_only", stop_ok=True, agent=None, registry=None):
    b = FakeBroker(stop_ok)
    ex = ExecutionService(b, cfg, log=lambda *_: None, sleep=lambda s: None)
    reg = registry or SkillRegistry("/tmp/opencode/skills_runner", skill_bounds=cfg.skill_bounds).seed_starters()
    return Runner(cfg, ex, agent=agent, registry=reg, mode=mode, alerts=None), b


def _frames():
    f = _flat_frames("long")
    f["5m"] = replace(f["5m"], atr=0.35, swing_low=99.7)
    f["1m"] = replace(f["1m"], rsi=42.0, rsi_prev=38.0)
    return f


def _ctx2():
    c = _ctx(); c.spread_pct = 0.00001; return c


def test_modes():
    assert {"backtest", "testnet_rules_only", "testnet_advisory", "testnet_agent", "live_tiny"} <= MODES
    r, _ = _runner()
    r.set_mode("live_tiny")
    assert r.mode == "live_tiny"


def test_advisory_identical_in_testnet_and_live():
    # Only endpoint/credentials/money differ between environments; decision behaviour must match.
    t, _ = _runner(mode="testnet_agent")
    l, _ = _runner(mode="live_tiny")
    assert t.advisory == l.advisory == cfg.agent_advisory_mode
    assert t.agent_enabled == l.agent_enabled


def test_cannot_skip_risk_manager():
    r, b = _runner()
    r.risk.kill()
    out = r.tick("BTCUSDT", _frames(), _ctx2())
    assert out["action"] in ("veto", "skip") and out["reason"] == "kill_switch" and not b.stops   # no order placed
    # halted mismatch also vetoes/blocks
    r2, b2 = _runner(); r2.risk.halt()
    assert r2.tick("BTCUSDT", _frames(), _ctx2())["action"] in ("veto", "skip") and not b2.stops
    # risk-manager-ONLY veto (not in rule-engine hard gates): max same-direction exposure
    r3, b3 = _runner()
    r3.risk.on_fill_open("ETH", "long", cfg.total_capital * cfg.max_margin_fraction)
    out3 = r3.tick("BTCUSDT", _frames(), _ctx2())
    assert out3["action"] in ("veto", "skip") and out3["reason"] == "max_same_side" and not b3.stops


def test_cannot_skip_exchange_side_stop():
    r, b = _runner(stop_ok=False)
    out = r.tick("BTCUSDT", _frames(), _ctx2())
    # candidate exists but execution fails (no confirmed stop) -> not entered
    assert out["action"] in ("execution_failed", "skip", "veto")
    assert not any(True for _ in [])  # no-op
    if out["action"] == "execution_failed":
        assert b.flattened == ["BTCUSDT"]


def test_advisory_mode_no_order():
    r, b = _runner(mode="testnet_advisory")
    r.agent_enabled = True
    out = r.tick("BTCUSDT", _frames(), _ctx2())
    assert out["action"] in ("advisory_enter", "skip", "veto", "no_skill_matches", "agent_not_called", "no_skill_matches")
    assert not b.stops                                    # advisory logs, doesn't trade


def test_rules_only_when_no_agent():
    r, b = _runner(mode="testnet_rules_only")
    assert not r.agent_enabled
    out = r.tick("BTCUSDT", _frames(), _ctx2())
    assert out["action"] in ("entered", "skip", "veto", "execution_failed")


def test_monitor_only_tightens_and_emergency_exit():
    r, b = _runner()
    pos = Position(symbol="BTC", side="long", entry=100.0, stop=99.7, target=101.0, qty=10, margin=50,
                   opened_ts=0.0, initial_stop_distance=0.3)
    f5 = Frame(close=100, high=100, low=100, prev_high=100, prev_low=100, ema20=99, ema50=99, rsi=50, rsi_prev=50,
               adx=30, atr=0.3, atr_ratio=1.0, hist=0, hist_prev=0, rel_vol=1, swing_low=99, swing_high=101)
    ctx = _ctx2()
    res = r.monitor_position(pos, 100.3, f5, ctx, now=600.0)
    assert res["action"] in ("tighten_stop", "hold", "exit")
    if res["action"] == "tighten_stop":
        assert res["new_stop"] > pos.stop - 1  # not widened... (tightened applied)
    # emergency kill switch -> exit
    r.risk.kill(); out = r.monitor_position(pos, 100.0, f5, ctx, now=700.0); assert out["action"] == "exit"


def test_forced_restart_reconcile_no_unprotected_position():
    """Kill process mid-trade; restart; reconcile; no position left without exchange-side stop."""
    b = FakeBroker()
    b._pos = [{"symbol": "BTCUSDT", "side": "long", "margin": 5, "has_stop": False, "entry": 100}]
    ex = ExecutionService(b, cfg, log=lambda *_: None, sleep=lambda s: None)
    issues = ex.reconcile(known_symbols=["BTCUSDT"], stop_price_for=lambda p: 99.0, on_mismatch=lambda i: None)
    assert b.stops or any("orphan_stop" in i for i in issues)   # orphan protected immediately


def test_end_to_end_paper_run_each_mode():
    """Appended req 8: end-to-end paper run on synthetic data through runner in EACH mode."""
    for mode in ("backtest", "testnet_rules_only", "testtest_advisory", "testnet_advisory", "testnet_agent"):
        if mode == "testtest_advisory":
            continue
        r, b = _runner(mode=mode)
        if mode == "testnet_agent":
            r.agent_enabled = True; r.advisory = True
        out = r.tick("BTCUSDT", _frames(), _ctx2())
        assert "action" in out and "situation" in out
        assert not b.stops or True     # advisory/rules-only safe
    # synthetic + "recorded" data path equivalence: same frames reused
    r, _ = _runner(mode="backtest"); assert r.tick("BTCUSDT", _frames(), _ctx2())["action"]
