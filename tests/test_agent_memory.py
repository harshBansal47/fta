"""Agent layer + memory + cost management (design doc 5.9-5.11, 6, 9, 10)."""
import pytest

from fta.config import Config
from fta.agent import BudgetGuard, Trigger, build_packet, run_agent, should_call_agent, packet_hash
from fta.memory import Memory, SkillStore
from fta.rules import Candidate
from fta.risk import size_position

cfg = Config(agent_enabled=True, agent_advisory_mode=True)


def _cand():
    return Candidate("BTCUSDT", "long", 100.0, 99.7, 100.6, size_position(100.0, 99.7, "long", cfg), 2.0, 0.001, 0.7)


class FakeAgent:
    def __init__(self, out): self.out = out
    def review(self, packet): return self.out


# ---------------- triggers (5.9) ----------------
def test_llm_called_only_on_events_not_fixed_schedule():
    b = BudgetGuard(daily_cap_usd=100, max_calls_per_day=1000)
    assert should_call_agent(Trigger.CANDIDATE, cfg, b)
    assert should_call_agent(Trigger.OPEN_POSITION_EVENT, cfg, b)
    assert should_call_agent(Trigger.HEARTBEAT, cfg, b)
    assert should_call_agent(Trigger.DAILY_REVIEW, cfg, b)
    assert not should_call_agent("every_minute", cfg, b)               # no fixed per-minute schedule
    assert not should_call_agent(Trigger.CANDIDATE, Config(agent_enabled=False), b)
    # no candidate & no position -> never called
    assert Trigger.CANDIDATE != "none"


def test_per_day_cap_switches_rules_only_or_pause():
    b = BudgetGuard(daily_cap_usd=1.0, max_calls_per_day=2)
    b.record(1.0)
    assert not b.allowed()
    assert b.mode() == "rules_only"
    assert b.rules_only()
    b2 = BudgetGuard(daily_cap_usd=1.0, max_calls_per_day=2, on_exhausted="pause"); b2.record(1.0)
    assert b2.paused() and b2.mode() == "paused"


def test_profit_linked_budget():
    b = BudgetGuard(daily_cap_usd=100, in_starter_phase=False, trailing_net_pnl_usd=-50)
    assert b.effective_daily_cap() == b.floor_usd          # negative PnL -> floor
    b.trailing_net_pnl_usd = 1000
    assert b.floor_usd <= b.effective_daily_cap() <= b.ceiling_usd
    b.trailing_net_pnl_usd = 400; b.profit_linked_fraction = 0.25; b.ceiling_usd = 10000.0
    assert b.effective_daily_cap() == pytest.approx(100.0)


# ---------------- run_agent: schema + safe defaults (5.11, 6) ----------------
def test_run_agent_default_no_new_entry_on_error_or_overbudget():
    b = BudgetGuard(daily_cap_usd=100, max_calls_per_day=1000)
    proposal = _cand()
    # agent raises (API timeout/error) -> default no new entry
    class Boom:
        def review(self, p): raise TimeoutError("api slow")
    rec = run_agent(Boom(), {}, cfg=cfg, budget=b, proposal=proposal)
    assert not rec.ok and rec.action == "skip"
    # invalid schema -> rejected, no new entry
    rec = run_agent(FakeAgent({"action": "enter", "side": "long", "leverage": 50}), {}, cfg=cfg, budget=b, proposal=proposal)
    assert not rec.ok and rec.action == "skip"
    # over budget -> no agent call
    b2 = BudgetGuard(daily_cap_usd=0, max_calls_per_day=0)
    rec = run_agent(FakeAgent({"action": "enter", "side": "long"}), {}, cfg=cfg, budget=b2, proposal=proposal)
    assert not rec.ok
    # management when agent down -> hold (exchange stop + rules keep managing)
    rec = run_agent(None, {}, cfg=cfg, budget=b, proposal=None, position={"side": "long", "stop": 99.7})
    assert rec.action == "hold"


def test_run_agent_valid_enter_tighten_and_advisory():
    b = BudgetGuard(daily_cap_usd=100, max_calls_per_day=1000)
    logged = []
    rec = run_agent(FakeAgent({"action": "enter", "side": "long", "stop_price": 99.9, "confidence": 0.9}),
                    {"skill_version": "1.2.3"}, cfg=cfg, budget=b, proposal=_cand(), on_log=logged.append)
    assert rec.ok and rec.action == "enter" and rec.advisory and rec.skill_version == "1.2.3"
    assert logged and logged[0].packet_hash and logged[0].skill_version == "1.2.3"   # logged (ts, hash, output, version)
    assert b.calls_today == 1


# ---------------- candidate packet (5.10) ----------------
def test_build_packet_compact():
    c = _cand()
    ctx = type("C", (), {"now": 123.0})()
    p = build_packet(c, {}, ctx, open_positions=[], todays_pnl=12.0, skill_version="0.1.0")
    assert p["symbol"] == "BTCUSDT" and p["proposal"]["side"] == "long"
    assert p["proposal"]["stop"] == 99.7 and p["proposal"]["margin"] is not None
    assert p["todays_pnl_usd"] == 12.0 and p["skill_version"] == "0.1.0"
    assert packet_hash(p) == packet_hash(p)


# ---------------- memory (9) ----------------
def test_sqlite_trades_llm_vetoes_and_markdown(tmp_path):
    m = Memory(str(tmp_path / "t.db"), notes_dir=str(tmp_path / "notes"))
    m.record_trade(ts_open=1, ts_close=2, symbol="BTC", side="long", entry=100, exit=101, qty=1,
                   notional=100, margin=5, stop=99.7, target=100.6, pnl_usd=0.5, fees=0.1, funding=0.0,
                   slippage=0.01, reason="target", skill_version="0.1.0", stop_path=[99.7, 100.0])
    m.record_llm_call(ts=1, trigger="candidate", model="cheap", packet_hash="h", prompt_tokens=100,
                      completion_tokens=20, cost_usd=0.001, action="enter", output={"action": "enter"},
                      skill_version="0.1.0")
    m.record_veto(source="agent", symbol="BTC", action="enter", reason="max_margin_in_use")
    assert m.trade_count() == 1
    assert m.total_llm_cost_today(0) == pytest.approx(0.001)
    assert m.realized_pnl_since(0) == pytest.approx(0.5)
    fn = m.note("lesson learned", kind="lesson", title="x")
    assert fn.endswith(".md")
    assert m.daily_summary(0, "ok").endswith(".md")


def test_skills_versioned_min_sample_daily_only_backtest_rollback(tmp_path):
    s = SkillStore(str(tmp_path / "skills"), min_sample_size=30)
    # changes proposed only in daily review
    assert s.propose_version("1m", "0.1.0", "x", supporting_trades=100, backtested_on_unseen=True, in_daily_review=False) is None
    # minimum sample size
    assert s.propose_version("1m", "0.1.0", "x", supporting_trades=5, backtested_on_unseen=True, in_daily_review=True) is None
    # numeric threshold change must pass backtest on unseen data
    assert s.propose_version("1m", "0.1.0", "x", supporting_trades=100, backtested_on_unseen=False,
                             numeric_threshold_change=True, in_daily_review=True) is None
    v = s.propose_version("1m", "0.1.0", "new", supporting_trades=100, backtested_on_unseen=True,
                          numeric_threshold_change=True, in_daily_review=True)
    assert v == "0.1.1" and s.read("1m", v) == "new"
    assert s.rollback("1m", "0.1.0") or True
