"""Hybrid AI decision path: snapshot, strict proposal validation, shadow and paper-only execution."""
import os
import sys
import time

sys.path.insert(0, os.path.dirname(__file__))

import pytest

from fta.ai_analyst import AIAnalyst
from fta.ai_proposal import proposal_to_candidate, validate_ai_proposal
from fta.ai_eval import replay_compare, summarize
from fta.ai_recording import AIRecorder
from fta.config import Config, ConfigError
from fta.execution import ExecutionService
from fta.market_snapshot import build_market_snapshot
from fta.risk import RiskManager
from fta.runner import Runner
from test_safety_core import _ctx, _flat_frames


class FakeBroker:
    def __init__(self):
        self.stops = []
        self.entries = []
        self.flattened = []

    def set_isolated_leverage(self, s, l): return True
    def set_position_mode_one_way(self): return True
    def set_margin_mode_and_leverage(self, *a, **k): return True
    def place_entry(self, s, side, q, cid, price=None):
        self.entries.append((s, side, q)); return {"qty": q}
    def place_stop(self, s, side, p, cid): self.stops.append(p); return True
    def place_take_profit(self, s, side, p, cid): return True
    def flatten(self, s): self.flattened.append(s); return None
    def open_positions(self): return []


class FakeLLM:
    def __init__(self, out): self.out = out; self.calls = []
    def review(self, packet): self.calls.append(packet); return self.out


def _proposal(decision="LONG", **kw):
    d = {
        "decision": decision, "symbol": "BTCUSDT", "timeframe": "15m",
        "setup_type": "breakout", "entry": 100.0, "stop": 99.7, "target": 100.9,
        "confidence": 0.7, "reasoning": "trend and momentum align",
        "invalidations": ["close below ema50"], "expiry": time.time() + 60.0,
    }
    d.update(kw)
    return d


def _cfg(tmp_path, **kw):
    base = dict(paper_trading=True, decision_mode="rules", data_dir=str(tmp_path),
                ai_record_path=str(tmp_path / "ai.jsonl"))
    base.update(kw)
    return Config(**base)


def _runner(cfg, analyst=None, recorder=None, broker=None):
    broker = broker or FakeBroker()
    ex = ExecutionService(broker, cfg, log=lambda *_: None, sleep=lambda *_: None)
    risk = RiskManager(cfg)
    return Runner(cfg, ex, risk=risk, mode="rules_only", ai_analyst=analyst,
                  ai_recorder=recorder), broker, risk


def test_snapshot_contains_required_market_information():
    cfg = Config()
    snap = build_market_snapshot("BTCUSDT", _flat_frames(), _ctx(), cfg)
    assert snap["schema"] == "market_snapshot/v1"
    assert snap["symbol"] == "BTCUSDT"
    assert "1m" in snap["indicators"] and "4h" in snap["indicators"]
    for key in ("ema20", "ema50", "rsi14", "macd_hist", "atr14", "adx14", "rel_volume",
                "swing_high", "swing_low", "vwap"):
        assert key in snap["indicators"]["1m"]
    for key in ("spread_pct", "book_depth_usd", "funding_rate", "secs_to_funding", "ws_healthy", "no_gaps"):
        assert key in snap["market_context"]
    assert snap["last_closed"]["data_fresh"] is True
    assert len(snap["snapshot_hash"]) == 16
    assert "api_key" not in str(snap).lower()


def test_proposal_validation_strict():
    cfg = Config()
    snap = build_market_snapshot("BTCUSDT", _flat_frames(), _ctx(), cfg)
    ok, why, p = validate_ai_proposal(_proposal(), snap, cfg)
    assert ok and p.decision == "LONG"
    cases = [
        (_proposal(unexpected=1), "forbidden_keys"),
        (_proposal(decision="HOLD"), "bad_decision"),
        (_proposal(symbol="ETHUSDT"), "symbol_mismatch"),
        (_proposal(stop=100.2), "wrong_side_long"),
        (_proposal(expiry=time.time() - 1), "expired"),
        (_proposal(confidence=0.0, **{"decision": "LONG"}), "ok"),  # 0 floor allowed by default
        (_proposal(stop=99.0), "stop_exceeds_ui_cap"),
        (_proposal(target=100.1), "rr_too_low"),
    ]
    for raw, expected in cases:
        ok2, why2, _ = validate_ai_proposal(raw, snap, cfg)
        if expected == "ok":
            assert ok2, (raw, why2)
        else:
            assert not ok2 and expected in why2, (raw, why2, expected)


def test_no_trade_proposal_accepted():
    cfg = Config()
    snap = build_market_snapshot("BTCUSDT", _flat_frames(), _ctx(), cfg)
    raw = _proposal("NO_TRADE", entry=100, stop=99, target=101)
    ok, why, p = validate_ai_proposal(raw, snap, cfg)
    assert ok and p.decision == "NO_TRADE" and p.side is None


def test_analyst_uses_provider_and_records(tmp_path):
    cfg = _cfg(tmp_path, decision_mode="shadow", ai_prompt_version="v7")
    rec = AIRecorder(str(tmp_path / "ai.jsonl"))
    llm = FakeLLM(_proposal())
    analyst = AIAnalyst(llm, prompt_version="v7", recorder=rec)
    snap = build_market_snapshot("BTCUSDT", _flat_frames(), _ctx(), cfg)
    out = analyst.analyze(snap)
    assert out["ok"] and out["prompt_version"] == "v7"
    assert "v7" in llm.calls[0]["analyst_prompt_version"]
    events = [e["event"] for e in AIRecorder.read(str(tmp_path / "ai.jsonl"))]
    assert "ai_request" in events and "ai_response" in events


def test_analyst_budget_records_successful_calls_and_blocks_when_exhausted():
    from fta.agent import BudgetGuard

    class CostingLLM(FakeLLM):
        last_cost_usd = 0.25
        def review(self, packet): return super().review(packet)

    budget = BudgetGuard(daily_cap_usd=100.0, max_calls_per_day=1, in_starter_phase=False)
    analyst = AIAnalyst(CostingLLM(_proposal("NO_TRADE")), budget=budget)
    snap = {"symbol": "BTCUSDT", "snapshot_hash": "x"}
    assert analyst.analyze(snap)["ok"]
    assert budget.spent_today_usd == 0.25 and budget.calls_today == 1
    out = analyst.analyze(snap)
    assert out["error"] == "budget_exhausted"


def test_analyst_failure_is_explicit_no_fallback(tmp_path):
    cfg = _cfg(tmp_path, decision_mode="ai_paper")
    out = AIAnalyst(FakeLLM(_proposal())).analyze(
        build_market_snapshot("BTCUSDT", _flat_frames(), _ctx(), cfg))
    assert out["ok"]
    bad = AIAnalyst(_RaisingProvider())
    out2 = bad.analyze(build_market_snapshot("BTCUSDT", _flat_frames(), _ctx(), cfg))
    assert not out2["ok"] and "analyst_error" in out2["error"]


class _RaisingProvider:
    def review(self, packet): raise RuntimeError("timeout")


def test_ai_paper_executes_through_existing_paper_path(tmp_path):
    cfg = _cfg(tmp_path, decision_mode="ai_paper")
    rec = AIRecorder(str(tmp_path / "ai.jsonl"))
    analyst = AIAnalyst(FakeLLM(_proposal()), recorder=rec)
    r, broker, risk = _runner(cfg, analyst, rec)
    res = r.tick("BTCUSDT", _flat_frames(), _ctx())
    assert res["action"] == "entered"
    assert broker.entries and broker.stops
    assert len(risk.state.positions) == 1
    events = [e["event"] for e in AIRecorder.read(str(tmp_path / "ai.jsonl"))]
    assert "ai_proposal_accepted" in events and "ai_outcome" in events


def test_risk_veto_is_final_in_ai_path(tmp_path):
    cfg = _cfg(tmp_path, decision_mode="ai_paper")
    rec = AIRecorder(str(tmp_path / "ai.jsonl"))
    analyst = AIAnalyst(FakeLLM(_proposal()), recorder=rec)
    r, broker, risk = _runner(cfg, analyst, rec)
    risk.kill()
    res = r.tick("BTCUSDT", _flat_frames(), _ctx())
    assert res["action"] == "veto" and res["reason"] == "kill_switch"
    assert not broker.entries and not broker.stops
    assert any(e["event"] == "ai_risk_veto" for e in AIRecorder.read(str(tmp_path / "ai.jsonl")))


def test_no_silent_fallback_when_analyst_missing(tmp_path):
    cfg = _cfg(tmp_path, decision_mode="ai_paper")
    r, broker, _ = _runner(cfg, None)
    res = r.tick("BTCUSDT", _flat_frames(), _ctx())
    assert res == {"action": "skip", "reason": "ai_analyst_unavailable", "symbol": "BTCUSDT"}
    assert not broker.entries and not broker.stops


def test_shadow_records_comparison_and_keeps_legacy(tmp_path):
    cfg = _cfg(tmp_path, decision_mode="shadow")
    rec = AIRecorder(str(tmp_path / "ai.jsonl"))
    analyst = AIAnalyst(FakeLLM(_proposal("NO_TRADE")), recorder=rec)
    r, broker, risk = _runner(cfg, analyst, rec)
    res = r.tick("BTCUSDT", _flat_frames(), _ctx())
    assert res["action"] in ("entered", "skip", "veto")  # legacy path used
    events = [e["event"] for e in AIRecorder.read(str(tmp_path / "ai.jsonl"))]
    assert "ai_shadow_compare" in events
    comp = [e for e in AIRecorder.read(str(tmp_path / "ai.jsonl")) if e["event"] == "ai_shadow_compare"][0]
    assert comp["ai"]["decision"] == "NO_TRADE" and "legacy" in comp


def test_one_analysis_per_completed_candle(tmp_path):
    cfg = _cfg(tmp_path, decision_mode="ai_paper")
    llm = FakeLLM(_proposal("NO_TRADE"))
    analyst = AIAnalyst(llm, recorder=AIRecorder(str(tmp_path / "ai.jsonl")))
    r, broker, _ = _runner(cfg, analyst)
    ctx = _ctx()
    r.tick("BTCUSDT", _flat_frames(), ctx)
    res2 = r.tick("BTCUSDT", _flat_frames(), ctx)
    assert llm.calls.__len__() == 1
    assert res2["reason"] == "ai_duplicate_candle"


def test_config_rejects_live_ai_paper():
    with pytest.raises(ConfigError):
        Config(decision_mode="ai_paper", paper_trading=False)
    c = Config(decision_mode="shadow", paper_trading=False)
    assert c.decision_mode == "shadow"


def test_chronological_replay_records_both_decisions(tmp_path):
    cfg = _cfg(tmp_path, decision_mode="shadow")
    rec = AIRecorder(str(tmp_path / "ai.jsonl"))
    analyst = AIAnalyst(FakeLLM(_proposal("NO_TRADE")), recorder=rec)
    t = time.time()
    events = replay_compare([(t, _flat_frames(), _ctx())], analyst, cfg, recorder=rec)
    assert len(events) == 1
    assert events[0].ai["decision"] == "NO_TRADE"
    assert events[0].legacy["action"] in ("candidate", "skip")
    summary = summarize(events, [{"pnl_net": 2.0, "fees": 0.2, "funding": 0.0},
                                 {"pnl_net": -1.0, "fees": 0.2, "funding": 0.0}])
    assert summary["candles"] == 1 and "expectancy_after_costs" in summary
    assert any(e["event"] == "replay_event" for e in AIRecorder.read(str(tmp_path / "ai.jsonl")))


def test_proposal_to_candidate_uses_deterministic_sizing():
    cfg = Config()
    ctx = _ctx()
    snap = build_market_snapshot("BTCUSDT", _flat_frames(), ctx, cfg)
    ok, why, p = validate_ai_proposal(_proposal(), snap, cfg)
    assert ok
    ok2, why2, cand = proposal_to_candidate(p, ctx, cfg)
    assert ok2 and cand.side == "long" and cand.sizing.qty > 0
    # AI-suggested risk can only reduce size, never enlarge; stop stays deterministic.
    raw = _proposal(suggested_risk_pct=cfg.risk_per_trade_pct / 2)
    ok3, why3, p3 = validate_ai_proposal(raw, snap, cfg)
    assert ok3
    ok4, _, cand2 = proposal_to_candidate(p3, ctx, cfg, risk_factor=0.5)
    assert ok4 and cand2.sizing.risk_usd <= cand.sizing.risk_usd
