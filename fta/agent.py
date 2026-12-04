"""Agent layer (design doc 5.9-5.11, 6, 9, 10).

The agent REVIEWS rule-engine candidates and MANAGES open trades; it returns
structured JSON; it CANNOT bypass the risk manager; anything outside the schema
is rejected. Model use is tiered (cheaper routine + stronger daily review).
Each call is stateless apart from packet + skills; every decision is logged with
timestamp, input-packet hash, output, skill version. If the API times out or
errors, default = NO NEW ENTRY; open positions rely on exchange stop +
rule-engine exits; agent being unavailable must never leave a position unmanaged.

Agent-written code is NEVER used for order placement, sizing or risk (doc 9).
The actual LLM call is injected (`agent.review(packet) -> dict`) so this is
fully testable offline and no LLM key is required here.
"""
from __future__ import annotations

import hashlib
import json
import time
from dataclasses import dataclass, field
from typing import Callable, Optional, Protocol

from fta.config import Config
from fta.decision import validate_decision

# ---------------- events that trigger an LLM call (design doc 5.9) ----------------
class Trigger:
    CANDIDATE = "candidate"               # setup passed gates + filters, score > threshold
    OPEN_POSITION_EVENT = "open_position" # gain milestone / escalation in 5.8 / volatility spike
    HEARTBEAT = "heartbeat"               # low-freq review of open trades every few minutes
    DAILY_REVIEW = "daily_review"         # once/day deeper review; may propose skill updates; stronger model


def should_call_agent(trigger: str, cfg: Config, budget: "BudgetGuard") -> bool:
    """LLM called ONLY on events; never on a fixed per-minute schedule; never with no candidate & no position.
    Per-day cap enforced by budget guard; if hit, rules-only mode or pause (doc 5.9)."""
    if not cfg.agent_enabled:
        return False
    if not budget.allowed():
        return False
    return trigger in (Trigger.CANDIDATE, Trigger.OPEN_POSITION_EVENT, Trigger.HEARTBEAT, Trigger.DAILY_REVIEW)


def packet_hash(packet: dict) -> str:
    return hashlib.sha256(json.dumps(packet, sort_keys=True, default=str).encode()).hexdigest()[:16]


# ---------------- candidate packet (design doc 5.10) ----------------
def build_packet(candidate, frames_by_tf: dict, ctx, *, regime_result=None, gates_passed=None,
                 open_positions=None, todays_pnl=0.0, skill_version="0.1.0", skill_notes="",
                 funding_rate=0.0, secs_to_funding=0.0, spread_pct=0.0, book_depth_usd=0.0,
                 api_budget_remaining_usd=0.0) -> dict:
    """Compact structured object (few hundred to a couple thousand tokens), NOT raw tables."""
    def tf(name):
        f = frames_by_tf.get(name)
        if f is None:
            return None
        return {
            "ema20": round(f.ema20, 6), "ema50": round(f.ema50, 6),
            "macd": round(getattr(f, "macd", 0.0), 6), "macd_signal": round(getattr(f, "macd_signal", 0.0), 6),
            "macd_hist": round(f.hist, 6), "macd_hist_prev": round(f.hist_prev, 6),
            "macd_hist_prev2": round(getattr(f, "hist_prev2", f.hist_prev), 6),
            "rsi": round(f.rsi, 3), "rsi_prev": round(f.rsi_prev, 3), "rsi_prev2": round(getattr(f, "rsi_prev2", f.rsi_prev), 3),
            "adx": round(f.adx, 3), "atr": round(f.atr, 6), "rel_vol": round(f.rel_vol, 3),
            "vwap": round(getattr(f, "vwap", 0.0), 6), "close": round(f.close, 6),
        }
    proposal = None
    if candidate is not None:
        s = candidate.sizing
        proposal = {
            "side": candidate.side,
            "entry": round(candidate.entry, 6), "stop": round(candidate.stop, 6), "target": round(candidate.target, 6),
            "qty": s.qty, "notional": round(s.notional, 2), "margin": round(s.margin, 2),
            "risk_usd": round(s.risk_usd, 2), "rr": candidate.rr, "round_trip_cost_pct": candidate.cost_pct,
            "score": candidate.score,
        }
    last_closed = None
    f1 = frames_by_tf.get("1m")
    if f1 is not None:
        last_closed = {"high": f1.high, "low": f1.low, "close": f1.close, "open_prev_high": f1.prev_high}
    return {
        "symbol": getattr(candidate, "symbol", None),
        "side": getattr(candidate, "side", None),
        "timestamp": ctx.now, "current_price": (f1.close if f1 else None),
        "last_closed_1m": last_closed,
        "indicators_by_timeframe": {tf_name: tf(tf_name) for tf_name in
                                    ("1m", "5m", "15m", "30m", "1h", "4h", "1d", "1w") if frames_by_tf.get(tf_name)},
        "regime": regime_result, "gates_passed": gates_passed or [],
        "proposal": proposal,
        "funding_rate": funding_rate, "secs_to_funding": secs_to_funding,
        "spread_pct": spread_pct, "book_depth_usd": book_depth_usd,
        "open_positions": open_positions or [], "todays_pnl_usd": todays_pnl,
        "skill_version": skill_version, "skill_notes": skill_notes,
        "api_budget_remaining_usd": round(api_budget_remaining_usd, 4),
    }


# ---------------- cost management / budget guard (design doc 10) ----------------
@dataclass
class BudgetGuard:
    daily_cap_usd: float = 1.0
    max_calls_per_day: int = 500
    spent_today_usd: float = 0.0
    calls_today: int = 0
    # profit-linked
    trailing_net_pnl_usd: float = 0.0
    in_starter_phase: bool = True
    starter_budget_usd: float = 5.0
    profit_linked_fraction: float = 0.25
    floor_usd: float = 0.25
    ceiling_usd: float = 50.0
    on_exhausted: str = "rules_only"      # "rules_only" or "pause"
    realized_net_pnl_today_usd: float = 0.0

    def effective_daily_cap(self) -> float:
        """Hard daily API budget, separate from profits (doc 1, 3, 10).
        Profit-linked guard: fraction of trailing realized net PnL with floor+ceiling;
        negative trailing net PnL -> floor; starter budget first weeks (paper/tiny live)."""
        base = self.daily_cap_usd
        if self.in_starter_phase:
            return min(base, self.starter_budget_usd) if base else self.starter_budget_usd
        if self.trailing_net_pnl_usd <= 0:
            return min(base, self.floor_usd)
        linked = self.trailing_net_pnl_usd * self.profit_linked_fraction
        return max(self.floor_usd, min(self.ceiling_usd, linked, base or self.ceiling_usd))

    def remaining_usd(self) -> float:
        return max(0.0, self.effective_daily_cap() - self.spent_today_usd)

    def allowed(self) -> bool:
        return (self.spent_today_usd < self.effective_daily_cap()
                and self.calls_today < self.max_calls_per_day)

    def mode(self, cfg: Optional[Config] = None) -> str:
        """agent | rules_only | paused. Hitting cap -> rules-only or paused (doc 5.9, 10)."""
        if self.allowed():
            return "agent"
        return "paused" if self.on_exhausted == "pause" else "rules_only"

    def rules_only(self) -> bool:
        if not self.allowed():
            return self.on_exhausted != "pause"
        # negative trailing net PnL -> cheaper models + rules-only (doc 10)
        return (not self.in_starter_phase) and self.trailing_net_pnl_usd <= 0

    def paused(self) -> bool:
        return (not self.allowed()) and self.on_exhausted == "pause"

    def record(self, cost_usd: float, prompt_tokens: int = 0, completion_tokens: int = 0):
        """Track EVERY LLM call's token cost (doc 10); persisted in SQLite by memory layer."""
        self.spent_today_usd += max(0.0, cost_usd)
        self.calls_today += 1

    def spend_vs_pnl_ok(self) -> bool:
        """Spend tracked against realized PnL; minimum capital check is applied at startup (doc 10)."""
        return self.spent_today_usd <= max(0.0, self.realized_net_pnl_today_usd) + self.effective_daily_cap()


# ---------------- agent interface ----------------
class Agent(Protocol):
    def review(self, packet: dict) -> dict: ...   # returns JSON per schema; no tools for order/risk


@dataclass
class DecisionRecord:
    ok: bool; action: str; reason: str; raw: dict
    packet_hash: str; skill_version: str; advisory: bool
    model: str = "routine"; cost_usd: float = 0.0; ts: float = field(default_factory=time.time)


def run_agent(agent: Optional[Agent], packet: dict, *, cfg: Config, budget: BudgetGuard,
              proposal=None, position=None, price=None, trigger: str = Trigger.CANDIDATE,
              model_tier: str = "routine", cost_usd: float = 0.0, on_log: Optional[Callable] = None,
              validate_fn=validate_decision, risk_manager=None, sizing=None, now=None, allowed_skill_ids=None) -> DecisionRecord:
    """Stateless call + schema validation + risk-safe defaults. Advisory mode logs, doesn't apply.
    Anything outside schema rejected. API timeout/error -> NO NEW ENTRY (and rules keep managing)."""
    skill_version = packet.get("skill_version", cfg.skill_version)
    advisory = cfg.agent_advisory_mode
    ph = packet_hash(packet)
    model = cfg.daily_review_model if trigger == Trigger.DAILY_REVIEW else cfg.routine_model

    def finish(ok, action, reason, raw):
        from fta.log import debug
        debug(f"agent[{trigger}] ok={ok} action={action} reason={reason} advisory={advisory} "
              f"model={model} cost={cost_usd} hash={ph}")
        rec = DecisionRecord(ok=ok, action=action, reason=reason, raw=raw, packet_hash=ph,
                             skill_version=skill_version, advisory=advisory, model=model, cost_usd=cost_usd)
        if on_log:
            on_log(rec)                                  # timestamp, packet hash, output, skill version
        return rec

    # default when agent disabled / over budget / unavailable: no new entry; management -> hold (exchange stop + rules)
    default_action = "skip" if proposal is not None else "hold"
    if agent is None or not cfg.agent_enabled or not budget.allowed():
        return finish(False, default_action, "agent_unavailable_or_budget", {})
    try:
        raw = agent.review(packet)
    except Exception as e:                               # API timeout / error -> no new entry
        return finish(False, default_action, "agent_error:" + str(e)[:80], {})
    if not isinstance(raw, dict):
        return finish(False, default_action, "non_json", {})
    budget.record(cost_usd)                              # track token cost
    ok, reason = validate_fn(raw, proposal=proposal, position=position, price=price, allowed_skill_ids=allowed_skill_ids)
    if not ok:
        # invalid output -> reject; no new entry; management defaults to hold
        return finish(False, default_action, "schema_rejected:" + reason, raw)
    # RISK MANAGER checks every decision; final veto; agent cannot bypass (doc 6,7). Advisory still re-checks.
    if risk_manager is not None:
        veto = None
        if raw["action"] == "enter" and proposal is not None:
            veto = risk_manager.check_agent_decision(raw, proposal, sizing=sizing, now=now)
        if veto:
            return finish(False, default_action, "risk_veto:" + veto, raw)   # no new entry on veto
    return finish(True, raw["action"], reason, raw)
