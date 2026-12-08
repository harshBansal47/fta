"""Chronological shadow evaluation for the AI decision path.

The caller supplies frames/context for each completed candle in time order. This
module never looks ahead: it only consumes the sequence given to it, validates
AI proposals with the same validator as live, records both legacy and AI
decisions, and summarises agreement/missed opportunities/outcomes (after costs).
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from fta.ai_proposal import validate_ai_proposal
from fta.market_snapshot import build_market_snapshot
from fta.rules import evaluate


@dataclass
class ReplayEvent:
    ts: float
    symbol: str
    legacy: dict
    ai: dict
    snapshot_hash: str


def replay_compare(sequence, analyst, cfg, *, recorder=None, filters=None) -> list:
    """sequence: iterable of (ts, frames, ctx) in chronological order (no future data)."""
    events = []
    for ts, frames, ctx in sequence:
        symbol = str(getattr(ctx, "symbol", "BTCUSDT")).upper()
        snap = build_market_snapshot(symbol, frames, ctx, cfg)
        analysis = analyst.analyze(snap)
        ai = {"ok": False, "decision": "NO_TRADE", "reason": analysis.get("error") or "analyst_unavailable"}
        if analysis.get("ok"):
            ok, why, proposal = validate_ai_proposal(analysis.get("raw"), snap, cfg, now=ts)
            if ok and proposal is not None:
                ai = {"ok": True, "decision": proposal.decision, "side": proposal.side,
                      "setup_type": proposal.setup_type, "entry": proposal.entry,
                      "stop": proposal.stop, "target": proposal.target,
                      "confidence": proposal.confidence, "reasoning": proposal.reasoning}
            else:
                ai = {"ok": False, "decision": "REJECTED", "reason": why}
        # legacy evaluation needs a RiskState; use a permissive empty one (no veto in comparison)
        from fta.risk import RiskState
        legacy_res = evaluate(symbol, frames, ctx, RiskState(day_start_capital=cfg.total_capital),
                              cfg, filters=filters, rules_only=True)
        legacy = ({"action": "candidate", "side": legacy_res.side, "entry": legacy_res.entry}
                  if hasattr(legacy_res, "side") else {"action": "skip", "reason": str(legacy_res)})
        ev = ReplayEvent(float(ts), symbol, legacy, ai, snap["snapshot_hash"])
        events.append(ev)
        if recorder is not None:
            recorder.record("replay_event", ts=ev.ts, symbol=symbol,
                            snapshot_hash=ev.snapshot_hash, legacy=ev.legacy, ai=ev.ai)
    return events


def summarize(events: list, outcomes: Optional[list] = None) -> dict:
    """outcomes: optional list of {'pnl_net':x,'fees':f,'funding':g} in decision order."""
    n_legacy_cand = sum(1 for e in events if e.legacy.get("action") == "candidate")
    n_ai_trade = sum(1 for e in events if e.ai.get("decision") in ("LONG", "SHORT"))
    missed = sum(1 for e in events if e.legacy.get("action") == "skip"
                 and e.ai.get("decision") in ("LONG", "SHORT"))
    rejected = sum(1 for e in events if e.ai.get("decision") == "REJECTED")
    agreed = sum(1 for e in events
                 if ((e.legacy.get("action") == "candidate") ==
                     (e.ai.get("decision") in ("LONG", "SHORT"))))
    out = {"candles": len(events), "legacy_candidates": n_legacy_cand, "ai_trade_proposals": n_ai_trade,
           "ai_opportunities_missed_by_rules": missed, "ai_proposals_rejected": rejected,
           "decision_agreement": agreed}
    if outcomes:
        net = [float(o.get("pnl_net", 0.0)) - float(o.get("fees", 0.0)) - float(o.get("funding", 0.0))
               for o in outcomes]
        wins = [x for x in net if x > 0]
        out.update({"outcomes": len(net), "win_rate": round(len(wins) / len(net), 4) if net else 0.0,
                    "expectancy_after_costs": round(sum(net) / len(net), 6) if net else 0.0})
        curve = 0.0; peak = 0.0; mdd = 0.0
        for x in net:
            curve += x; peak = max(peak, curve); mdd = max(mdd, peak - curve)
        out["max_drawdown"] = round(mdd, 6)
    return out
