"""Structured AI trade proposal: strict schema + deterministic validation.

The AI analyst has NO order, sizing, leverage or risk authority. It proposes;
this module validates structure (schema, sides, expiry, basic sanity) and the
deterministic risk engine still has final veto. No silent fallback to rules.
"""
from __future__ import annotations

import math
import time
from dataclasses import dataclass, field
from typing import Optional

from fta.config import TIMEFRAMES, DEFAULT_MIN_NOTIONAL, DEFAULT_LOT_STEP, DEFAULT_TICK_SIZE
from fta.risk import Sizing, size_position, round_tick
from fta.rules import Candidate

DECISIONS = ("LONG", "SHORT", "NO_TRADE")
SETUP_TYPES = ("breakout", "trend_continuation", "pullback", "range", "reversal", "unclear", "other")
REQUIRED_KEYS = ("decision", "symbol", "timeframe", "setup_type", "entry", "stop", "target",
                 "confidence", "reasoning", "invalidations", "expiry")
ALLOWED_KEYS = set(REQUIRED_KEYS) | {"suggested_risk_pct"}


@dataclass
class AIProposal:
    decision: str
    symbol: str
    timeframe: str
    setup_type: str
    entry: float
    stop: float
    target: float
    confidence: float
    reasoning: str
    invalidations: list = field(default_factory=list)
    expiry: float = 0.0
    suggested_risk_pct: Optional[float] = None

    @property
    def side(self) -> Optional[str]:
        return "long" if self.decision == "LONG" else ("short" if self.decision == "SHORT" else None)


def _finite(x) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(float(x))


def validate_ai_proposal(raw: dict, snapshot: dict, cfg, *, now: Optional[float] = None) -> tuple:
    """Returns (ok, reason, AIProposal|None). Structural validation only; NOT a trading signal."""
    if not isinstance(raw, dict):
        return False, "non_object", None
    extra = set(raw) - ALLOWED_KEYS
    if extra:
        return False, "forbidden_keys:" + ",".join(sorted(extra)), None
    missing = [k for k in REQUIRED_KEYS if k not in raw]
    if missing:
        return False, "missing_keys:" + ",".join(sorted(missing)), None

    decision = raw["decision"]
    if decision not in DECISIONS:
        return False, "bad_decision", None
    symbol = str(raw["symbol"]).upper()
    if symbol != str(snapshot.get("symbol", "")).upper():
        return False, "symbol_mismatch", None
    tf = str(raw["timeframe"])
    if tf not in TIMEFRAMES:
        return False, "bad_timeframe", None
    setup = str(raw["setup_type"])
    if setup not in SETUP_TYPES:
        return False, "bad_setup_type", None
    conf = raw["confidence"]
    if not _finite(conf) or not (0.0 <= float(conf) <= 1.0):
        return False, "bad_confidence", None
    reasoning = str(raw["reasoning"])
    if not reasoning.strip() or len(reasoning) > 4000:
        return False, "bad_reasoning", None
    inv = raw["invalidations"]
    if not isinstance(inv, list) or len(inv) > 20 or any(not isinstance(x, str) for x in inv):
        return False, "bad_invalidations", None
    expiry = raw["expiry"]
    now_t = float(now if now is not None else time.time())
    if not _finite(expiry) or float(expiry) <= now_t:
        return False, "expired_or_bad_expiry", None
    if float(expiry) - now_t > float(getattr(cfg, "ai_proposal_ttl_s", 300.0)):
        return False, "expiry_too_far", None
    min_conf = float(getattr(cfg, "ai_min_confidence", 0.0))
    if float(conf) < min_conf:
        return False, "confidence_below_min", None

    p = AIProposal(
        decision=decision, symbol=symbol, timeframe=tf, setup_type=setup,
        entry=float(raw["entry"]), stop=float(raw["stop"]), target=float(raw["target"]),
        confidence=float(conf), reasoning=reasoning, invalidations=list(inv),
        expiry=float(expiry), suggested_risk_pct=raw.get("suggested_risk_pct"),
    )
    if p.suggested_risk_pct is not None:
        # AI may only SUGGEST equal-or-lower risk than the deterministic config.
        if (not _finite(p.suggested_risk_pct) or not (0.0 < float(p.suggested_risk_pct)
                                                      <= float(cfg.risk_per_trade_pct))):
            return False, "suggested_risk_out_of_bounds", p
    if decision == "NO_TRADE":
        return True, "no_trade", p
    for k in ("entry", "stop", "target"):
        v = getattr(p, k)
        if not _finite(v) or v <= 0:
            return False, "bad_" + k, p
    if p.side == "long":
        if not (p.stop < p.entry < p.target):
            return False, "wrong_side_long", p
    else:
        if not (p.stop > p.entry > p.target):
            return False, "wrong_side_short", p
    stop_frac = abs(p.entry - p.stop) / p.entry
    if stop_frac > float(cfg.ui_stop_pct) + 1e-12:
        return False, "stop_exceeds_ui_cap", p
    rr = (abs(p.target - p.entry)) / max(abs(p.entry - p.stop), 1e-12)
    if rr < float(cfg.min_rr):
        return False, "rr_too_low", p
    return True, "ok", p


def proposal_to_candidate(p: AIProposal, ctx, cfg, *, filters=None, risk_factor: float = 1.0) -> tuple:
    """Convert a validated proposal into the existing Candidate using deterministic sizing.

    Sizing/stop validation comes from risk.size_position; AI-chosen size/leverage are ignored.
    Returns (ok, reason, Candidate|None).
    """
    tick = filters.tick_size if filters is not None else DEFAULT_TICK_SIZE
    entry = round_tick(p.entry, tick) if tick else float(p.entry)
    stop = round_tick(p.stop, tick) if tick else float(p.stop)
    target = round_tick(p.target, tick) if tick else float(p.target)
    sizing = size_position(entry, stop, p.side, cfg,
                           min_notional=DEFAULT_MIN_NOTIONAL, step=DEFAULT_LOT_STEP,
                           tick=tick, filters=filters, risk_factor=risk_factor)
    if not isinstance(sizing, Sizing):
        return False, str(sizing), None
    # Deterministic post-conversion checks (same structural envelope as rules).
    if (p.side == "long" and not (stop < entry < target)) or (p.side == "short" and not (stop > entry > target)):
        return False, "rounding_broke_side", None
    cost = (cfg.taker_fee * 2 + float(getattr(ctx, "spread_pct", 0.0)) + cfg.slippage_pct
            + max(0.0, float(getattr(ctx, "funding_rate", 0.0)) * (1 if p.side == "long" else -1)))
    rr = (abs(target - entry) / entry - cost) / (abs(entry - stop) / entry + cost)
    if rr < cfg.min_rr:
        return False, "rr_too_low_after_cost", None
    cand = Candidate(p.symbol, p.side, entry, stop, target, sizing, round(rr, 3), round(cost, 6), round(p.confidence, 3))
    return True, "ok", cand
