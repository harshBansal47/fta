"""Validates agent JSON (design doc 5.11, 6). ANYTHING outside the schema is rejected, never clamped.

The agent may skip or exit freely. It may enter only with parameters INSIDE the
rule engine's proposal: it cannot enlarge size, widen the stop, change leverage,
change target, or add keys. `stop_price` may only TIGHTEN. Unknown keys rejected.
On API timeout/error, the caller defaults to NO NEW ENTRY (see agent.py).
"""
from __future__ import annotations

import math

ACTIONS = {"enter", "skip", "hold", "tighten_stop", "exit"}
ALLOWED_KEYS = {"action", "side", "confidence", "reason", "stop_price", "target_price", "notes_for_log", "skill_id"}
SIDES = {"long", "short"}
# appended: agent picks a known skill inside shortlist; can never touch fixed layer
FIXED_LAYER_KEYS = {"leverage", "margin_mode", "position_mode", "margin_per_trade", "total_capital",
                    "risk_per_trade_pct", "ui_stop_pct", "max_stop_liq_fraction", "daily_loss_limit_pct",
                    "max_positions", "max_same_side", "max_margin_fraction", "kill_switch", "sizing",
                    "qty", "notional", "size", "risk", "stop_atr_mult", "target_atr_mult", "min_rr",
                    "daily_api_budget_usd", "max_llm_calls_per_day", "execution", "order_type"}


def _num(x) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)


def _tighter(side, new, old):
    return new > old if side == "long" else new < old


def _validate_enter(d: dict, proposal) -> tuple:
    if proposal is None:
        return False, "no_proposal"
    if d.get("side") != proposal.side:
        return False, "side_mismatch"
    sp = d.get("stop_price", proposal.stop)
    if sp != proposal.stop and not _tighter(proposal.side, sp, proposal.stop):
        return False, "stop_widened"
    # stop must stay on the correct side of entry (never widen past entry)
    if (proposal.side == "long" and sp >= proposal.entry) or (proposal.side == "short" and sp <= proposal.entry):
        return False, "stop_wrong_side"
    # cannot enlarge size / change leverage (no such keys allowed) / cannot change target
    if "target_price" in d and d["target_price"] != proposal.target:
        return False, "target_changed"
    return True, "ok"


def _validate_tighten_stop(d: dict, position, price) -> tuple:
    if not position or "stop_price" not in d:
        return False, "missing_stop"
    sp, s = d["stop_price"], position["side"]
    if not _tighter(s, sp, position["stop"]):
        return False, "stop_not_tighter"          # only ever tighten
    px = price if price is not None else position.get("price")
    if px is not None and ((s == "long" and sp >= px) or (s == "short" and sp <= px)):
        return False, "stop_beyond_price"
    return True, "ok"


def validate_decision(d: dict, proposal=None, position=None, price=None, allowed_skill_ids=None):
    """Returns (ok, reason).

    proposal: Candidate for 'enter'. position: dict(side, stop[, price]) for management.
    price: current price for tighten_stop wrong-side check.
    """
    if not isinstance(d, dict) or d.get("action") not in ACTIONS:
        return False, "bad_action"
    extra = set(d) - ALLOWED_KEYS
    if extra:
        return False, "forbidden_keys:" + ",".join(sorted(extra))     # e.g. no size/leverage overrides
    # any attempt to touch fixed-layer fields is rejected (even via unknown key naming)
    if (set(d) & FIXED_LAYER_KEYS):
        return False, "fixed_layer_forbidden:" + ",".join(sorted(set(d) & FIXED_LAYER_KEYS))
    a = d["action"]
    # appended: agent picks a known skill inside the shortlist; unknown skill rejected
    if "skill_id" in d:
        if not isinstance(d["skill_id"], str):
            return False, "bad_skill_id"
        if allowed_skill_ids is not None and d["skill_id"] not in allowed_skill_ids:
            return False, "skill_outside_shortlist:" + d["skill_id"]

    if "side" in d and d["side"] not in SIDES:
        return False, "bad_side"
    if "confidence" in d:
        c = d["confidence"]
        if not _num(c) or not (0.0 <= c <= 1.0):
            return False, "bad_confidence"
    if "reason" in d and not isinstance(d["reason"], str):
        return False, "bad_reason"
    if "notes_for_log" in d and not isinstance(d["notes_for_log"], str):
        return False, "bad_notes"
    for k in ("stop_price", "target_price"):
        if k in d and not _num(d[k]):
            return False, "bad_price:" + k

    if a == "enter":
        return _validate_enter(d, proposal)
    if a == "tighten_stop":
        return _validate_tighten_stop(d, position, price)
    if a in ("hold", "exit") and not position:
        return False, "no_position"
    return True, "ok"
