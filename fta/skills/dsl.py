"""Closed condition DSL evaluator (no eval, no code, data only)."""
from __future__ import annotations

from typing import Any

from fta.skills.schema import Condition


def _get(situation: dict, field: str) -> Any:
    """Field access on situation dict; supports dotted paths; missing -> None. No code execution."""
    cur = situation
    for part in field.split("."):
        if isinstance(cur, dict) and part in cur:
            cur = cur[part]
        else:
            return None
    return cur


def eval_condition(c: Condition, situation: dict) -> bool:
    actual = _get(situation, c.field)
    op, v = c.op, c.value
    try:
        if op == "is_true":
            return actual is True or actual == 1 or actual == "true"
        if op == "is_false":
            return actual is False or actual in (0, None, "false", "")
        if op == "==":
            return actual == v
        if op == "!=":
            return actual != v
        if op == "in":
            if isinstance(actual, (list, tuple, set)):
                return any(a in v for a in actual)
            return actual in v
        if op == "not_in":
            if isinstance(actual, (list, tuple, set)):
                return not any(a in v for a in actual)
            return actual not in v
        if op == "between":
            return v[0] <= actual <= v[1]
        if actual is None:
            return False
        if op == ">":
            return actual > v
        if op == ">=":
            return actual >= v
        if op == "<":
            return actual < v
        if op == "<=":
            return actual <= v
    except (TypeError, ValueError, KeyError):
        return False
    return False


def eval_all(conditions, situation: dict) -> bool:
    return all(eval_condition(c, situation) for c in conditions)
