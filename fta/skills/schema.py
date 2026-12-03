"""Skill schema + strict validation (appended requirement 3).

A skill is ONE Markdown file with YAML front matter: skills/<id>/v<N>.md.
Adaptive layer (agent): which skill applies, conditions, bounded parameters,
playbook, guidance, proposed updates. FIXED layer (agent can never touch):
risk, sizing, stop-widening ban, leverage/margin, execution, kill switch,
budgets, config, bounds. `reduce_size_factor` can only REDUCE size (0..1).
Final size always computed by risk manager. No free-form code, no eval.
"""
from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

# closed condition DSL
OPS = {"==", "!=", ">", ">=", "<", "<=", "in", "not_in", "between", "is_true", "is_false"}
# closed action set
ACTIONS = {"propose_entry", "skip", "require_higher_score", "reduce_size_factor",
           "prefer_limit_entry", "tighten_trail", "exit_early"}
# statuses
STATUS = {"candidate", "shadow", "active", "retired"}
# authors
AUTHORS = {"human", "agent"}
# hard FIXED-LAYER fields a skill can NEVER set (risk/sizing/execution/budgets/config)
FIXED_LAYER_FIELDS = {
    "leverage", "margin_mode", "position_mode", "margin_per_trade", "total_capital",
    "risk_per_trade_pct", "ui_stop_pct", "max_stop_liq_fraction", "max_stop_distance",
    "daily_loss_limit_pct", "max_consecutive_losses", "max_positions", "max_same_side",
    "max_margin_fraction", "max_margin_in_use", "kill_switch", "stop_order_type",
    "stop_trigger", "order_type", "execution", "sizing", "risk", "budget",
    "daily_api_budget_usd", "max_llm_calls_per_day", "profit_linked_budget_fraction",
    "skill_bounds", "max_promotions_per_skill_per_day", "min_trades_for_skill_change",
    "skill_version_min_sample", "maint_margin_rate", "taker_fee", "maker_fee",
    "min_rr", "cost_multiple", "api_key_env", "api_secret_env",
}
MAX_GUIDANCE_LEN = 4000
ID_RE = re.compile(r"^[a-z0-9_]+$")


class SkillError(ValueError):
    pass


@dataclass(frozen=True)
class Condition:
    field: str
    op: str
    value: Any = None

    def validate(self):
        if not isinstance(self.field, str) or not self.field:
            raise SkillError("condition field must be a non-empty string")
        if self.op not in OPS:
            raise SkillError(f"unknown DSL op {self.op!r}; allowed {sorted(OPS)}")
        # no code injection: field/value are data only
        if self.op == "between" and not (isinstance(self.value, (list, tuple)) and len(self.value) == 2):
            raise SkillError("between needs [lo, hi]")
        if self.op in ("in", "not_in") and not isinstance(self.value, (list, tuple)):
            raise SkillError("in/not_in needs a list")


@dataclass(frozen=True)
class PlaybookRule:
    if_: List[Condition]
    then: str                       # action in ACTIONS
    value: Any = None               # e.g. reduce_size_factor in 0..1

    def validate(self):
        if self.then not in ACTIONS:
            raise SkillError(f"unknown action {self.then!r}; allowed {sorted(ACTIONS)}")
        if self.then == "reduce_size_factor":
            v = self.value
            if not isinstance(v, (int, float)) or not (0.0 <= v <= 1.0):
                raise SkillError("reduce_size_factor value must be 0..1 (can only REDUCE size, never increase)")
        for c in self.if_:
            c.validate()


@dataclass
class SkillMetrics:
    """Filled by CODE from SQLite; never set by the agent."""
    trades: int = 0
    expectancy_after_costs: float = 0.0
    max_drawdown: float = 0.0
    longest_losing_streak: int = 0
    avg_cost_usd: float = 0.0
    candidates_per_day: float = 0.0
    shadow_trades: int = 0
    shadow_expectancy_after_costs: float = 0.0


@dataclass
class Skill:
    id: str
    version: int
    status: str = "candidate"
    parent_version: Optional[int] = None
    created_at: str = ""
    author: str = "human"
    applies_when: List[Condition] = field(default_factory=list)
    playbook: List[PlaybookRule] = field(default_factory=list)
    parameters: Dict[str, float] = field(default_factory=dict)
    guidance: str = ""
    metrics: SkillMetrics = field(default_factory=SkillMetrics)
    changelog: str = ""
    timeframe: str = "1m"                       # per-timeframe skill (doc 9 + appended)
    content_hash: str = ""

    # ---------- validation ----------
    def validate(self, skill_bounds: Optional[Dict[str, tuple]] = None):
        if not ID_RE.match(self.id):
            raise SkillError(f"bad id {self.id!r}")
        if not isinstance(self.version, int) or self.version < 1:
            raise SkillError("version must be positive integer (monotonic)")
        if self.parent_version is not None and self.parent_version >= self.version:
            raise SkillError("parent_version must be < version")
        if self.status not in STATUS:
            raise SkillError(f"bad status {self.status!r}")
        if self.author not in AUTHORS:
            raise SkillError(f"bad author {self.author!r}")
        if len(self.guidance or "") > MAX_GUIDANCE_LEN:
            raise SkillError("guidance too long (data only, capped)")
        for c in self.applies_when:
            c.validate()
        for r in self.playbook:
            r.validate()
        # parameters: bounded numeric knobs; agent can NEVER touch fixed-layer; must be in skill_bounds
        for k, v in self.parameters.items():
            if k in FIXED_LAYER_FIELDS:
                raise SkillError(f"parameter {k!r} touches FIXED layer; forbidden")
            if not isinstance(v, (int, float)) or isinstance(v, bool):
                raise SkillError(f"parameter {k!r} must be numeric")
            if skill_bounds is not None:
                if k not in skill_bounds:
                    raise SkillError(f"parameter {k!r} not in skill_bounds; unknown knob rejected")
                lo, hi = skill_bounds[k]
                if not (lo <= v <= hi):
                    raise SkillError(f"parameter {k!r}={v} out of bounds [{lo},{hi}]")
        # metrics are code-filled; agent cannot set
        return True

    def compute_hash(self) -> str:
        payload = {
            "id": self.id, "version": self.version, "status": self.status,
            "applies_when": [(c.field, c.op, c.value) for c in self.applies_when],
            "playbook": [([(x.field, x.op, x.value) for x in r.if_], r.then, r.value) for r in self.playbook],
            "parameters": self.parameters, "guidance": self.guidance, "timeframe": self.timeframe,
        }
        return hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode()).hexdigest()


# ---------- agent patch (daily review output; strict JSON) ----------
@dataclass
class SkillPatch:
    """Strict JSON patch proposed by agent in daily review. No code. Unknown keys rejected."""
    skill_id: str
    kind: str                                   # new_version | retire
    parameters: Dict[str, float] = field(default_factory=dict)
    applies_when: Optional[List[dict]] = None
    playbook: Optional[List[dict]] = None
    guidance: Optional[str] = None
    changelog: str = ""

    ALLOWED_KEYS = {"skill_id", "kind", "parameters", "applies_when", "playbook", "guidance", "changelog"}

    @classmethod
    def from_dict(cls, d: dict, skill_bounds: Optional[Dict[str, tuple]] = None) -> "SkillPatch":
        if not isinstance(d, dict):
            raise SkillError("patch must be a JSON object")
        extra = set(d) - cls.ALLOWED_KEYS
        if extra:
            raise SkillError(f"unknown patch keys rejected: {sorted(extra)}")
        if d.get("kind") not in ("new_version", "retire"):
            raise SkillError("kind must be new_version|retire")
        if not isinstance(d.get("skill_id"), str) or not d["skill_id"]:
            raise SkillError("skill_id required")
        params = d.get("parameters", {})
        if not isinstance(params, dict):
            raise SkillError("parameters must be object")
        for k, v in params.items():
            if k in FIXED_LAYER_FIELDS:
                raise SkillError(f"cannot patch fixed-layer field {k!r}")
            if k not in (skill_bounds or {}):
                raise SkillError(f"parameter {k!r} not in skill_bounds")
            if not isinstance(v, (int, float)) or isinstance(v, bool):
                raise SkillError("parameter not numeric")
            lo, hi = (skill_bounds or {})[k]
            if not (lo <= v <= hi):
                raise SkillError(f"parameter {k!r}={v} out of bounds [{lo},{hi}]")
        aw = d.get("applies_when")
        pb = d.get("playbook")
        if aw is not None:
            if not isinstance(aw, list): raise SkillError("applies_when must be a list")
            for c in aw:
                if set(c) - {"field", "op", "value"} or c.get("op") not in OPS or not isinstance(c.get("field"), str):
                    raise SkillError(f"invalid condition rejected: {c}")
        if pb is not None:
            if not isinstance(pb, list): raise SkillError("playbook must be a list")
            for r in pb:
                if set(r) - {"if", "then", "value"} or r.get("then") not in ACTIONS:
                    raise SkillError(f"invalid playbook rule rejected: {r}")
                for x in (r.get("if") or []):
                    if set(x) - {"field", "op", "value"} or x.get("op") not in OPS or not isinstance(x.get("field"), str):
                        raise SkillError(f"invalid playbook condition rejected: {x}")
        return cls(skill_id=d["skill_id"], kind=d["kind"], parameters=params,
                   applies_when=aw, playbook=pb,
                   guidance=d.get("guidance"), changelog=d.get("changelog", ""))
