"""Skill selection (appended requirement 4).

1. code evaluates every ACTIVE skill's applies_when against the situation;
2. returns matching shortlist. If NONE match -> no agent call and no trade
   (stand_aside no-trade fallback);
3. agent picks ONE skill_id FROM the shortlist (unknown id rejected);
4. chosen skill's bounded parameters feed the rule engine for that candidate;
5. rule engine still computes stop/target/size; RISK MANAGER has final veto;
6. skill_id + version recorded on trade + agent call.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
from typing import List, Optional

from fta.config import Config
from fta.skills.dsl import eval_all
from fta.skills.registry import SkillRegistry
from fta.skills.schema import Skill, SkillError

STAND_ASIDE = "stand_aside"


@dataclass
class Selection:
    shortlist: List[Skill]
    chosen: Optional[Skill]
    no_trade: bool
    reason: str = ""


def shortlist(registry: SkillRegistry, situation: dict) -> List[Skill]:
    """Matching active skills. `stand_aside` no-trade fallback always present, lowest precedence."""
    sit = situation.to_dict() if hasattr(situation, "to_dict") else situation
    matches = [s for s in registry.active_skills()
               if s.id != STAND_ASIDE and eval_all(s.applies_when, sit)]
    return matches


def no_trade_default(registry: SkillRegistry) -> Optional[Skill]:
    return registry.active(STAND_ASIDE)


def select_skill(registry: SkillRegistry, situation, agent_choice: Optional[str] = None) -> Selection:
    sel = _select_skill(registry, situation, agent_choice)
    from fta.log import debug
    debug(f"skill select: shortlist={[s.id for s in sel.shortlist]} chosen="
          f"{sel.chosen.id if sel.chosen else None} no_trade={sel.no_trade} reason={sel.reason}")
    return sel


def _select_skill(registry: SkillRegistry, situation, agent_choice: Optional[str] = None) -> Selection:
    sit = situation.to_dict() if hasattr(situation, "to_dict") else situation
    matches = shortlist(registry, sit)

    if not matches:
        # no skill matches -> no agent call AND no trade; stand_aside no-trade fallback
        return Selection(shortlist=[], chosen=no_trade_default(registry), no_trade=True, reason="no_skill_matches")

    # agent called only on event; receives shortlist; must pick from it
    if agent_choice is None:
        # no agent (or agent unavailable) -> no NEW entry; pick nothing (stand_aside) conservatively
        return Selection(shortlist=matches, chosen=None, no_trade=True, reason="agent_not_called")
    ids = {s.id for s in matches}
    if agent_choice not in ids:
        # unknown skill / outside shortlist -> rejected; no new entry
        return Selection(shortlist=matches, chosen=None, no_trade=True, reason="skill_outside_shortlist:" + str(agent_choice))
    chosen = next(s for s in matches if s.id == agent_choice)
    return Selection(shortlist=matches, chosen=chosen, no_trade=False, reason="ok")


def apply_skill_params(cfg: Config, skill: Optional[Skill], extra_size_factor: float = 1.0) -> Config:
    """Apply chosen skill's bounded params to a derived config; CANNOT touch fixed layer; cannot widen size.
    Reduce-only size factor from skill + agent; final size still computed by risk manager."""
    if skill is None:
        return cfg
    mapping = cfg.skill_param_to_config
    kw = {}
    for k, v in skill.parameters.items():
        field_name = mapping.get(k)
        if field_name is None:
            continue                                  # unknown knob rejected (schema already validated)
        # never apply fixed-layer; only mapped rule knobs
        kw[field_name] = v
    if not kw:
        return cfg
    # construct a NEW validated config (frozen; cannot mutate fixed layer); re-validate consistency (item1)
    return cfg.__class__.from_dict({**cfg.to_dict(), **kw})


def skill_size_factor(skill: Optional[Skill], situation=None, registry=None) -> float:
    """Reduce-only size factor from skill playbook `reduce_size_factor` (0..1). Never increases size."""
    if skill is None:
        return 1.0
    factor = 1.0
    sit = situation.to_dict() if hasattr(situation, "to_dict") else (situation or {})
    for rule in skill.playbook:
        if rule.then == "reduce_size_factor" and eval_all(rule.if_, sit):
            v = rule.value if isinstance(rule.value, (int, float)) else 1.0
            factor = min(factor, max(0.0, min(1.0, v)))
    return factor


def agent_decision_skill_check(d: dict, selection: Selection) -> bool:
    """Agent decision must reference a known skill inside the shortlist; unknown rejected."""
    sid = d.get("skill_id")
    if sid is None:
        return True                                   # may omit; engine picks chosen
    if sid not in {s.id for s in selection.shortlist}:
        raise SkillError(f"skill_id {sid!r} not in shortlist")
    return True
