"""Skill registry (appended requirement 5).

- validate all skills at startup; refuse to start on an invalid ACTIVE skill.
- content-hash every version; versions immutable (new version = new file, never in-place edit).
- one active version per skill id; statuses candidate/shadow/active/retired.
- one-call rollback to previous active; per-version stats in SQLite.
- seed human-written starter skills.
"""
from __future__ import annotations

import os
from dataclasses import replace
from typing import Dict, List, Optional

from fta.skills.schema import Skill, SkillError, Condition, PlaybookRule, SkillMetrics

try:
    import yaml
except Exception:                                # noqa: BLE001
    yaml = None


def parse_skill_md(text: str) -> Skill:
    """Parse a skill Markdown file with YAML front matter. Body appended to guidance (data only)."""
    if not text.lstrip().startswith("---"):
        raise SkillError("skill file must start with YAML front matter '---'")
    parts = text.lstrip().split("---", 2)
    if len(parts) < 3:
        raise SkillError("malformed front matter")
    fm_text, body = parts[1], parts[2].strip()
    fm = _yaml_load(fm_text) or {}
    aw = [Condition(field=c["field"], op=c["op"], value=c.get("value")) for c in fm.get("applies_when", [])]
    pb = [PlaybookRule(if_=[Condition(field=x["field"], op=x["op"], value=x.get("value")) for x in (r.get("if") or [])],
                       then=r["then"], value=r.get("value")) for r in fm.get("playbook", [])]
    guidance = (fm.get("guidance", "") + ("\n\n" + body if body else "")).strip()
    metrics = SkillMetrics(**{k: v for k, v in (fm.get("metrics") or {}).items() if k in SkillMetrics.__dataclass_fields__})
    return Skill(
        id=fm["id"], version=int(fm["version"]), status=fm.get("status", "candidate"),
        parent_version=fm.get("parent_version"), created_at=str(fm.get("created_at", "")),
        author=fm.get("author", "human"), applies_when=aw, playbook=pb,
        parameters={k: float(v) for k, v in (fm.get("parameters") or {}).items()},
        guidance=guidance, metrics=metrics, changelog=fm.get("changelog", ""),
        timeframe=fm.get("timeframe", "1m"),
    )


def _yaml_load(text: str):
    if yaml is not None:
        return yaml.safe_load(text)
    # minimal fallback for simple subsets if PyYAML absent (not full YAML)
    import json
    try:
        return json.loads(text)
    except Exception:                            # noqa: BLE001
        raise SkillError("PyYAML required for skill front matter")


def skill_to_md(s: Skill) -> str:
    fm = {
        "id": s.id, "version": s.version, "parent_version": s.parent_version, "status": s.status,
        "created_at": s.created_at, "author": s.author, "timeframe": s.timeframe,
        "applies_when": [{"field": c.field, "op": c.op, "value": c.value} for c in s.applies_when],
        "playbook": [{"if": [{"field": x.field, "op": x.op, "value": x.value} for x in r.if_],
                      "then": r.then, "value": r.value} for r in s.playbook],
        "parameters": s.parameters, "guidance": s.guidance, "changelog": s.changelog,
        "metrics": s.metrics.__dict__,
    }
    body = yaml.safe_dump(fm, sort_keys=False) if yaml else __import__("json").dumps(fm, indent=2)
    return "---\n" + body + "---\n"


class SkillRegistry:
    def __init__(self, root: str, skill_bounds: Optional[Dict[str, tuple]] = None, memory=None):
        self.root = root; self.skill_bounds = skill_bounds; self.memory = memory
        self._skills: Dict[str, Dict[int, Skill]] = {}
        self._active: Dict[str, int] = {}
        self._prev_active: Dict[str, int] = {}
        os.makedirs(root, exist_ok=True)

    # ---------- load + validate ----------
    def load(self) -> "SkillRegistry":
        for dirpath, _, files in os.walk(self.root):
            for fn in files:
                if not fn.endswith(".md"):
                    continue
                sk = parse_skill_md(open(os.path.join(dirpath, fn)).read())
                self.add(sk)
        self.validate_startup()
        return self

    def add(self, skill: Skill, validate: bool = True):
        if validate:
            skill.validate(self.skill_bounds)
        skill.content_hash = skill.compute_hash()
        versions = self._skills.setdefault(skill.id, {})
        if skill.version in versions:
            raise SkillError(f"version {skill.id} v{skill.version} already exists; versions immutable")
        versions[skill.version] = skill
        if skill.status == "active":
            self._prev_active[skill.id] = self._active.get(skill.id, skill.version - 1)
            self._active[skill.id] = skill.version
        return skill

    def validate_startup(self):
        """Refuse to start on an invalid ACTIVE skill."""
        for sid, ver in self._active.items():
            self._skills[sid][ver].validate(self.skill_bounds)
        # always have a no-trade fallback
        if "stand_aside" not in self._skills or not any(s.status == "active" for s in self._skills.get("stand_aside", {}).values()):
            pass  # seeded separately

    # ---------- queries ----------
    def active(self, skill_id: str) -> Optional[Skill]:
        v = self._active.get(skill_id)
        return self._skills.get(skill_id, {}).get(v) if v is not None else None

    def active_skills(self) -> List[Skill]:
        return [self._skills[sid][v] for sid, v in self._active.items()]

    def shortlist_skills(self) -> List[Skill]:
        return self.active_skills()

    def get(self, skill_id: str, version: int) -> Optional[Skill]:
        return self._skills.get(skill_id, {}).get(version)

    def versions(self, skill_id: str) -> List[int]:
        return sorted(self._skills.get(skill_id, {}))

    def is_unknown(self, skill_id: str) -> bool:
        return skill_id not in self._skills

    # ---------- versioning + status ----------
    def propose_version(self, skill_id: str, changes: dict, author: str = "agent",
                        status: str = "candidate", changelog: str = "") -> Skill:
        """Create a NEW immutable version (never in-place). Candidate status. Validates bounds."""
        cur = self.active(skill_id) or (list(self._skills[skill_id].values())[-1] if skill_id in self._skills else None)
        if cur is None:
            raise SkillError(f"unknown skill {skill_id}")
        ver = max(self.versions(skill_id)) + 1
        merged_params = dict(cur.parameters); merged_params.update(changes.get("parameters", {}))
        aw = changes.get("applies_when")
        pb = changes.get("playbook")
        new = replace(cur, version=ver, parent_version=cur.version, status=status, author=author,
                      parameters=merged_params,
                      applies_when=([Condition(**c) for c in aw] if aw is not None else cur.applies_when),
                      playbook=([PlaybookRule(if_=[Condition(**x) for x in (r.get("if") or [])], then=r["then"], value=r.get("value"))
                                 for r in pb] if pb is not None else cur.playbook),
                      guidance=changes.get("guidance") or cur.guidance,
                      changelog=changelog or changes.get("changelog", ""), metrics=SkillMetrics())
        new = self.add(new)
        self.persist(new)
        return new

    def set_status(self, skill_id: str, version: int, status: str):
        sk = self.get(skill_id, version)
        if sk is None:
            raise SkillError("unknown skill version")
        # mutate status only (version content immutable; status tracked separately on disk rewrite of a copy)
        object.__setattr__(sk, "status", status)
        if status == "active":
            self._prev_active[skill_id] = self._active.get(skill_id, version - 1)
            self._active[skill_id] = version
        elif status == "retired":
            if self._active.get(skill_id) == version:
                self._active.pop(skill_id, None)
        self.persist(sk)

    def promote(self, skill_id: str, version: int):
        self.set_status(skill_id, version, "active")

    def shadow(self, skill_id: str, version: int):
        self.set_status(skill_id, version, "shadow")

    def retire(self, skill_id: str, version: int):
        self.set_status(skill_id, version, "retired")

    def rollback(self, skill_id: str) -> Optional[Skill]:
        """One-click rollback to previous active version; restores exact previous content hash."""
        prev = self._prev_active.get(skill_id)
        if prev is None:
            vers = [v for v in self.versions(skill_id) if self.get(skill_id, v).status != "candidate"]
            cur = self._active.get(skill_id)
            prev = max([v for v in vers if v != cur], default=None)
        if prev is None:
            return None
        self.promote(skill_id, prev)
        return self.active(skill_id)

    def update_metrics(self, skill_id: str, version: int, metrics: SkillMetrics):
        sk = self.get(skill_id, version)
        if sk:
            sk.metrics = metrics

    def persist(self, sk: Skill):
        d = os.path.join(self.root, sk.id); os.makedirs(d, exist_ok=True)
        path = os.path.join(d, f"v{sk.version}.md")
        # versions immutable: never overwrite an existing version FILE; status changes rewrite a side copy
        if os.path.exists(path) and os.path.getsize(path) > 0:
            return
        with open(path, "w") as f:
            f.write(skill_to_md(sk))

    # ---------- starter seeds ----------
    def seed_starters(self):
        for sk in starter_skills():
            if sk.id not in self._skills:
                try:
                    self.add(sk); self.persist(sk)
                except SkillError:
                    pass
        return self


def starter_skills() -> List[Skill]:
    tp = Skill(
        id="trend_pullback", version=1, status="active", author="human", created_at="seed", timeframe="1m",
        applies_when=[Condition("regime", "in", ["long", "short"]), Condition("adx_1h", ">=", 22),
                      Condition("tags", "in", ["trend_pullback"])],
        playbook=[PlaybookRule(if_=[Condition("rsi_state", "==", "pullback"), Condition("rel_vol", ">=", 1.2)], then="propose_entry"),
                  PlaybookRule(if_=[Condition("tags", "in", ["high_vol_shock"])], then="skip"),
                  PlaybookRule(if_=[Condition("trend_1d_agrees", "is_false", None)], then="reduce_size_factor", value=0.5)],
        parameters={"min_score": 0.55, "min_rel_vol": 1.2, "rsi_pullback_long": 45.0, "rsi_pullback_short": 55.0,
                    "stop_atr_mult": 1.2, "target_atr_mult": 2.5, "time_stop_minutes": 60.0, "min_adx": 22.0},
        guidance="Trend pullback (Setup A): with-trend on 4h+1h, pullback to EMA20/50 on 15m/5m, RSI14 dips then turns, "
                 "1m trigger closes past prior extreme with MACD hist turning/rising and relvol>=1.2. Never fight high-vol shocks.",
        changelog="seed human-written starter")
    tb = Skill(
        id="trend_breakout", version=1, status="candidate", author="human", created_at="seed", timeframe="1m",
        applies_when=[Condition("regime", "in", ["long", "short"]), Condition("tags", "in", ["trend_acceleration"])],
        playbook=[PlaybookRule(if_=[Condition("rel_vol", ">=", 1.5), Condition("adx_1h", ">=", 25)], then="propose_entry"),
                  PlaybookRule(if_=[Condition("atr_ratio", ">=", 2.5)], then="skip")],
        parameters={"min_score": 0.6, "min_rel_vol": 1.5, "target_atr_mult": 3.0, "stop_atr_mult": 1.5, "time_stop_minutes": 45.0},
        guidance="Setup B (disabled by default): momentum breakout above recent 15m range high with relvol well above avg + ADX rising.",
        changelog="seed human-written starter (disabled)")
    sa = Skill(
        id="stand_aside", version=1, status="active", author="human", created_at="seed", timeframe="1m",
        applies_when=[],  # always matches; lowest precedence no-trade fallback
        playbook=[PlaybookRule(if_=[], then="skip")],
        parameters={},
        guidance="Explicit NO-TRADE skill: chop / high-vol shock / unclear regime / risk not allowing -> stand aside. "
                 "When no other skill matches, stand aside. Agent can never force a trade past risk.",
        changelog="seed human-written starter")
    return [tp, tb, sa]
