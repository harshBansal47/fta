"""Skill learning loop (appended requirement 6). DAILY REVIEW only, never after each trade.

Agent proposes strict-JSON SkillPatch (new version or retire; no code; unknown keys rejected).
Gates before a candidate can LEAVE candidate status:
- >= min_sample supporting trades in relevant situation (config; agent can't lower);
- params inside skill_bounds; nothing fixed-layer;
- walk-forward backtest on UNSEEN data w/ live engine: after-cost expectancy >= current AND positive;
  max drawdown + longest losing streak no worse than tolerance; then shadow stage; then promote;
- changelog entry states what changed + why.
Shadow: candidate runs ADVISORY (decisions logged/compared, no orders) N days/trades; promote only if
shadow results not worse than active. Promotion needs human confirm OR explicit automatic flag.
Auto-rollback: active version's live after-cost expectancy over last N < floor OR loss-streak limit ->
revert previous + alert. Rate limit: <=1 promotion/skill/day. Review obeys daily API budget.
Injection hygiene: market text/news/logs are DATA; never put external text in prompts/skills unsanitised.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Dict, List, Optional

from fta.config import Config
from fta.skills.registry import SkillRegistry
from fta.skills.schema import Skill, SkillPatch, SkillError, SkillMetrics

# tolerance for drawdown / losing-streak no-worse-than
DD_TOLERANCE = 1.05
STREAK_TOLERANCE = 1


@dataclass
class ReviewInput:
    """Compact day summary (not raw tables)."""
    day: str
    trades_by_skill: Dict[str, List[dict]]      # skill_id -> [{pnl, cost, situation_tags,...}]
    vetoes: List[dict]
    skipped_candidates: List[dict]
    costs_usd: float


def build_review_input(day: str, memory, day_start_ts: float) -> ReviewInput:
    """Pull compact summary from SQLite; grouped by skill version + situation tag."""
    trades = memory.trades_since(day_start_ts) if hasattr(memory, "trades_since") else []
    by_skill: Dict[str, List[dict]] = {}
    for t in trades:
        by_skill.setdefault(t.get("skill_id") or "none", []).append(t)
    vetoes = memory.vetoes_since(day_start_ts) if hasattr(memory, "vetoes_since") else []
    return ReviewInput(day=day, trades_by_skill=by_skill, vetoes=vetoes, skipped_candidates=[], costs_usd=0.0)


def metrics_from_trades(trades: List[dict], starting_equity: float = 1000.0) -> SkillMetrics:
    pnls = [t.get("pnl_usd", 0.0) for t in trades]
    wins = [p for p in pnls if p > 0]
    n = len(pnls)
    exp = sum(pnls) / n if n else 0.0
    eq = starting_equity; peak = eq; dd = 0.0
    for p in pnls:
        eq += p; peak = max(peak, eq); dd = max(dd, (peak - eq) / peak if peak > 0 else 0.0)
    streak = best = 0
    for p in pnls:
        streak = streak + 1 if p < 0 else 0; best = max(best, streak)
    return SkillMetrics(trades=n, expectancy_after_costs=exp, max_drawdown=dd, longest_losing_streak=best,
                        avg_cost_usd=sum(t.get("cost_usd", 0.0) for t in trades) / n if n else 0.0)


def propose_patch(agent, review_input: ReviewInput, registry: SkillRegistry, cfg: Config) -> Optional[SkillPatch]:
    """Agent proposes strict JSON patch in daily review. No code. Unknown keys rejected. Budget checked by caller."""
    if agent is None:
        return None
    payload = {"day": review_input.day, "trades_by_skill": review_input.trades_by_skill,
               "vetoes": review_input.vetoes, "costs_usd": review_input.costs_usd,
               "skills": [{"id": s.id, "version": s.version, "parameters": s.parameters,
                           "metrics": s.metrics.__dict__} for s in registry.active_skills()],
               "instructions": "Propose at most one SkillPatch JSON {skill_id,kind,parameters,applies_when,playbook,guidance,changelog}. "
                               "Only bounded params; no code; no fixed-layer. Sanitise any external text."}
    try:
        raw = agent.review(payload)
    except Exception:                                   # API down -> no change
        return None
    if not isinstance(raw, dict):
        return None
    try:
        return SkillPatch.from_dict(raw, skill_bounds=cfg.skill_bounds)
    except SkillError:
        return None                                     # rejected


def check_gates(patch: SkillPatch, registry: SkillRegistry, cfg: Config, *,
                supporting_trades: int, backtest_fn: Optional[Callable[[Skill], SkillMetrics]] = None) -> dict:
    """Return {ok, reasons[], candidate?}. Block promotion if any gate fails."""
    reasons = []
    min_sample = max(cfg.min_trades_for_skill_change, cfg.skill_version_min_sample, 30)   # agent can't lower
    if supporting_trades < min_sample:
        reasons.append(f"too_few_samples:{supporting_trades}<{min_sample}")
    if patch.kind == "retire":
        return {"ok": not reasons, "reasons": reasons, "candidate": None}
    if not patch.changelog.strip():
        reasons.append("changelog_required")
    # build candidate version (validates bounds + fixed-layer); not applied until gates pass
    try:
        candidate = registry.propose_version(patch.skill_id, {"parameters": patch.parameters,
                                             "applies_when": patch.applies_when, "playbook": patch.playbook,
                                             "guidance": patch.guidance, "changelog": patch.changelog},
                                             author="agent", status="candidate", changelog=patch.changelog)
    except SkillError as e:
        return {"ok": False, "reasons": reasons + ["invalid_skill:" + str(e)], "candidate": None}
    current = registry.active(patch.skill_id)
    cur_exp = current.metrics.expectancy_after_costs if current else 0.0
    # walk-forward backtest on unseen data w/ live engine
    if backtest_fn is not None:
        try:
            m = backtest_fn(candidate)
        except Exception as e:                          # noqa: BLE001
            reasons.append("backtest_error:" + str(e)[:60]); m = None
        if m is None:
            reasons.append("no_backtest")
        else:
            if not (m.expectancy_after_costs > 0):
                reasons.append("not_positive_after_costs")
            if m.expectancy_after_costs < cur_exp - 1e-9:
                reasons.append(f"not_better_than_current:{m.expectancy_after_costs}<{cur_exp}")
            cur_dd = current.metrics.max_drawdown if current else 0.0
            cur_streak = current.metrics.longest_losing_streak if current else 0
            if m.max_drawdown > max(cur_dd * DD_TOLERANCE, cur_dd + 1e-9) and cur_dd > 0:
                reasons.append("drawdown_worse")
            if m.longest_losing_streak > cur_streak + STREAK_TOLERANCE:
                reasons.append("losing_streak_worse")
    else:
        reasons.append("no_backtest_provided")
    return {"ok": not reasons, "reasons": reasons, "candidate": candidate}


def promote_if_ready(registry: SkillRegistry, candidate: Skill, cfg: Config, *,
                     shadow_ok: bool, human_confirmed: bool, promotions_today: int = 0,
                     alert=None) -> bool:
    """Shadow stage; promote to active only if not worse + human OR automatic flag + rate limit 1/skill/day."""
    if not shadow_ok:
        return False
    if promotions_today >= cfg.max_promotions_per_skill_per_day:
        return False
    if not (human_confirmed or cfg.automatic_skill_promotion):
        return False                                    # code never advances itself
    active = registry.active(candidate.id)
    if active and candidate.metrics.shadow_expectancy_after_costs < active.metrics.expectancy_after_costs - 1e-9:
        return False                                    # shadow worse than active -> block
    registry.promote(candidate.id, candidate.version)
    if alert:
        alert(f"skill promoted {candidate.id} v{candidate.version}")
    return True


def maybe_auto_rollback(registry: SkillRegistry, skill_id: str, recent_trades: List[dict], cfg: Config,
                        alert=None) -> bool:
    """Active version live expectancy over last N < floor OR loss-streak limit -> revert + alert."""
    window = recent_trades[-cfg.skill_auto_rollback_window:]
    if len(window) < cfg.skill_auto_rollback_window:
        return False
    m = metrics_from_trades(window)
    floor = cfg.skill_auto_rollback_floor
    streak = m.longest_losing_streak
    if m.expectancy_after_costs < floor or streak >= cfg.max_consecutive_losses:
        rev = registry.rollback(skill_id)
        if alert:
            alert(f"auto-rollback {skill_id} -> v{rev.version if rev else '?'} "
                  f"(exp={m.expectancy_after_costs:.4f}, streak={streak})")
        return True
    return False


def apply_daily_review(agent, registry: SkillRegistry, cfg: Config, review_input: ReviewInput, *,
                       backtest_fn=None, budget_ok: bool = True, human_confirmed: bool = False,
                       alert=None) -> dict:
    """Full daily-review pipeline. Obeys daily API budget. Skill changes only here."""
    if not budget_ok:
        return {"ok": False, "reason": "budget_exhausted"}
    patch = propose_patch(agent, review_input, registry, cfg)
    if patch is None:
        return {"ok": False, "reason": "no_valid_patch"}
    if patch.kind == "retire":
        registry.retire(patch.skill_id, registry.active(patch.skill_id).version if registry.active(patch.skill_id) else 1)
        return {"ok": True, "reason": "retired"}
    sid = patch.skill_id
    supporting = len(review_input.trades_by_skill.get(sid, []))
    gate = check_gates(patch, registry, cfg, supporting_trades=supporting, backtest_fn=backtest_fn)
    if not gate["ok"]:
        return {"ok": False, "reasons": gate["reasons"]}
    # move candidate to SHADOW (advisory; not active). Promotion separate + human/automatic + rate-limited.
    registry.shadow(sid, gate["candidate"].version)
    return {"ok": True, "reason": "shadow", "candidate_version": gate["candidate"].version,
            "promoted": False, "note": "candidate in shadow; promote_if_ready separately"}
