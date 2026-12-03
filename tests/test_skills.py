"""Skill layer (appended requirements 2-6 + 8)."""
import pytest

from fta.config import Config
from fta.skills.schema import Skill, SkillError, SkillPatch, Condition, PlaybookRule, SkillMetrics, FIXED_LAYER_FIELDS
from fta.skills.dsl import eval_condition, eval_all
from fta.skills.registry import SkillRegistry, starter_skills, parse_skill_md, skill_to_md
from fta.skills.selector import shortlist, select_skill, apply_skill_params, skill_size_factor
from fta.skills import review
from fta.decision import validate_decision
from fta.memory import Memory
from fta.rules import Candidate
from fta.risk import size_position

cfg = Config()
BOUNDS = cfg.skill_bounds


def _reg():
    r = SkillRegistry("/tmp/opencode/skills_test", skill_bounds=BOUNDS)
    return r.seed_starters()


# ---------- schema ----------
def test_schema_validation():
    good = starter_skills()[0]; good.validate(BOUNDS)
    with pytest.raises(SkillError): Skill(id="Bad ID", version=1).validate()
    with pytest.raises(SkillError): Skill(id="x", version=0).validate()
    with pytest.raises(SkillError): Skill(id="x", version=1, status="weird").validate()
    with pytest.raises(SkillError): Skill(id="x", version=1, parent_version=5).validate()
    with pytest.raises(SkillError): Condition("a", "EVAL", 1).validate()
    with pytest.raises(SkillError): PlaybookRule(if_=[], then="nuke").validate()
    with pytest.raises(SkillError): PlaybookRule(if_=[], then="reduce_size_factor", value=1.5).validate()  # can't increase
    PlaybookRule(if_=[], then="reduce_size_factor", value=0.5).validate()


def test_unknown_op_and_no_eval():
    assert not eval_condition(Condition("x", "==", 1), {"x": 2})
    # field can't be code
    assert not eval_condition(Condition("__import__('os').system('x')", "==", 1), {})
    with pytest.raises(SkillError):
        Condition("x", "exec", "1").validate()


def test_dsl_ops():
    sit = {"regime": "long", "adx_1h": 25, "tags": ["trend_pullback", "trend_long"], "trend_1d_agrees": True}
    assert eval_condition(Condition("regime", "in", ["long", "short"]), sit)
    assert eval_condition(Condition("adx_1h", ">=", 22), sit)
    assert eval_condition(Condition("adx_1h", "between", [20, 30]), sit)
    assert eval_condition(Condition("tags", "in", ["trend_pullback"]), sit)
    assert eval_condition(Condition("trend_1d_agrees", "is_true", None), sit)
    assert eval_condition(Condition("trend_1d_agrees", "is_false", None), {"trend_1d_agrees": False})
    assert not eval_condition(Condition("adx_1h", "<", 20), sit)


# ---------- bounds + fixed layer ----------
def test_param_bounds_and_fixed_layer():
    s = starter_skills()[0]
    s.parameters["leverage"] = 50
    with pytest.raises(SkillError): s.validate(BOUNDS)
    s2 = starter_skills()[0]; s2.parameters["min_score"] = 999
    with pytest.raises(SkillError): s2.validate(BOUNDS)
    s3 = starter_skills()[0]; s3.parameters["unknown_knob"] = 1
    with pytest.raises(SkillError): s3.validate(BOUNDS)
    assert "leverage" in FIXED_LAYER_FIELDS and "risk_per_trade_pct" in FIXED_LAYER_FIELDS


def test_agent_cannot_set_metrics():
    s = starter_skills()[0]; s.metrics.trades = 99999
    # metrics are code-filled; schema doesn't read agent metrics from patch; patch has no metrics key
    with pytest.raises(SkillError):
        SkillPatch.from_dict({"skill_id": "trend_pullback", "kind": "new_version", "metrics": {"trades": 999}}, skill_bounds=BOUNDS)


# ---------- markdown round trip ----------
def test_markdown_frontmatter_roundtrip():
    s = starter_skills()[0]
    md = skill_to_md(s)
    assert md.startswith("---") and "applies_when" in md
    s2 = parse_skill_md(md)
    assert s2.id == s.id and s2.version == s.version and s2.parameters == s.parameters
    assert s2.compute_hash() == s.compute_hash()


# ---------- registry ----------
def test_registry_immutable_versions_active_rollback(tmp_path):
    r = SkillRegistry(str(tmp_path), skill_bounds=BOUNDS).seed_starters()
    v1 = r.active("trend_pullback"); h1 = v1.content_hash
    with pytest.raises(SkillError):
        r.add(Skill(id="trend_pullback", version=1, status="active"))     # immutable
    cand = r.propose_version("trend_pullback", {"parameters": {"min_score": 0.6}}, author="agent", status="candidate", changelog="x")
    assert cand.version == 2 and cand.parent_version == 1
    r.promote("trend_pullback", 2)
    assert r.active("trend_pullback").version == 2
    rev = r.rollback("trend_pullback")
    assert rev.version == 1 and rev.content_hash == h1                    # rollback restores exact previous hash
    assert r.active("trend_pullback").version == 1


def test_seed_starters():
    ids = {s.id for s in starter_skills()}
    assert {"trend_pullback", "trend_breakout", "stand_aside"} <= ids
    sa = next(s for s in starter_skills() if s.id == "stand_aside"); assert sa.status == "active"
    tb = next(s for s in starter_skills() if s.id == "trend_breakout"); assert tb.status == "candidate"  # disabled


def test_validate_startup_refuses_invalid_active(tmp_path):
    r = SkillRegistry(str(tmp_path), skill_bounds=BOUNDS)
    r.add(Skill(id="bad", version=1, status="active", parameters={"min_score": 999}), validate=False)
    with pytest.raises(SkillError):
        r.validate_startup()


# ---------- selector ----------
def test_shortlist_no_match_no_trade():
    r = _reg()
    sit = {"regime": None, "adx_1h": 5, "tags": ["range_chop"]}
    sel = select_skill(r, sit, agent_choice="trend_pullback")
    assert sel.no_trade and sel.reason == "no_skill_matches"
    assert sel.chosen.id == "stand_aside"                                # no-trade fallback


def test_agent_picks_from_shortlist_unknown_rejected():
    r = _reg()
    sit = {"regime": "long", "adx_1h": 30, "tags": ["trend_pullback", "trend_long"]}
    sl = shortlist(r, sit)
    assert any(s.id == "trend_pullback" for s in sl)
    ok = select_skill(r, sit, agent_choice="trend_pullback")
    assert ok.chosen.id == "trend_pullback" and not ok.no_trade
    bad = select_skill(r, sit, agent_choice="nonexistent_skill")
    assert bad.no_trade and "outside_shortlist" in bad.reason
    # no agent -> no new entry
    none = select_skill(r, sit, agent_choice=None)
    assert none.no_trade


def test_apply_params_bounded_cannot_touch_fixed_and_consistent():
    r = _reg(); sk = r.active("trend_pullback")
    d = apply_skill_params(cfg, sk)
    assert d.target_atr_mult == sk.parameters["target_atr_mult"]
    assert d.risk_per_trade_pct == cfg.risk_per_trade_pct and d.leverage == 20   # fixed untouched
    assert d.margin_per_trade == cfg.margin_per_trade and d.ui_stop_pct == cfg.ui_stop_pct
    d.validate_consistency()                                             # item1 re-validate


def test_reduce_size_factor_only_reduces():
    sk = starter_skills()[0]
    sit = {"trend_1d_agrees": False}
    f = skill_size_factor(sk, sit)
    assert 0.0 <= f <= 1.0 and f == 0.5
    assert skill_size_factor(sk, {"trend_1d_agrees": True}) == 1.0
    # a skill can never increase size
    assert skill_size_factor(None, sit) == 1.0


# ---------- decision schema + skill ----------
def _cand():
    return Candidate("BTCUSDT", "long", 100.0, 99.7, 100.6, size_position(100.0, 99.7, "long", cfg), 2.0, 0.001, 0.7)


def test_decision_schema_skill_id_and_fixed_layer():
    c = _cand(); ids = {"trend_pullback"}
    assert validate_decision({"action": "enter", "side": "long", "skill_id": "trend_pullback"}, proposal=c, allowed_skill_ids=ids)[0]
    assert not validate_decision({"action": "enter", "side": "long", "skill_id": "nope"}, proposal=c, allowed_skill_ids=ids)[0]
    assert not validate_decision({"action": "enter", "side": "long", "leverage": 50}, proposal=c)[0]
    assert not validate_decision({"action": "enter", "side": "long", "risk_per_trade_pct": 0.9}, proposal=c)[0]
    assert not validate_decision({"action": "enter", "side": "long", "qty": 999}, proposal=c)[0]


# ---------- daily review gates (6) ----------
class FakeAgent:
    def __init__(self, out): self.out = out
    def review(self, p): return self.out


def test_review_gates_samples_bounds_changelog_and_no_code():
    r = _reg()
    patch_ok = {"skill_id": "trend_pullback", "kind": "new_version", "parameters": {"min_score": 0.6}, "changelog": "x"}
    # too few samples
    g = review.check_gates(review.SkillPatch.from_dict(patch_ok, skill_bounds=BOUNDS), r, cfg,
                           supporting_trades=5, backtest_fn=lambda s: SkillMetrics(trades=100, expectancy_after_costs=1.0, max_drawdown=0.01))
    assert not g["ok"] and any("too_few_samples" in x for x in g["reasons"])
    # out-of-bounds parameter rejected at patch parse
    with pytest.raises(SkillError):
        review.SkillPatch.from_dict({"skill_id": "trend_pullback", "kind": "new_version", "parameters": {"min_score": 9}, "changelog": "x"}, skill_bounds=BOUNDS)
    # fixed-layer rejected
    with pytest.raises(SkillError):
        review.SkillPatch.from_dict({"skill_id": "trend_pullback", "kind": "new_version", "parameters": {"leverage": 50}, "changelog": "x"}, skill_bounds=BOUNDS)
    # unknown patch key rejected
    with pytest.raises(SkillError):
        review.SkillPatch.from_dict({"skill_id": "t", "kind": "new_version", "evil": 1}, skill_bounds=BOUNDS)
    # no code
    with pytest.raises(SkillError):
        review.SkillPatch.from_dict({"skill_id": "t", "kind": "new_version", "parameters": {"min_score": "exec"}, "changelog": "x"}, skill_bounds=BOUNDS)
    # changelog required
    g2 = review.check_gates(review.SkillPatch.from_dict({"skill_id": "trend_pullback", "kind": "new_version", "parameters": {"min_score": 0.6}}, skill_bounds=BOUNDS),
                            r, cfg, supporting_trades=100, backtest_fn=lambda s: SkillMetrics(trades=100, expectancy_after_costs=1.0))
    assert any("changelog" in x for x in g2["reasons"])


def test_review_gate_backtest_must_not_worsen():
    r = _reg()
    cur = r.active("trend_pullback"); cur.metrics = SkillMetrics(trades=100, expectancy_after_costs=1.0, max_drawdown=0.05, longest_losing_streak=2)
    patch = review.SkillPatch.from_dict({"skill_id": "trend_pullback", "kind": "new_version", "parameters": {"min_score": 0.6}, "changelog": "x"}, skill_bounds=BOUNDS)
    # candidate worse than current -> rejected
    g = review.check_gates(patch, r, cfg, supporting_trades=100, backtest_fn=lambda s: SkillMetrics(trades=100, expectancy_after_costs=0.1, max_drawdown=0.05, longest_losing_streak=2))
    assert not g["ok"] and any("not_better" in x or "positive" in x for x in g["reasons"])
    # not positive after costs -> rejected
    g2 = review.check_gates(patch, r, cfg, supporting_trades=100, backtest_fn=lambda s: SkillMetrics(trades=100, expectancy_after_costs=-1.0, max_drawdown=0.05, longest_losing_streak=2))
    assert not g2["ok"] and any("not_positive" in x for x in g2["reasons"])
    # no backtest provided -> rejected
    g3 = review.check_gates(patch, r, cfg, supporting_trades=100, backtest_fn=None)
    assert not g3["ok"]


def test_min_sample_agent_cannot_lower_and_daily_only_budget():
    assert review.apply_daily_review(FakeAgent({}), _reg(), cfg, review.ReviewInput("d", {}, [], [], 0), budget_ok=False)["ok"] is False
    # min sample uses max(cfg...,30); agent can't lower
    r = _reg(); patch = review.SkillPatch.from_dict({"skill_id": "trend_pullback", "kind": "new_version", "parameters": {}, "changelog": "x"}, skill_bounds=BOUNDS)
    g = review.check_gates(patch, r, Config(skill_version_min_sample=1, min_trades_for_skill_change=1), supporting_trades=5,
                           backtest_fn=lambda s: SkillMetrics(trades=100, expectancy_after_costs=1.0, max_drawdown=0.0, longest_losing_streak=0))
    assert not g["ok"] and any("too_few_samples" in x for x in g["reasons"])


def test_shadow_then_promote_human_or_flag_and_rate_limit():
    r = _reg(); cand = r.propose_version("trend_pullback", {"parameters": {"min_score": 0.6}}, status="candidate", changelog="x")
    cand.metrics.shadow_trades = 100; cand.metrics.shadow_expectancy_after_costs = 1.0
    # shadow required + human OR automatic
    assert not review.promote_if_ready(r, cand, cfg, shadow_ok=False, human_confirmed=True)
    assert not review.promote_if_ready(r, cand, cfg, shadow_ok=True, human_confirmed=False)   # no auto flag
    assert review.promote_if_ready(r, cand, Config(automatic_skill_promotion=True), shadow_ok=True, human_confirmed=False)
    # rate limit 1/skill/day
    assert not review.promote_if_ready(r, cand, cfg, shadow_ok=True, human_confirmed=True, promotions_today=99)


def test_auto_rollback_on_floor_and_streak():
    r = _reg(); cur = r.active("trend_pullback")
    r.promote("trend_pullback", cur.version)
    # last-N window with bad expectancy
    window = [{"pnl_usd": -1.0} for _ in range(cfg.skill_auto_rollback_window)]
    # rollback to previous needs a previous version; create v2 active then rollback
    r.propose_version("trend_pullback", {"parameters": {"min_score": 0.6}}, status="active", changelog="x")
    alerts = []
    ok = review.maybe_auto_rollback(r, "trend_pullback", window, cfg, alert=alerts.append)
    assert ok and alerts


# ---------- every trade + llm call stores skill id + version ----------
def test_skill_recorded_on_trade_and_llm(tmp_path):
    m = Memory(str(tmp_path / "t.db"))
    m.record_trade(ts_open=1, ts_close=2, symbol="BTC", side="long", entry=100, exit=101, qty=1, notional=100, margin=5,
                   stop=99.7, target=100.6, pnl_usd=0.5, fees=0.1, funding=0.0, slippage=0.01, reason="target",
                   skill_version="3", skill_id="trend_pullback", situation_tags=["trend_pullback"], packet_hash="h", cost_usd=0.01)
    m.record_llm_call(ts=1, trigger="candidate", model="m", packet_hash="h", prompt_tokens=1, completion_tokens=1,
                      cost_usd=0.01, action="enter", output={}, skill_version="3", skill_id="trend_pullback", situation_tags=["trend_pullback"])
    stats = m.skill_stats("trend_pullback", version=3)
    assert stats["trades"] == 1
    row = m.db.execute("SELECT skill_id, skill_version FROM llm_calls").fetchone()
    assert row[0] == "trend_pullback" and row[1] == "3"
