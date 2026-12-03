"""Item 1: reward-to-risk consistency + startup self-check + default produces a candidate."""
import sys, os
sys.path.insert(0, os.path.dirname(__file__))

import pytest
from dataclasses import replace

from fta.config import Config, ConfigError
from fta.rules import evaluate, Candidate
from fta.risk import RiskState
from test_safety_core import _flat_frames, _ctx

cfg = Config()


def test_default_config_is_consistent():
    cfg.validate_consistency()
    # appended example consistency: target >= min_rr * stop; target >= cost move
    assert cfg.target_atr_mult >= cfg.min_rr * cfg.stop_atr_mult
    assert cfg.target_atr_mult >= cfg.cost_move_atr_mult


def test_old_inconsistent_defaults_now_rejected():
    # the ORIGINAL inconsistent combination (stop 1.5x, target 2.0x, min_rr 1.5) must be refused
    with pytest.raises(ConfigError):
        Config(stop_atr_mult=1.5, target_atr_mult=2.0, min_rr=1.5)


def test_deliberately_inconsistent_rejected_at_load(tmp_path):
    import json
    p = tmp_path / "cfg.json"
    p.write_text(json.dumps({"stop_atr_mult": 1.5, "target_atr_mult": 2.0, "min_rr": 1.5}))
    with pytest.raises(ConfigError):
        Config.from_file(str(p))
    # also clear error message
    try:
        Config(stop_atr_mult=1.5, target_atr_mult=2.0, min_rr=1.5)
    except ConfigError as e:
        assert "reward-to-risk" in str(e) or "no candidate" in str(e).lower()


def test_default_config_produces_passing_candidate_on_synthetic_trending():
    """Appended item 1: default config CAN produce >=1 passing candidate on synthetic trending data."""
    f = _flat_frames("long")
    f["5m"] = replace(f["5m"], atr=0.35, swing_low=99.7)
    ctx = _ctx(); ctx.spread_pct = 0.00001
    c = evaluate("BTCUSDT", f, ctx, RiskState(), Config())     # DEFAULT config
    assert isinstance(c, Candidate), c
    assert c.rr >= cfg.min_rr and c.stop < c.entry < c.target


def test_short_also_possible_default():
    f = _flat_frames("short"); ctx = _ctx(); ctx.spread_pct = 0.00001
    # not asserting short passes; just that engine evaluates short without error
    r = evaluate("BTCUSDT", f, ctx, RiskState(), Config())
    assert r is not None
