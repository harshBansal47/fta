import pytest
from fta.config import Config
from fta.risk import size_position, liquidation_price, can_open, RiskState, Sizing
from fta.decision import validate_decision
from fta.execution import ExecutionService
from fta.rules import Candidate
from fta.indicators import Candle, compute_frame
import random

cfg = Config()

def test_liquidation_distance():
    assert liquidation_price(100, "long", cfg) == pytest.approx(95.5)
    assert liquidation_price(100, "short", cfg) == pytest.approx(104.5)

def test_sizing_risk_and_caps():
    s = size_position(100.0, 99.7, "long", cfg)
    assert isinstance(s, Sizing)
    assert s.risk_usd <= cfg.total_capital * cfg.risk_per_trade_pct + 1e-6
    assert s.margin <= cfg.margin_per_trade + 1e-6

def test_rejections():
    assert size_position(100, 99.0, "long", cfg) == "stop_exceeds_ui_cap"   # 1% > 0.5% cap
    assert size_position(100, 101, "long", cfg) == "stop_wrong_side"
    tight = Config(ui_stop_pct=0.05)
    assert size_position(100, 97, "long", tight) == "stop_too_close_to_liquidation"  # 3% > 40% of 4.5%

def test_risk_state():
    assert can_open(RiskState(), "long", 50, cfg) is None
    assert can_open(RiskState(kill_switch=True), "long", 50, cfg) == "kill_switch"
    assert can_open(RiskState(realized_pnl_today=-30), "long", 50, cfg) == "daily_loss_limit"
    assert can_open(RiskState(positions=[{"side": "long", "margin": 10}]), "long", 50, cfg) == "max_same_side"

def cand():
    return Candidate("BTCUSDT", "long", 100.0, 99.7, 100.6, size_position(100.0, 99.7, "long", cfg), 2.0, 0.001, 0.7)

def test_agent_cannot_widen_or_resize():
    ok, _ = validate_decision({"action": "enter", "side": "long", "stop_price": 99.8}, proposal=cand())
    assert ok
    assert validate_decision({"action": "enter", "side": "long", "stop_price": 99.5}, proposal=cand())[1] == "stop_widened"
    assert validate_decision({"action": "enter", "side": "long", "leverage": 50}, proposal=cand())[1].startswith("forbidden_keys")
    pos = {"side": "long", "stop": 99.7}
    assert validate_decision({"action": "tighten_stop", "stop_price": 99.6}, position=pos)[1] == "stop_not_tighter"
    assert validate_decision({"action": "tighten_stop", "stop_price": 100.1}, position=pos, price=100.5)[0]

class FakeBroker:
    def __init__(self, stop_ok): self.stop_ok, self.flattened = stop_ok, False
    def set_isolated_leverage(self, s, l): return True
    def place_entry(self, s, side, q, cid): return {"qty": q}
    def place_stop(self, s, side, p, cid): return self.stop_ok
    def place_take_profit(self, s, side, p, cid): return True
    def flatten(self, s): self.flattened = True
    def open_positions(self): return []

def test_stop_failure_flattens():
    b = FakeBroker(False); assert not ExecutionService(b, cfg, log=lambda *_: None).open_trade(cand()) and b.flattened
    b = FakeBroker(True); assert ExecutionService(b, cfg).open_trade(cand()) and not b.flattened

def test_frame_warmup_and_values():
    random.seed(1); p, cs = 100.0, []
    for i in range(300):
        p *= 1 + random.gauss(0, 0.001)
        cs.append(Candle(i, p, p * 1.001, p * 0.999, p, 10 + random.random()))
    assert compute_frame(cs[:50]) is None
    f = compute_frame(cs)
    assert 0 <= f.rsi <= 100 and 0 <= f.adx <= 100 and f.atr > 0
