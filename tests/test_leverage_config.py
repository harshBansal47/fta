"""Human-configurable leverage (5x-100x) and margin mode (isolated/cross)."""
import pytest

from fta.config import Config, ConfigError
from fta.ui import validate_inputs
from fta.risk import liquidation_price, size_position


def test_leverage_and_margin_mode_are_variable():
    assert Config(leverage=5).leverage == 5
    assert Config(leverage=100).leverage == 100
    assert Config(margin_mode="cross").margin_mode == "cross"
    for bad in ({"leverage": 4}, {"leverage": 101}, {"leverage": 20.5},
                {"margin_mode": "hedge"}, {"margin_mode": "CROSS"}):
        with pytest.raises(ConfigError):
            Config(**bad)
    bad_leverage = Config()
    object.__setattr__(bad_leverage, "leverage", 4)      # bypass frozen validation for the validator test
    bad_margin = Config()
    object.__setattr__(bad_margin, "margin_mode", "hedge")
    assert any("leverage" in p for p in validate_inputs(bad_leverage))
    assert any("margin_mode" in p for p in validate_inputs(bad_margin))
    assert not validate_inputs(Config(leverage=10, margin_mode="cross"))


def test_risk_math_uses_configured_leverage():
    # liquidation distance = 1/L - mmr (conservative estimate, also used for cross)
    assert liquidation_price(100, "long", Config(leverage=10)) == pytest.approx(90.5)
    assert liquidation_price(100, "short", Config(leverage=10)) == pytest.approx(109.5)
    s = size_position(100, 99.6, "long", Config(leverage=10))
    assert not isinstance(s, str) and s.margin == pytest.approx(s.notional / 10)


def test_execution_sends_configured_margin_mode_and_leverage():
    from fta.execution import ExecutionService
    seen = []

    class B:
        def set_margin_mode_and_leverage(self, symbol, leverage, margin_mode):
            seen.append((symbol, leverage, margin_mode)); return True
        def set_isolated_leverage(self, symbol, leverage):
            seen.append((symbol, leverage, "isolated")); return True

    ex = ExecutionService(B(), Config(leverage=50, margin_mode="cross"), log=lambda *_: None, sleep=lambda s: None)
    assert ex.setup_symbol("BTCUSDT") is True
    assert seen == [("BTCUSDT", 50, "cross")]
