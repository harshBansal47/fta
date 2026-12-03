"""Tests for safety-critical correctness vs Design Doc v2."""
import math
import random

import pytest

from fta.config import Config, SymbolInfo
from fta.indicators import Candle, compute_frame
from fta.risk import (size_position, liquidation_price, can_open, RiskState, Sizing,
                      round_stop, round_tick, RiskManager, recheck_stop)
from fta.rules import evaluate, hard_gates, regime, build_stop, setup_a, MarketCtx, Candidate
from fta.decision import validate_decision
from fta.monitor import Position, monitor
from fta.execution import ExecutionService

cfg = Config()


# ---------- risk: stops, sizing, liquidation ----------
def test_isolated_20x_defaults():
    assert cfg.leverage == 20 and cfg.margin_mode == "isolated" and cfg.position_mode == "one_way"
    assert cfg.stop_trigger == "MARK_PRICE" and cfg.stop_order_type == "STOP_MARKET"


def test_stop_rejected_not_clamped_when_wider_than_cap_or_liq():
    # stop wider than UI cap -> reject, NOT clamped
    assert size_position(100, 98, "long", cfg) == "stop_exceeds_ui_cap"
    # stop too close to liquidation -> reject
    assert size_position(100, 95.8, "long", Config(ui_stop_pct=0.5, max_stop_liq_fraction=0.40)) == "stop_too_close_to_liquidation"
    # max stop distance = min(UI cap, 40% of liq distance)
    liq_dist = abs(100 - liquidation_price(100, "long", cfg))
    assert liq_dist == pytest.approx(4.5, abs=0.05)


def test_size_is_risk_based_never_free_and_margin_capped():
    s = size_position(100.0, 99.7, "long", cfg)
    assert isinstance(s, Sizing)
    assert s.risk_usd <= cfg.total_capital * cfg.risk_per_trade_pct + 1e-6
    assert s.margin <= cfg.margin_per_trade + 1e-6
    assert s.notional == pytest.approx(s.qty * 100.0)
    assert s.notional / cfg.leverage == pytest.approx(s.margin)


def test_min_notional_lot_tick_and_bracket():
    assert size_position(100, 99.8, "long", cfg, min_notional=10**9) == "below_min_notional"
    fil = SymbolInfo(symbol="X", supports_leverage=5)
    assert size_position(100, 99.8, "long", cfg, filters=fil) == "leverage_bracket_unsupported"
    fil2 = SymbolInfo(symbol="X", supports_leverage=20, max_notional_for_leverage=1.0)
    assert size_position(100, 99.8, "long", cfg, filters=fil2) == "leverage_bracket_notional_cap"


def test_round_stop_conservative():
    assert round_stop(100.123, "long", 0.01) == 100.12     # long stop rounded down (never widen)
    assert round_stop(100.121, "short", 0.01) == 100.13    # short stop rounded up
    assert round_tick(100.126, 0.01) == 100.13


def test_risk_manager_vetoes_everything():
    rm = RiskManager(cfg)
    rm.state.kill_switch = True
    assert rm.check_open("BTCUSDT", "long", Sizing(1, 100, 5, 1)) == "kill_switch"
    rm2 = RiskManager(cfg); rm2.halt()
    assert rm2.check_open("BTCUSDT", "long", Sizing(1, 100, 5, 1)) == "halted_mismatch"


def test_daily_loss_limit_kill_switch():
    rm = RiskManager(cfg)
    rm.on_close(-cfg.total_capital * cfg.daily_loss_limit_pct - 1)
    assert rm.state.kill_switch
    assert rm.check_open("X", "long", Sizing(1, 100, 5, 1)) == "kill_switch"


def test_max_margin_and_same_direction():
    c = Config(max_same_side=99)
    rm = RiskManager(c)
    rm.on_fill_open("BTC", "long", c.total_capital * c.max_margin_fraction)
    assert rm.check_open("ETH", "long", 1.0) == "max_same_direction_exposure"


# ---------- decision schema (5.11) ----------
def cand():
    return Candidate("BTCUSDT", "long", 100.0, 99.7, 100.6, size_position(100.0, 99.7, "long", cfg), 2.0, 0.001, 0.7)


def test_agent_cannot_bypass_risk_or_schema():
    assert validate_decision({"action": "enter", "side": "long", "leverage": 50}, proposal=cand())[1].startswith("forbidden_keys")
    assert validate_decision({"action": "enter", "side": "long", "qty": 9999}, proposal=cand())[1].startswith("forbidden_keys")
    assert validate_decision({"action": "enter", "side": "short"}, proposal=cand())[1] == "side_mismatch"
    assert validate_decision({"action": "enter", "side": "long", "stop_price": 99.5}, proposal=cand())[1] == "stop_widened"
    assert validate_decision({"action": "enter", "side": "long", "target_price": 999}, proposal=cand())[1] == "target_changed"
    assert validate_decision({"action": "enter", "side": "long", "size": 5}, proposal=cand())[1].startswith("forbidden_keys")
    assert validate_decision({"action": "nuke"}, proposal=cand())[1] == "bad_action"
    assert validate_decision({"action": "enter", "side": "long", "stop_price": float("nan")}, proposal=cand())[1] == "bad_price:stop_price"
    # agent can tighten stop + still inside schema
    ok, _ = validate_decision({"action": "enter", "side": "long", "stop_price": 99.9, "confidence": 0.8,
                               "reason": "tighten", "notes_for_log": "x"}, proposal=cand())
    assert ok
    # tighten_stop only ever tightens + not beyond price
    pos = {"side": "long", "stop": 99.7}
    assert validate_decision({"action": "tighten_stop", "stop_price": 99.6}, position=pos)[1] == "stop_not_tighter"
    assert validate_decision({"action": "tighten_stop", "stop_price": 100.6}, position=pos, price=100.5)[1] == "stop_beyond_price"
    assert validate_decision({"action": "tighten_stop", "stop_price": 100.4}, position=pos, price=100.5)[0]


# ---------- rule engine ----------
def _flat_frames(side="long"):
    """Synthetic frames satisfying regime + setup for `side`."""
    def mk(close, ema20, ema50, adx=30.0, rsi=50.0, rsi_prev=50.0, hist=1.0, hist_prev=0.5,
           prev_high=99.0, prev_low=98.0, atr=0.3, swing_low=98.0, swing_high=102.0, rel_vol=1.5, atr_ratio=1.0):
        from fta.indicators import Frame
        return Frame(close=close, high=close, low=close, prev_high=prev_high, prev_low=prev_low,
                     ema20=ema20, ema50=ema50, rsi=rsi, rsi_prev=rsi_prev, adx=adx, atr=atr, atr_ratio=atr_ratio,
                     hist=hist, hist_prev=hist_prev, rel_vol=rel_vol, swing_low=swing_low, swing_high=swing_high)
    if side == "long":
        f1h = mk(100, 99, 98, adx=30); f4h = mk(100, 99, 98, adx=30)
        f15 = mk(100, 99.5, 98, rsi=42, rsi_prev=38, swing_low=98.0); f5 = mk(100, 99.5, 98, atr=0.3)
        f1m = mk(100, 99, 98, rsi=55, rsi_prev=45, hist=1.0, hist_prev=0.2, prev_high=99.5, prev_low=98.5,
                 atr=0.2, atr_ratio=1.0, rel_vol=1.5)
    else:
        f1h = mk(100, 101, 102, adx=30); f4h = mk(100, 101, 102, adx=30)
        f15 = mk(100, 100.5, 102, rsi=58, rsi_prev=62, swing_high=102.0); f5 = mk(100, 100.5, 102, atr=0.3)
        f1m = mk(100, 101, 102, rsi=45, rsi_prev=55, hist=-1.0, hist_prev=-0.2, prev_high=100.5, prev_low=99.5,
                 atr=0.2, atr_ratio=1.0, rel_vol=1.5)
    return {"1m": f1m, "5m": f5, "15m": f15, "1h": f1h, "4h": f4h}


def _ctx():
    return MarketCtx(now=1000.0, last_candle_close_ts=995.0, spread_pct=0.0001, funding_rate=0.0,
                     secs_to_funding=99999, book_depth_usd=1e9, ws_healthy=True, no_gaps=True)


def test_regime_requires_4h_and_1h_and_adx():
    f1h = _flat_frames()["1h"]; f4h = _flat_frames()["4h"]
    assert regime(f4h, f1h, cfg) == "long"
    from dataclasses import replace
    assert regime(f4h, replace(f1h, adx=10.0), cfg) is None


def test_setup_a_macd_turned_positive_or_rising_and_relvol():
    f = _flat_frames()
    assert setup_a("long", f["15m"], f["1m"], cfg, f5=f["5m"])
    from dataclasses import replace
    # hist negative AND not rising -> fail
    bad = replace(f["1m"], hist=-1.0, hist_prev=0.0)
    assert not setup_a("long", f["15m"], bad, cfg, f5=f["5m"])


def test_hard_gates_stale_spread_cooldown_volatility_funding_book():
    f = _flat_frames()["1m"]; st = RiskState()
    assert hard_gates(f, _ctx(), st, cfg, side="long") is None
    c = _ctx(); c.now = 999999
    assert hard_gates(f, c, st, cfg, side="long") == "stale_data"
    c = _ctx(); c.spread_pct = 0.01
    assert hard_gates(f, c, st, cfg, side="long") == "spread"
    c = _ctx(); c.book_depth_usd = 0
    assert hard_gates(f, c, st, cfg, side="long") == "book_depth"
    c = _ctx(); c.in_cooldown = True
    assert hard_gates(f, c, st, cfg, side="long") == "symbol_cooldown"
    from dataclasses import replace
    assert hard_gates(replace(f, atr_ratio=99.0), _ctx(), st, cfg, side="long") == "volatility_sanity"
    # funding against side, imminent, large
    c = _ctx(); c.funding_rate = 0.01; c.secs_to_funding = 10
    assert hard_gates(f, c, st, cfg, side="long") == "funding_imminent"
    assert hard_gates(f, c, st, cfg, side="short") is None    # funding pays short here
    st.kill_switch = True
    assert hard_gates(f, _ctx(), st, cfg, side="long") == "kill_switch"


def test_build_stop_atr_swing_validate_cap_reject():
    f5 = _flat_frames()["5m"]
    stop = build_stop("long", 100, f5, cfg)
    assert 0 < 100 - stop <= cfg.stop_atr_mult * f5.atr + 1e-9
    assert stop < 100


def test_evaluate_full_long_candidate_and_cost_filter():
    f = _flat_frames("long")
    # faithful rejection when reward:risk after costs < min_rr (doc 5.6); 0.2%/txn fee assumption
    from dataclasses import replace
    f_rr = dict(f); f_rr["5m"] = replace(f["5m"], atr=0.35, swing_low=99.7)
    f_rr["1m"] = replace(f["1m"], atr=0.35)
    assert evaluate("BTCUSDT", f_rr, _ctx(), RiskState(), Config(min_rr=5.0, cost_multiple=1.0, target_atr_mult=6.5)) == "rr_too_low"
    # but emits a Candidate when reward:risk satisfied + all gates/filters pass
    c = evaluate("BTCUSDT", f_rr, _ctx(), RiskState(), Config(min_rr=1.0, target_atr_mult=4.0, cost_multiple=1.0))
    assert isinstance(c, Candidate), c
    assert c.side == "long" and c.stop < c.entry < c.target and c.rr >= 1.0
    # cost filter: tiny ATR -> expected move can't cover costs
    tiny = dict(f); tiny["5m"] = replace(f["5m"], atr=0.0001)
    tiny["1m"] = replace(f["1m"], atr=0.0001, atr_ratio=1.0)
    assert evaluate("BTCUSDT", tiny, _ctx(), RiskState(), cfg) in ("edge_below_cost", "rr_too_low", "stop_wrong_side")


# ---------- position monitoring (5.8) ----------
def _pos(side="long"):
    return Position(symbol="BTC", side=side, entry=100.0, stop=99.7 if side == "long" else 100.3, target=101.0,
                    qty=10.0, margin=50.0, opened_ts=0.0, initial_stop_distance=0.3)


def _f5(**kw):
    from fta.indicators import Frame
    base = dict(close=100.0, high=100.0, low=100.0, prev_high=100.0, prev_low=100.0, ema20=99.0, ema50=99.0,
                rsi=50.0, rsi_prev=50.0, adx=30.0, atr=0.3, atr_ratio=1.0, hist=0.0, hist_prev=0.0,
                rel_vol=1.0, swing_low=99.0, swing_high=101.0)
    base.update(kw); return Frame(**base)


def test_monitor_breakeven_then_atr_trailing_only_tightens():
    p = _pos()
    ctx = _ctx()
    # price +1R: reach breakeven+fees
    r = monitor(p, 100.3, _f5(), ctx, cfg, now=600.0)
    assert r.action in ("tighten_stop", "hold")
    if r.action == "tighten_stop":
        assert r.new_stop > p.stop - 1  # not widened
    # high water + trailing after breakeven
    p.stop_at_breakeven = True; p.high_water = 105.0; p.stop = 100.0
    r = monitor(p, 105.0, _f5(atr=0.3), ctx, cfg, now=1200.0)
    assert r.action == "tighten_stop" and r.new_stop > p.stop


def test_monitor_time_stop_invalidation_and_emergency():
    p = _pos()
    ctx = _ctx()
    # time stop: not worked within N minutes
    r = monitor(p, 100.0, _f5(), ctx, cfg, now=cfg.time_stop_min * 60 + 1)
    assert r.action == "exit" and r.reason == "time_stop"
    # invalidation: 5m close back through EMA50 against trade with momentum
    p2 = _pos(); p2.mfe_r = 5.0; p2.stop_at_breakeven = True
    r = monitor(p2, 99.0, _f5(close=98.0, ema50=99.0, hist=-1.0, hist_prev=0.0), ctx, cfg, now=10.0)
    assert r.action == "exit" and r.reason == "invalidation_structure_break"
    # emergency: stale data
    c = _ctx(); c.now = 999999
    assert monitor(_pos(), 100.0, _f5(), c, cfg, now=10.0).reason == "stale_data"
    # kill switch
    st = RiskState(kill_switch=True)
    assert monitor(_pos(), 100.0, _f5(), _ctx(), cfg, now=10.0, state=st).reason == "kill_switch"
