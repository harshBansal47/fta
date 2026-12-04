"""Cheap deterministic rule engine (design doc 5). Runs on every closed 1m candle, per coin.

Free; no network for safety-critical parts; backtestable with exact repeatable
results; provides the baseline the agent must beat. All thresholds come from one
versioned Config. Data flows one way; rule engine output -> agent -> risk ->
execution; execution/risk never take instructions except via validated schema.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from fta.config import Config, DEFAULT_MIN_NOTIONAL, DEFAULT_LOT_STEP, DEFAULT_TICK_SIZE, SymbolInfo
from fta.risk import RiskState, can_open, size_position, Sizing, round_stop, round_tick

REQUIRED_FRAMES = ("1m", "5m", "15m", "1h", "4h")


@dataclass
class MarketCtx:
    now: float
    last_candle_close_ts: float
    spread_pct: float
    funding_rate: float
    secs_to_funding: float
    in_cooldown: bool = False
    book_depth_usd: float = float("inf")   # top-of-book depth supports planned notional
    ws_healthy: bool = True
    no_gaps: bool = True


@dataclass
class Candidate:
    symbol: str; side: str; entry: float; stop: float; target: float
    sizing: Sizing; rr: float; cost_pct: float; score: float


# ---------------- hard gates (design doc 5.3) ----------------
def hard_gates(f1m, ctx: MarketCtx, state: RiskState, cfg: Config, side=None,
               planned_notional: Optional[float] = None, symbol: Optional[str] = None):
    """Returns reject-reason string or None. Any failure -> stop for this coin."""
    # data fresh: last closed 1m arrived on time, no gaps, WS healthy
    if ctx.now - ctx.last_candle_close_ts > cfg.max_data_age_s:
        return "stale_data"
    if not ctx.ws_healthy:
        return "ws_down"
    if not ctx.no_gaps:
        return "candle_gap"
    # spread + order-book depth supports planned notional
    if ctx.spread_pct > cfg.max_spread_pct:
        return "spread"
    notional = planned_notional if planned_notional is not None else cfg.margin_per_trade * cfg.leverage
    if ctx.book_depth_usd < cfg.min_book_depth_multiple * notional:
        return "book_depth"
    # symbol cooldown (after loss streak / recent stop-out)
    if ctx.in_cooldown:
        return "symbol_cooldown"
    if symbol is not None and symbol in state.symbols_in_cooldown:
        return "symbol_cooldown"
    # risk-manager state allows new trades
    if state.kill_switch or cfg.kill_switch:
        return "kill_switch"
    if state.api_budget_exhausted:
        return "api_budget_exhausted"
    if state.halted:
        return "halted_mismatch"
    if state.realized_pnl_today <= -cfg.daily_loss_limit_pct * cfg.total_capital:
        return "daily_loss_limit"
    if len(state.positions) >= cfg.max_positions:
        return "max_positions"
    # volatility sanity: ATR not extreme vs own recent avg; not so low costs can't be covered
    lo, hi = cfg.atr_ratio_range
    if not (lo <= f1m.atr_ratio <= hi):
        return "volatility_sanity"
    # funding: skip entries in minutes before funding if funding large AND against side
    if side:
        pays = ctx.funding_rate if side == "long" else -ctx.funding_rate
        if ctx.secs_to_funding < cfg.funding_block_s and pays > cfg.funding_block_rate:
            return "funding_imminent"
    return None


# ---------------- regime filter (design doc 5.4) ----------------
def regime(f4h, f1h, cfg: Config):
    """Long allowed when on 4h AND 1h: close>EMA50 and EMA20>EMA50, ADX(1h)>=min. Short mirror."""
    if f1h.adx < cfg.min_adx:
        return None
    if all(f.close > f.ema50 and f.ema20 > f.ema50 for f in (f4h, f1h)):
        return "long"
    if all(f.close < f.ema50 and f.ema20 < f.ema50 for f in (f4h, f1h)):
        return "short"
    return None


def _daily_conflict(side: str, frames: dict) -> bool:
    """1d/1w context only: strong conflict with daily trend LOWERS SCORE, doesn't block (doc 5.4)."""
    against = []
    for key in ("1d", "1w"):
        f = frames.get(key)
        if f is None:
            continue
        if side == "long" and (f.close < f.ema50 or f.ema20 < f.ema50):
            against.append(key)
        if side == "short" and (f.close > f.ema50 or f.ema20 > f.ema50):
            against.append(key)
    return len(against) > 0


# ---------------- Setup A: trend pullback (design doc 5.5) ----------------
def _pullback(side, fp, cfg: Config) -> bool:
    """On 15m or 5m: price pulled back toward EMA20 or EMA50; RSI14 dipped to pullback zone & turned."""
    if side == "long":
        near = (fp.close <= fp.ema20 or fp.close <= fp.ema50 or
                fp.swing_low <= fp.ema20 or fp.swing_low <= fp.ema50)
        rsi_ok = fp.rsi_prev < cfg.pullback_rsi_long and fp.rsi > fp.rsi_prev
        return near and rsi_ok
    near = (fp.close >= fp.ema20 or fp.close >= fp.ema50 or
            fp.swing_high >= fp.ema20 or fp.swing_high >= fp.ema50)
    rsi_ok = fp.rsi_prev > cfg.pullback_rsi_short and fp.rsi < fp.rsi_prev
    return near and rsi_ok


def setup_a(side, f15, f1m, cfg: Config, f5=None) -> bool:
    """Trend pullback entry. Pullback on 15m OR 5m; 1m trigger; relvol. Short is mirror."""
    pulled = _pullback(side, f15, cfg) or (f5 is not None and _pullback(side, f5, cfg))
    if side == "long":
        trig = (f1m.close > f1m.prev_high and
                (f1m.hist > 0 or f1m.hist > f1m.hist_prev))   # MACD hist turned positive OR rising
    else:
        trig = (f1m.close < f1m.prev_low and
                (f1m.hist < 0 or f1m.hist < f1m.hist_prev))
    return pulled and trig and f1m.rel_vol >= cfg.min_rel_vol


# ---------------- variable stop, targets, size (design doc 5.7) ----------------
def build_stop(side: str, entry: float, f5, cfg: Config, atr5: Optional[float] = None,
               tick: float = 0.0) -> float:
    """Stop distance ~1.5x ATR(5m), placed beyond recent swing low/high (more protective but valid).

    Swing stop used only if tighter AND >= min_swing_atr*ATR. Rounded conservatively to tick.
    Caller (size_position) validates against UI cap + liquidation; never widens past cap.
    """
    a = f5.atr if atr5 is None else atr5
    d = cfg.stop_atr_mult * a
    if side == "long":
        swing = f5.swing_low - cfg.swing_buffer_atr * a
        if cfg.min_swing_atr * a <= (entry - swing) < d:
            d = entry - swing
        stop = entry - d
    else:
        swing = f5.swing_high + cfg.swing_buffer_atr * a
        if cfg.min_swing_atr * a <= (swing - entry) < d:
            d = swing - entry
        stop = entry + d
    if tick:
        stop = round_stop(stop, side, tick)
    return stop


# ---------------- candidate evaluation (design doc 5.2) ----------------
def evaluate(symbol, frames: dict, ctx: MarketCtx, state: RiskState, cfg: Config,
             filters: Optional[SymbolInfo] = None, rules_only: bool = False):
    """frames keys at least 1m,5m,15m,1h,4h (+ optional 30m,1d,1w). Returns Candidate or reject string."""
    res = _evaluate(symbol, frames, ctx, state, cfg, filters=filters, rules_only=rules_only)
    from fta.log import debug, info
    if isinstance(res, str):
        debug(f"rules {symbol}: reject {res}")
    else:
        info(f"rules {symbol}: CANDIDATE {res.side} entry={res.entry:.6g} stop={res.stop:.6g} "
             f"target={res.target:.6g} rr={res.rr} score={res.score} margin={res.sizing.margin:.4g}")
    return res


def _evaluate(symbol, frames: dict, ctx: MarketCtx, state: RiskState, cfg: Config,
              filters: Optional[SymbolInfo] = None, rules_only: bool = False):
    for k in REQUIRED_FRAMES:
        if frames.get(k) is None:
            return "insufficient_data"
    f1m, f5 = frames["1m"], frames["5m"]

    # 1) hard gates first (non-side)
    if (g := hard_gates(f1m, ctx, state, cfg, side=None, symbol=symbol)):
        return g
    # 2) regime
    side = regime(frames["4h"], frames["1h"], cfg)
    if not side:
        return "no_regime"
    # 3) funding gate with side + recheck side-dependent gate
    if (g := hard_gates(f1m, ctx, state, cfg, side=side, symbol=symbol)):
        return g
    # 4) setup
    if not setup_a(side, frames["15m"], f1m, cfg, f5=f5):
        return "no_setup"

    entry = f1m.close
    tick = filters.tick_size if filters is not None else DEFAULT_TICK_SIZE
    stop = build_stop(side, entry, f5, cfg, tick=tick)
    sgn = 1 if side == "long" else -1

    # ---- cost & edge filter (design doc 5.6) ----
    funding_pays = max(0.0, ctx.funding_rate * sgn)                 # expected funding % of price
    # round-trip cost = entry fee + exit fee + spread + slippage + expected funding (fraction of price)
    cost = (cfg.taker_fee * 2 + ctx.spread_pct + cfg.slippage_pct + funding_pays)
    # conservative expected move for cost filter (~1.5-2x 5m ATR); target may be further (>= cost move)
    move_cost = cfg.cost_move_atr_mult * f5.atr
    move_cost_frac = move_cost / entry
    target_dist = cfg.target_atr_mult * f5.atr                       # initial target ~target_atr_mult x ATR(5m)
    target_frac = target_dist / entry
    if move_cost_frac < cfg.expected_move_min_mult * (cfg.taker_fee * 2 + ctx.spread_pct + cfg.slippage_pct):
        return "edge_below_cost"                                    # can't even cover costs
    if move_cost_frac < cfg.cost_multiple * cost:                   # expected move >= ~3x round-trip cost
        return "edge_below_cost"
    target = round_tick(entry + sgn * target_dist, tick) if tick else entry + sgn * target_dist

    dist = abs(entry - stop)
    if dist <= 0:
        return "stop_wrong_side"
    rr = (target_frac - cost) / ((dist / entry) + cost)             # reward:risk AFTER costs
    if rr < cfg.min_rr:
        return "rr_too_low"

    sizing = size_position(entry, stop, side, cfg, filters=filters,
                           risk_factor=(cfg.rules_only_size_factor if rules_only else 1.0),
                           min_notional=DEFAULT_MIN_NOTIONAL, step=DEFAULT_LOT_STEP, tick=tick)
    if not isinstance(sizing, Sizing):
        return sizing

    # re-check order-book depth against actual planned notional (hard gate, doc 5.3)
    if ctx.book_depth_usd < cfg.min_book_depth_multiple * sizing.notional:
        return "book_depth"

    if (r := can_open(state, side, sizing.margin, cfg, symbol=symbol, now=ctx.now)):
        return r

    # ---- score (doc 5.7; 1d/1w conflict lowers score, doesn't block) ----
    score = 0.5
    score += 0.2 * min(1, (frames["1h"].adx - cfg.min_adx) / 20)
    score += 0.3 * min(1, (rr - cfg.min_rr) / 1.5)
    if _daily_conflict(side, frames):
        score -= cfg.daily_trend_conflict_penalty
    score = round(max(0.0, score), 3)

    min_score = cfg.rules_only_min_score if rules_only else cfg.min_score
    if score < min_score:
        return "score_below_threshold"

    return Candidate(symbol, side, entry, stop, target, sizing, round(rr, 3), round(cost, 6), score)
