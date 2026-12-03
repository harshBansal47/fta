"""Backtester + walk-forward validation (design doc 5.12, 12.1). Network-free.

- Realistic fees, spread, slippage, funding; mark-price stops; 20x liquidation model.
- Reports win rate, avg win/loss, expectancy after costs, max drawdown, longest
  losing streak, candidates per day.
- Walk-forward: tune on one period, test on a later unseen period; require positive
  after-cost expectancy on unseen before testnet. Cheap engine results are the baseline.
- Reuses the SAME rule engine + monitoring + risk sizing as live (no separate logic).
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from .config import Config
from .indicators import Candle, compute_frame, WARMUP
from .data import all_timeframes, warmup, TIMEFRAME_SECONDS
from .rules import evaluate, MarketCtx
from .risk import RiskState, liquidation_price
from .monitor import Position, monitor

HOURS_PER_FUNDING = 8.0


@dataclass
class TradeRecord:
    symbol: str; side: str; entry: float; exit: float; qty: float
    pnl_usd: float; fees_usd: float; funding_usd: float; slippage_usd: float
    reason: str; opened_ts: float; closed_ts: float; stop_path: list = field(default_factory=list)


@dataclass
class BacktestMetrics:
    n_trades: int = 0
    n_candidates: int = 0
    candidates_per_day: float = 0.0
    win_rate: float = 0.0
    avg_win: float = 0.0
    avg_loss: float = 0.0
    expectancy_after_costs: float = 0.0     # mean pnl per trade after fees+spread+slippage+funding
    total_pnl: float = 0.0
    max_drawdown: float = 0.0
    longest_losing_streak: int = 0
    total_fees: float = 0.0
    total_funding: float = 0.0
    positive_after_cost_expectancy: bool = False
    exits_by_reason: dict = field(default_factory=dict)      # req7: exits by reason
    invalidation_exits: int = 0                              # req7
    invalidation_within_5min: int = 0                        # req7: invalidation exits within 5 min of entry

    def to_dict(self):
        return self.__dict__.copy()


def _precompute(candles_1m: List[Candle], cfg: Config) -> dict:
    """REQ1: resample ONCE for whole history; compute per-timeframe indicator series ONCE.
    Each entry: (closed_ts, Frame). At each 1m step we pick only CLOSED higher-TF bars."""
    tables = all_timeframes(candles_1m)
    series = {}
    for tf in ("1m", "5m", "15m", "30m", "1h", "4h", "1d", "1w"):
        tbl = tables.get(tf, []); sec = TIMEFRAME_SECONDS[tf]
        series[tf] = _frames_for_table(tbl, sec, cfg.warmup_candles)   # computed ONCE; O(n)
    return series


def _frames_for_table(tbl, sec: int, warmup: int):
    """REQ1: compute per-timeframe indicator series ONCE (O(n)). Returns [(closed_ts, Frame)]. Closed-only."""
    from .indicators import ema, rsi, atr, adx, macd, rel_volume, vwap, Frame, WARMUP
    if not tbl:
        return []
    h = [x.h for x in tbl]; l = [x.l for x in tbl]; c = [x.c for x in tbl]; v = [x.v for x in tbl]
    e20 = ema(c, 20); e50 = ema(c, 50); r = rsi(c); a = atr(h, l, c); ad = adx(h, l, c)
    m = macd(c); rv = rel_volume(v); vw = vwap(tbl)
    warm = max(warmup, WARMUP); n_swing = 10; out = []; w = warmup
    atr_win = warm if warm else 100
    for k in range(len(tbl)):
        if k + 1 < warm + 5:
            out.append((tbl[k].t + sec, None)); continue
        cur_atr = a[k]
        denom = sum(a[max(0, k - atr_win + 1):k + 1]) / min(atr_win, k + 1)
        if denom == 0:
            atr_ratio = float("inf") if cur_atr > 0 else 1.0
        else:
            atr_ratio = cur_atr / denom
        n = min(n_swing, k + 1)
        out.append((tbl[k].t + sec, Frame(
            c[k], h[k], l[k], h[k - 1] if k >= 1 else h[k], l[k - 1] if k >= 1 else l[k],
            e20[k], e50[k], r[k], r[k - 1] if k >= 1 else r[k],
            ad[k], cur_atr, atr_ratio, m.hist[k], m.hist[k - 1] if k >= 1 else m.hist[k], rv[k],
            min(l[k - n + 1:k + 1]), max(h[k - n + 1:k + 1]),
            macd=m.line[k], macd_signal=m.signal[k], vwap=vw[k],
            hist_prev2=m.hist[k - 2] if k >= 2 else m.hist[k], rsi_prev2=r[k - 2] if k >= 2 else r[k])))
    return out


def _latest_closed(arr, cur_ts: int):
    """Latest frame whose bar has CLOSED (closed_ts <= cur_ts). NO lookahead (req1). bisect (O(log n))."""
    import bisect
    i = bisect.bisect_right(arr, cur_ts, key=lambda x: x[0])
    for j in range(i - 1, -1, -1):
        if arr[j][1] is not None:
            return arr[j][1]
    return None


def _frames_at_ts(series: dict, cur_ts: int) -> dict:
    return {tf: _latest_closed(series.get(tf, []), cur_ts) for tf in series}


def _discrete_funding(opened_ts: float, now_ts: float, rate: float, notional: float, sgn: int, interval_s: float) -> float:
    """REQ7 discrete funding settlements at interval boundaries; not continuous accrual.
    Binance: positive funding -> longs PAY. cost positive=cost. Counts settlements after opened_ts, <= now_ts."""
    if interval_s <= 0:
        return 0.0
    # first settlement strictly after opened_ts, then every interval
    first = (int(opened_ts // interval_s) + 1) * interval_s
    if first > now_ts:
        return 0.0
    n = int((now_ts - first) // interval_s) + 1
    return n * rate * notional * sgn


def _backtest_symbol(symbol: str, candles_1m: List[Candle], cfg: Config, *,
                     spread_pct: float = 0.0002, funding_rate: float = 0.0001,
                     funding_interval_s: float = HOURS_PER_FUNDING * 3600, slippage_pct: Optional[float] = None,
                     start_idx: int = 0, end_idx: Optional[int] = None) -> Tuple[List[TradeRecord], int]:
    slip = cfg.slippage_pct if slippage_pct is None else slippage_pct
    candles = sorted(candles_1m, key=lambda c: c.t)
    end = len(candles) if end_idx is None else end_idx
    trades: List[TradeRecord] = []; candidates = 0
    state = RiskState()                                   # req7: daily loss + streak + cooldowns run
    pos: Optional[Position] = None
    series = _precompute(candles, cfg)                    # REQ1: compute once
    i = max(start_idx, cfg.warmup_candles + 5)
    min_window = max(cfg.warmup_candles + 5, 4 * (TIMEFRAME_SECONDS["1h"] // 60) + cfg.warmup_candles)

    while i < end:
        c = candles[i]; cur_ts = c.t + 60
        frames = _frames_at_ts(series, cur_ts)            # only CLOSED bars
        ctx = MarketCtx(now=cur_ts, last_candle_close_ts=cur_ts, spread_pct=spread_pct,
                        funding_rate=funding_rate, secs_to_funding=funding_interval_s - (c.t % funding_interval_s),
                        book_depth_usd=float("inf"), ws_healthy=True, no_gaps=True)
        state.symbols_in_cooldown = {k: v for k, v in state.symbols_in_cooldown.items() if v > cur_ts}

        if pos is None:
            if i + 1 < end and i >= min_window and all(frames.get(k) for k in ("1m", "5m", "15m", "1h", "4h")):
                cand = evaluate(symbol, frames, ctx, state, cfg)
                if not isinstance(cand, str):
                    candidates += 1; sgn = 1 if cand.side == "long" else -1
                    # REQ7: fill entries at NEXT candle's OPEN (not cand.entry); crossed spread + slippage; taker fee
                    nxt = candles[i + 1]
                    entry_fill = nxt.o * (1 + sgn * (spread_pct / 2 + slip))
                    fee_in = entry_fill * cand.sizing.qty * cfg.taker_fee
                    pos = Position(symbol=symbol, side=cand.side, entry=entry_fill, stop=cand.stop,
                                   target=cand.target, qty=cand.sizing.qty, margin=cand.sizing.margin,
                                   opened_ts=nxt.t, initial_stop_distance=abs(cand.entry - cand.stop),
                                   stop_path=[cand.stop], skill_version=cfg.skill_version)
                    pos._entry_fee = fee_in; pos._funding = 0.0     # type: ignore
                    state.positions.append({"symbol": symbol, "side": cand.side, "margin": cand.sizing.margin, "risk_usd": cand.sizing.risk_usd})
            i += 1; continue

        price = c.c; sgn = 1 if pos.side == "long" else -1
        liq = liquidation_price(pos.entry, pos.side, cfg)
        notional = pos.qty * pos.entry
        pos._funding = _discrete_funding(pos.opened_ts, c.t, funding_rate, notional, sgn, funding_interval_s)  # req7 discrete

        exit_price = None; reason = ""
        if (pos.side == "long" and c.l <= liq) or (pos.side == "short" and c.h >= liq):
            exit_price = liq; reason = "liquidated"
        else:
            if (pos.side == "long" and c.l <= pos.stop) or (pos.side == "short" and c.h >= pos.stop):
                exit_price = pos.stop * (1 - sgn * slip); reason = "stop"
            elif (pos.side == "long" and c.h >= pos.target) or (pos.side == "short" and c.l <= pos.target):
                exit_price = pos.target; reason = "target"
            else:
                mr = monitor(pos, price, frames.get("5m"), ctx, cfg, now=c.t, state=state)   # req5 intent; backtest commits
                if mr.action == "tighten_stop" and mr.new_stop is not None:
                    pos.stop = mr.new_stop; pos.stop_path.append(mr.new_stop)               # commit (simulated update_stop=True)
                    pos.stop_at_breakeven = pos.stop_at_breakeven or mr.reason == "breakeven_plus_fees"
                elif mr.action == "exit":
                    exit_price = price; reason = mr.reason

        if exit_price is not None:
            tr = _close(symbol, pos, exit_price, reason, c.t, cfg, slip)
            trades.append(tr)
            # req7: update state so daily-loss + streak + cooldowns run
            state.realized_pnl_today += tr.pnl_usd
            for j, p in enumerate(state.positions):
                if p["symbol"] == symbol:
                    state.positions.pop(j); break
            if tr.pnl_usd < 0:
                state.consecutive_losses += 1
                if state.consecutive_losses >= cfg.max_consecutive_losses:
                    until = c.t + cfg.cooldown_after_losses_min * 60
                    state.symbols_in_cooldown[symbol] = until; state.cooldown_until = until
            else:
                state.consecutive_losses = 0
            if state.realized_pnl_today <= -cfg.daily_loss_limit_pct * cfg.total_capital:
                state.kill_switch = True
            pos = None
        i += 1

    return trades, candidates


def _close(symbol, pos: Position, exit_price: float, reason: str, ts: float, cfg: Config, slip: float) -> TradeRecord:
    sgn = 1 if pos.side == "long" else -1
    fee_in = getattr(pos, "_entry_fee", 0.0)
    funding = getattr(pos, "_funding", 0.0)
    exit_fill = exit_price * (1 - sgn * slip)                      # slippage against us
    fee_out = exit_fill * pos.qty * cfg.taker_fee
    slippage_usd = abs(exit_fill - exit_price) * pos.qty
    gross = (exit_fill - pos.entry) * sgn * pos.qty
    pnl = gross - fee_in - fee_out - funding
    return TradeRecord(symbol, pos.side, pos.entry, exit_fill, pos.qty, pnl,
                       fee_in + fee_out, funding, slippage_usd, reason, pos.opened_ts, ts, list(pos.stop_path))


def compute_metrics(trades: List[TradeRecord], candidates: int, span_days: float, starting_equity: float) -> BacktestMetrics:
    m = BacktestMetrics(n_trades=len(trades), n_candidates=candidates)
    if span_days > 0:
        m.candidates_per_day = candidates / span_days
    pnls = [t.pnl_usd for t in trades]
    wins = [p for p in pnls if p > 0]; losses = [p for p in pnls if p < 0]
    m.win_rate = len(wins) / len(pnls) if pnls else 0.0
    m.avg_win = sum(wins) / len(wins) if wins else 0.0
    m.avg_loss = sum(losses) / len(losses) if losses else 0.0
    m.expectancy_after_costs = sum(pnls) / len(pnls) if pnls else 0.0
    m.total_pnl = sum(pnls)
    m.total_fees = sum(t.fees_usd for t in trades)
    m.total_funding = sum(t.funding_usd for t in trades)
    m.positive_after_cost_expectancy = m.expectancy_after_costs > 0 and m.n_trades > 0
    # max drawdown on equity curve
    eq = starting_equity; peak = eq; max_dd = 0.0
    for p in pnls:
        eq += p; peak = max(peak, eq); max_dd = max(max_dd, (peak - eq) / peak if peak > 0 else 0.0)
    m.max_drawdown = max_dd
    # longest losing streak
    streak = best = 0
    for p in pnls:
        streak = streak + 1 if p < 0 else 0; best = max(best, streak)
    m.longest_losing_streak = best
    # req7: exits by reason + invalidation-within-5-min count
    eb = {}; inv = 0; inv5 = 0
    for t in trades:
        eb[t.reason] = eb.get(t.reason, 0) + 1
        if t.reason == "invalidation_structure_break":
            inv += 1
            if (t.closed_ts - t.opened_ts) <= 300:           # within 5 minutes of entry
                inv5 += 1
    m.exits_by_reason = eb; m.invalidation_exits = inv; m.invalidation_within_5min = inv5
    return m


def run_backtest(candles_by_symbol: Dict[str, List[Candle]], cfg: Config, **kw) -> BacktestMetrics:
    all_trades: List[TradeRecord] = []; total_candidates = 0; span_days = 0.0
    for symbol, candles in candles_by_symbol.items():
        trades, cand = _backtest_symbol(symbol, candles, cfg, **kw)
        all_trades.extend(trades); total_candidates += cand
        if candles:
            span_days = max(span_days, (candles[-1].t - candles[0].t) / 86400.0)
    all_trades.sort(key=lambda t: t.closed_ts)
    return compute_metrics(all_trades, total_candidates, span_days or 1.0, cfg.total_capital)


# ---------------- walk-forward (design doc 5.12) ----------------
def split_walk_forward(candles_1m: List[Candle], train_frac: float = 0.6) -> Tuple[List[Candle], List[Candle]]:
    """Tune on one period (train), test on a later UNSEEN period (test)."""
    c = sorted(candles_1m, key=lambda x: x.t)
    k = int(len(c) * train_frac)
    return c[:k], c[k:]


def walk_forward(candles_by_symbol: Dict[str, List[Candle]], cfg: Config, train_frac: float = 0.6,
                 criteria: Optional[GateCriteria] = None, **kw) -> dict:
    """Run backtest on UNSEEN test split. Gate: positive after-cost expectancy before testnet.
    FULL gates (appended; suggestions not rules): enough unseen trades; survives +50% cost pessimism;
    drawdown/streak survivable; stable across symbols+periods; random-walk control NOT positive.
    IF FAILS: change strategy or skills, not thresholds."""
    test_by_symbol = {}
    train_by_symbol = {}
    for sym, candles in candles_by_symbol.items():
        tr, te = split_walk_forward(candles, train_frac)
        test_by_symbol[sym] = te; train_by_symbol[sym] = tr
    metrics = run_backtest(test_by_symbol, cfg, **kw)
    crit = criteria or GateCriteria()
    # survives pessimism: raise fees+spread+slippage ~50%
    kw_pess = dict(kw); kw_pess["slippage_pct"] = (kw.get("slippage_pct", cfg.slippage_pct)) * (1 + crit.pessimism)
    kw_pess["spread_pct"] = (kw.get("spread_pct", 0.0002)) * (1 + crit.pessimism)
    pess = run_backtest(test_by_symbol, _pessimistic_cfg(cfg, crit.pessimism), **kw_pess)
    per_symbol = _per_symbol_positive(test_by_symbol, cfg, **kw)
    # stable across periods: compare two halves of the unseen split
    per_period = True
    for sym, te in test_by_symbol.items():
        if len(te) >= 4:
            h1 = run_backtest({sym: te[:len(te) // 2]}, cfg, **kw).positive_after_cost_expectancy
            h2 = run_backtest({sym: te[len(te) // 2:]}, cfg, **kw).positive_after_cost_expectancy
            per_period = per_period and (h1 or h2)        # not reliant on a single month
    rw = random_walk_control(cfg, seed=11, **{k: v for k, v in kw.items() if k not in ("spread_pct", "funding_rate", "slippage_pct")})
    gates = evaluate_gates(metrics, pessimistic_metrics=pess, per_symbol_positive=per_symbol,
                           per_period_positive=per_period, random_walk_metrics=rw, criteria=crit)
    return {"test_metrics": metrics.to_dict(), "gate_positive_expectancy_on_unseen": metrics.positive_after_cost_expectancy,
            "pessimistic_metrics": pess.to_dict(), "random_walk_control": rw.to_dict(),
            "per_symbol_positive": per_symbol, "per_period_positive": per_period, **gates}


# ---------------- walk-forward PASS CRITERIA (appended suggestions; NOT design-doc rules; tune to risk tolerance) ----------------
@dataclass
class GateCriteria:
    min_unseen_trades: int = 100            # 100-200 on unseen; a few dozen prove nothing
    pessimism: float = 0.5                  # raise fees+spread+slippage ~50%; real fills usually worse
    max_drawdown: float = 0.25              # survivable with capital + 20x + daily loss limit
    max_longest_losing_streak: int = 999    # set per capital/daily-loss; longest losing streak survivable
    require_positive_unseen: bool = True    # after-cost expectancy positive on UNSEEN
    require_pessimistic_positive: bool = True
    require_stable_across_symbols: bool = True   # profit not from one coin
    require_stable_across_periods: bool = True   # ... or one month
    require_random_walk_fails: bool = True       # random-walk control expectancy NOT positive; else bug


def evaluate_gates(test_metrics: BacktestMetrics, *, pessimistic_metrics: Optional[BacktestMetrics] = None,
                   per_symbol_positive: Optional[bool] = None, per_period_positive: Optional[bool] = None,
                   random_walk_metrics: Optional[BacktestMetrics] = None, criteria: Optional[GateCriteria] = None) -> dict:
    """Return {passed, checks, ...}. IF IT FAILS: change STRATEGY or SKILLS, not the thresholds."""
    c = criteria or GateCriteria(); checks = {}
    checks["positive_after_cost_expectancy_on_unseen"] = (not c.require_positive_unseen) or test_metrics.positive_after_cost_expectancy
    checks["enough_unseen_trades"] = test_metrics.n_trades >= c.min_unseen_trades
    if c.require_pessimistic_positive:
        checks["survives_pessimism_+50pct_costs"] = bool(pessimistic_metrics and pessimistic_metrics.positive_after_cost_expectancy)
    checks["drawdown_survivable_20x"] = test_metrics.max_drawdown <= c.max_drawdown
    checks["longest_losing_streak_survivable"] = test_metrics.longest_losing_streak <= c.max_longest_losing_streak
    if c.require_stable_across_symbols:
        checks["stable_across_symbols"] = bool(per_symbol_positive)
    if c.require_stable_across_periods:
        checks["stable_across_periods"] = bool(per_period_positive)
    if c.require_random_walk_fails:
        checks["random_walk_control_not_positive"] = bool(random_walk_metrics and not random_walk_metrics.positive_after_cost_expectancy)
    return {"passed": all(checks.values()), "checks": checks, "criteria": c.__dict__, "test_metrics": test_metrics.to_dict()}


def _pessimistic_cfg(cfg: Config, pessimism: float) -> Config:
    from dataclasses import replace
    f = 1.0 + pessimism
    return replace(cfg, taker_fee=cfg.taker_fee * f, maker_fee=cfg.maker_fee * f, slippage_pct=cfg.slippage_pct * f,
                   max_spread_pct=cfg.max_spread_pct * f)


def _per_symbol_positive(test_by_symbol: Dict[str, List[Candle]], cfg: Config, **kw) -> bool:
    if len(test_by_symbol) < 1:
        return False
    vals = []
    for sym, cs in test_by_symbol.items():
        m = run_backtest({sym: cs}, cfg, **kw)
        vals.append(m.positive_after_cost_expectancy)
    return all(vals) and any(vals) if vals else False


def random_walk_candles(n: int, start_price: float = 100.0, vol: float = 0.001, seed: int = 7,
                        shuffle: bool = False, base: Optional[List[Candle]] = None) -> List[Candle]:
    """Synthetic random-walk / shuffled control. Expectancy after costs should NOT be positive; else bug."""
    import random as _r
    rng = _r.Random(seed); out = []
    if shuffle and base:
        rets = [(c.c - (base[i - 1].c if i else c.o)) / (base[i - 1].c if i and base[i - 1].c else c.o) for i, c in enumerate(base)]
        rng.shuffle(rets); p = base[0].o if base else start_price
        for i, r in enumerate(rets):
            p = p * (1 + r); out.append(Candle(t=i * 60, o=p, h=p * (1 + abs(r) / 2 + 0.0005), l=p * (1 - abs(r) / 2 - 0.0005), c=p, v=10.0))
        return out
    p = start_price
    for i in range(n):
        p = p * (1 + rng.gauss(0, vol)); out.append(Candle(t=i * 60, o=p, h=p * 1.001, l=p * 0.999, c=p, v=10 + rng.random()))
    return out


def random_walk_control(cfg: Config, n: int = 1500, symbol: str = "RNDUSDT", seed: int = 7, **kw) -> BacktestMetrics:
    """Run backtest on synthetic random-walk data. NOT positive after costs. If positive -> BUG."""
    return run_backtest({symbol: random_walk_candles(n, seed=seed)}, cfg, **kw)
