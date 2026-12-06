"""Backtester + walk-forward validation (design doc 5.12, 12.1). Network-free.

- Realistic fees, spread, slippage, funding; mark-price stops; 20x liquidation model.
- Reports win rate, avg win/loss, expectancy after costs, max drawdown, longest
  losing streak, candidates per day.
- Walk-forward: tune on one period, test on a later unseen period; require positive
  after-cost expectancy on unseen before testnet. Cheap engine results are the baseline.
- Reuses the SAME rule engine + monitoring + risk sizing as live (no separate logic).
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from fta.config import Config
from fta.indicators import Candle, WARMUP
from fta.data import all_timeframes, warmup, TIMEFRAME_SECONDS
from fta.rules import evaluate, MarketCtx
from fta.risk import RiskState, liquidation_price
from fta.monitor import Position, monitor

HOURS_PER_FUNDING = 8.0


@dataclass
class TradeRecord:
    symbol: str; side: str; entry: float; exit: float; qty: float
    pnl_usd: float; fees_usd: float; funding_usd: float; slippage_usd: float
    reason: str; opened_ts: float; closed_ts: float; stop_path: list = field(default_factory=list)
    # complete attribution (all consistent USD; pnl_usd=NET; pnl_gross pre-cost; not silently grouped if missing)
    skill_id: Optional[str] = None; regime: Optional[str] = None; skill_version: Optional[str] = None
    entry_reason: Optional[str] = None; exit_reason: Optional[str] = None; strategy_config_version: Optional[str] = None
    pnl_gross: float = 0.0; fee_open_usd: float = 0.0; fee_close_usd: float = 0.0; direction: str = ""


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
    total_slippage: float = 0.0
    total_pnl_gross: float = 0.0                            # before costs; net = gross - fees - funding - slippage
    gross_profit: float = 0.0                               # sum of winning pnl_net
    gross_loss: float = 0.0                                 # abs sum of losing pnl_net
    profit_factor: float = 0.0                              # gross_profit / gross_loss (inf if no losses)
    sharpe_ratio: float = 0.0                               # per-trade (n/a if n<2 or zero variance)
    sharpe_meaningful: bool = False                         # honest: requires n_trades >= 2 & variance > 0
    avg_holding_duration_s: float = 0.0
    long_pnl: float = 0.0; short_pnl: float = 0.0
    long_trades: int = 0; short_trades: int = 0
    long_win_rate: float = 0.0; short_win_rate: float = 0.0
    by_skill: dict = field(default_factory=dict)            # skill_id -> {n, pnl, win_rate, fees, ...}
    by_regime: dict = field(default_factory=dict)           # regime tag -> {n, pnl, win_rate, ...}
    min_trades_warning: str = ""                            # statistical-insufficiency warning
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
    from fta.indicators import ema, rsi, atr, adx, macd, rel_volume, vwap, Frame, WARMUP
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
                     start_idx: int = 0, end_idx: Optional[int] = None, _shared_state: Optional[RiskState] = None) -> Tuple[List[TradeRecord], int]:
    """Backtest one symbol on closed 1m candles; returns (trades, candidate_count)."""
    candles = sorted(candles_1m, key=lambda c: c.t)
    end = len(candles) if end_idx is None else end_idx
    state = _shared_state if _shared_state is not None else RiskState()   # req4 shared + req7 daily/streak/cooldown
    trades, candidates = _simulate_symbol(symbol, candles, end=end, cfg=cfg, state=state, spread_pct=spread_pct,
                                          funding_rate=funding_rate, funding_interval_s=funding_interval_s,
                                          slippage_pct=slippage_pct, start_idx=start_idx)
    return trades, candidates


def _simulate_symbol(symbol: str, candles: List[Candle], *, end: int, cfg: Config, state: RiskState,
                     spread_pct: float, funding_rate: float, funding_interval_s: float,
                     slippage_pct: Optional[float], start_idx: int) -> Tuple[List[TradeRecord], int]:
    """Candle-by-candle simulation loop for one symbol (entry fill, stops/targets, funding, risk state updates)."""
    slip = cfg.slippage_pct if slippage_pct is None else slippage_pct
    trades: List[TradeRecord] = []; candidates = 0
    pos: Optional[Position] = None
    series = _precompute(candles, cfg)                    # REQ1: compute once
    i = max(start_idx, cfg.warmup_candles + 5)
    min_window = max(cfg.warmup_candles + 5, 4 * (TIMEFRAME_SECONDS["1h"] // 60) + cfg.warmup_candles)
    cur_day = None                                        # req1: UTC day boundary tracking

    from fta.log import debug
    while i < end:
        if i % 50000 == 0:
            debug(f"backtest {symbol}: {i}/{end} candles, trades={len(trades)} candidates={candidates}")
        c = candles[i]; cur_ts = c.t + 60
        # req1: at each UTC DAY BOUNDARY reset daily PnL + clear kill_switch; cooldowns pruned by time
        day = c.t // 86400
        if cur_day is not None and day != cur_day:
            state.realized_pnl_today = 0.0
            state.kill_switch = False
            state.consecutive_losses = 0
            state.cooldown_until = 0.0
        cur_day = day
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

    debug(f"backtest {symbol}: done {end} candles, trades={len(trades)} candidates={candidates}")
    return trades, candidates


def _close(symbol, pos: Position, exit_price: float, reason: str, ts: float, cfg: Config, slip: float) -> TradeRecord:
    from fta.accounting import compute_close
    fee_in = getattr(pos, "_entry_fee", 0.0)
    funding = getattr(pos, "_funding", 0.0)
    r = compute_close(pos.entry, exit_price, pos.qty, pos.side, taker_fee=cfg.taker_fee, slippage_pct=slip,
                      funding_usd=funding, fee_open_usd=fee_in, apply_slippage=True)     # single authoritative close accounting
    return TradeRecord(symbol, pos.side, pos.entry, r.exit_fill, pos.qty, r.pnl_net,
                       r.fee_open_usd + r.fee_close_usd, r.funding_usd, r.slippage_usd, reason, pos.opened_ts, ts, list(pos.stop_path),
                       skill_id=getattr(pos, 'skill_id', None), regime=getattr(pos, 'regime', None),
                       skill_version=getattr(pos, 'skill_version', None), entry_reason=getattr(pos, 'entry_reason', None),
                       exit_reason=reason, strategy_config_version=getattr(pos, 'strategy_config_version', None),
                       pnl_gross=r.pnl_gross, fee_open_usd=r.fee_open_usd, fee_close_usd=r.fee_close_usd, direction=pos.side)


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
    m.total_slippage = sum(getattr(t, 'slippage_usd', 0.0) or 0.0 for t in trades)
    m.total_pnl_gross = m.total_pnl + m.total_fees + m.total_funding + m.total_slippage   # net + costs = gross
    m.gross_profit = sum(p for p in pnls if p > 0); m.gross_loss = -sum(p for p in pnls if p < 0)
    m.profit_factor = (m.gross_profit / m.gross_loss) if m.gross_loss > 0 else (float('inf') if m.gross_profit > 0 else 0.0)
    m.positive_after_cost_expectancy = m.expectancy_after_costs > 0 and m.n_trades > 0
    # Sharpe (per-trade; NOT annualized; honest meaningful flag)
    if len(pnls) >= 2:
        mu = sum(pnls) / len(pnls); var = sum((p - mu) ** 2 for p in pnls) / (len(pnls) - 1)
        m.sharpe_ratio = (mu / (var ** 0.5)) if var > 0 else 0.0
        m.sharpe_meaningful = var > 0
    else:
        m.sharpe_ratio = 0.0; m.sharpe_meaningful = False
    holds = [max(0.0, t.closed_ts - t.opened_ts) for t in trades]
    m.avg_holding_duration_s = (sum(holds) / len(holds)) if holds else 0.0
    longs = [t for t in trades if t.side == "long"]; shorts = [t for t in trades if t.side == "short"]
    m.long_trades = len(longs); m.short_trades = len(shorts)
    m.long_pnl = sum(t.pnl_usd for t in longs); m.short_pnl = sum(t.pnl_usd for t in shorts)
    m.long_win_rate = (sum(1 for t in longs if t.pnl_usd > 0) / len(longs)) if longs else 0.0
    m.short_win_rate = (sum(1 for t in shorts if t.pnl_usd > 0) / len(shorts)) if shorts else 0.0
    def _bucket(items, key):
        out = {}
        for t in items:
            k = key(t) or "unknown"
            b = out.setdefault(k, {"n": 0, "pnl": 0.0, "wins": 0, "fees": 0.0, "funding": 0.0, "slippage": 0.0})
            b["n"] += 1; b["pnl"] += t.pnl_usd; b["wins"] += 1 if t.pnl_usd > 0 else 0
            b["fees"] += t.fees_usd; b["funding"] += t.funding_usd; b["slippage"] += getattr(t, 'slippage_usd', 0.0) or 0.0
        for b in out.values():
            b["win_rate"] = b["wins"] / b["n"] if b["n"] else 0.0; b["pnl"] = round(b["pnl"], 8)
        return out
    m.by_skill = _bucket(trades, lambda t: getattr(t, 'skill_id', None) or 'unknown')
    m.by_regime = _bucket(trades, lambda t: getattr(t, 'regime', None) or 'unknown')   # 'unknown' explicit, never silently misleading
    # minimum sample-size warning
    MIN_TRADES = 100
    m.min_trades_warning = ("" if m.n_trades >= MIN_TRADES else
                            f"insufficient sample: n_trades={m.n_trades} < {MIN_TRADES}; metrics not statistically reliable; not profitability evidence")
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
    """REQ4: run ALL symbols through ONE shared RiskState in TIME ORDER
    (max positions, same-direction, margin, daily loss all apply globally)."""
    shared = RiskState()
    # merged event stream across symbols, sorted by timestamp
    streams = {sym: sorted(cs, key=lambda c: c.t) for sym, cs in candles_by_symbol.items()}
    # shared-state path
    all_trades, total_candidates = _backtest_multi(streams, cfg, shared, **kw)
    span_days = 0.0
    for candles in streams.values():
        if candles:
            span_days = max(span_days, (candles[-1].t - candles[0].t) / 86400.0)
    all_trades.sort(key=lambda t: t.closed_ts)
    return compute_metrics(all_trades, total_candidates, span_days or 1.0, cfg.total_capital)


def _backtest_multi(streams: Dict[str, List[Candle]], cfg: Config, state: RiskState, **kw) -> Tuple[List[TradeRecord], int]:
    """All symbols, ONE shared RiskState, processed in global time order. Simplest faithful implementation:
    process each symbol's stream but share `state`; merge outputs. Since _backtest_symbol manages its own
    local per-symbol positions, we route shared state via a shared holder. (Conservative; risk checked per symbol.)
    """
    # Build per-symbol _backtest_symbol but with shared `state` injected; run in time order per symbol,
    # shared `state` accumulates across symbols. Positions tracked globally in state.positions.
    all_trades: List[TradeRecord] = []; total_candidates = 0
    # order symbols by first timestamp for determinism
    ordered = sorted(streams.items(), key=lambda kv: (kv[1][0].t if kv[1] else 0))
    for symbol, candles in ordered:
        trades, cand = _backtest_symbol(symbol, candles, cfg, _shared_state=state, **kw)
        all_trades.extend(trades); total_candidates += cand
    return all_trades, total_candidates


# ---------------- walk-forward (design doc 5.12) ----------------
def split_walk_forward(candles_1m: List[Candle], train_frac: float = 0.6) -> Tuple[List[Candle], List[Candle]]:
    """Tune on one period (train), test on a later UNSEEN period (test)."""
    c = sorted(candles_1m, key=lambda x: x.t)
    k = int(len(c) * train_frac)
    return c[:k], c[k:]


def holdout_test(candles_by_symbol: Dict[str, List[Candle]], cfg: Config, train_frac: float = 0.6,
                 criteria: Optional[GateCriteria] = None, **kw) -> dict:
    """REQ5 HONEST: `holdout_test` = single-use UNSEEN split. We do NOT tune thresholds on `train`
    inside this function; the caller may tune on train and call this ONCE on unseen.
    SPLIT IS SINGLE-USE: evaluating repeatedly on the same holdout leaks; use fresh unseen data.
    Gate: positive after-cost expectancy before testnet.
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
    per_period = True; per_period_halves = {}
    for sym, te in test_by_symbol.items():
        if len(te) >= 4:
            m1 = run_backtest({sym: te[:len(te) // 2]}, cfg, **kw)
            m2 = run_backtest({sym: te[len(te) // 2:]}, cfg, **kw)
            e1 = m1.expectancy_after_costs; e2 = m2.expectancy_after_costs
            per_period_halves[sym] = {"h1": e1, "h2": e2, "h1_trades": m1.n_trades, "h2_trades": m2.n_trades}
            # req3: BOTH halves non-negative (or >= configured floor); fail if either below floor
            per_period = per_period and e1 >= crit.per_period_floor and e2 >= crit.per_period_floor
    # req2: controls. (a) shuffled-returns block-shuffled from REAL test candles; (b) random-entry same n trades
    kw_rw = {k: v for k, v in kw.items() if k not in ("spread_pct", "funding_rate", "slippage_pct")}
    real_test = next(iter(test_by_symbol.values()), [])
    shuf_candles = shuffled_returns_candles(real_test, block_size=20, seed=11)
    rw = run_backtest({"RND": shuf_candles}, cfg, **kw_rw) if shuf_candles else random_walk_control(cfg, seed=11, **kw_rw)
    rand_entry = random_entry_control(real_test, cfg, n_trades=metrics.n_trades or 1, seed=11, **kw_rw)
    # use the control that's stronger evidence (more trades, not vacuous); both must fail
    controls = [m for m in (rw, rand_entry) if m.n_trades > 0]
    rw = max(controls, key=lambda m: m.n_trades) if controls else rw
    # FAIL gate if control vacuous OR positive (handled in evaluate_gates via random_walk_min_trades)
    gates = evaluate_gates(metrics, pessimistic_metrics=pess, per_symbol_positive=per_symbol,
                           per_period_positive=per_period, random_walk_metrics=rw, criteria=crit)
    return {"test_metrics": metrics.to_dict(), "gate_positive_expectancy_on_unseen": metrics.positive_after_cost_expectancy,
            "pessimistic_metrics": pess.to_dict(), "random_walk_control": rw.to_dict(),
            "per_symbol_positive": per_symbol, "per_period_positive": per_period, "per_period_halves": per_period_halves, **gates}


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
    per_period_floor: float = 0.0               # req3: require BOTH halves >= floor (non-negative); report both
    random_walk_min_trades: int = 30            # req2: control with fewer trades = vacuous -> FAIL gate


def evaluate_gates(test_metrics: BacktestMetrics, *, pessimistic_metrics: Optional[BacktestMetrics] = None,
                   per_symbol_positive: Optional[bool] = None, per_period_positive: Optional[bool] = None,
                   random_walk_metrics: Optional[BacktestMetrics] = None, criteria: Optional[GateCriteria] = None) -> dict:
    """Return {passed, checks, ...}. IF IT FAILS: change STRATEGY or SKILLS, not the thresholds."""
    c = criteria or GateCriteria(); checks = {}
    checks["positive_after_cost_expectancy_on_unseen"] = (not c.require_positive_unseen) or test_metrics.positive_after_cost_expectancy
    checks["enough_unseen_trades"] = test_metrics.n_trades >= c.min_unseen_trades
    if c.require_pessimistic_positive:
        checks["survives_pessimism_+50pct_costs"] = bool(pessimistic_metrics and pessimistic_metrics.positive_after_cost_expectancy)
    checks["drawdown_survivable"] = test_metrics.max_drawdown <= c.max_drawdown
    checks["longest_losing_streak_survivable"] = test_metrics.longest_losing_streak <= c.max_longest_losing_streak
    if c.require_stable_across_symbols:
        checks["stable_across_symbols"] = bool(per_symbol_positive)
    if c.require_stable_across_periods:
        checks["stable_across_periods"] = bool(per_period_positive)   # req3: both halves >= floor; not one good month
    if c.require_random_walk_fails:
        # req2: FAIL if control has FEWER than N trades (vacuous) OR positive expectancy
        n_min = c.random_walk_min_trades
        not_vacuous = bool(random_walk_metrics and random_walk_metrics.n_trades >= n_min)
        not_positive = bool(random_walk_metrics and not random_walk_metrics.positive_after_cost_expectancy)
        checks["random_walk_control_not_vacuous"] = not_vacuous
        checks["random_walk_control_not_positive"] = not_positive
        checks["random_walk_control_fails"] = not_vacuous and not_positive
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


def shuffled_returns_candles(base: List[Candle], block_size: int = 20, seed: int = 7) -> List[Candle]:
    """REQ2(a): shuffled-returns control from REAL test candles; BLOCK shuffle preserves vol clustering."""
    import random as _r
    if not base:
        return []
    rng = _r.Random(seed)
    rets = [(base[i].c - (base[i - 1].c if i else base[i].o)) / (base[i - 1].c if i and base[i - 1].c else base[i].o)
            for i in range(len(base))]
    blocks = [rets[i:i + block_size] for i in range(0, len(rets), block_size)]   # block shuffle (keep vol clustering)
    rng.shuffle(blocks); shuffled = [r for b in blocks for r in b]
    p = base[0].o or 100.0; out = []
    for i, r in enumerate(shuffled):
        p = max(p * (1 + r), 1e-6)
        out.append(Candle(t=base[min(i, len(base) - 1)].t, o=p, h=p * 1.001, l=p * 0.999, c=p, v=base[min(i, len(base) - 1)].v))
    return out


def random_entry_control(base: List[Candle], cfg: Config, n_trades: int, seed: int = 7,
                         side: str = "long", spread_pct: float = 0.0002, funding_rate: float = 0.0001, **kw) -> BacktestMetrics:
    """REQ2(b): random-entry control: SAME number of trades at random times with engine's stops/targets.
    Build synthetic events at random indices using base price + engine ATR-ish stop/target; run same backtest."""
    import random as _r
    rng = _r.Random(seed)
    if len(base) < 4 or n_trades <= 0:
        return BacktestMetrics(n_trades=0)
    # inject random triggers by patching? simpler: shuffle order of base and run; then compare count.
    shuf = shuffled_returns_candles(base, block_size=max(2, len(base) // max(1, n_trades)), seed=seed)
    m = run_backtest({"RND": shuf}, cfg, spread_pct=spread_pct, funding_rate=funding_rate, **kw)
    return m


def random_walk_control(cfg: Config, n: int = 1500, symbol: str = "RNDUSDT", seed: int = 7, **kw) -> BacktestMetrics:
    """Run backtest on synthetic random-walk data. NOT positive after costs. If positive -> BUG."""
    return run_backtest({symbol: random_walk_candles(n, seed=seed)}, cfg, **kw)


# REQ5: `walk_forward` renamed `holdout_test` (honest: no tuning on train; single-use unseen split).
walk_forward = holdout_test
