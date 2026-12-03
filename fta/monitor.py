"""Position monitoring (design doc 5.8). Rules manage everything routine WITHOUT the LLM.

Once in a trade, the exchange-side stop is the safety net. Rules handle:
- move stop to breakeven + fees after a defined gain (1R);
- trail stop by ATR multiple after that, ONLY ever tightening;
- time stop: close if trade hasn't worked within N minutes;
- invalidation exit: closed-candle break of structure (5m close back through EMA50
  against trade WITH momentum);
- emergency exits handled by execution + risk, NOT the agent: stale data, WS down
  beyond limit, daily loss limit hit, kill switch.
Only AMBIGUOUS situations are escalated to the agent.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional

from .config import Config
from .risk import round_stop
from .rules import MarketCtx


@dataclass
class Position:
    symbol: str
    side: str                 # long|short
    entry: float
    stop: float               # current exchange-side stop
    target: float
    qty: float
    margin: float
    opened_ts: float
    initial_stop_distance: float
    atr5: float = 0.0
    mfe_r: float = 0.0        # max favorable excursion in R so far
    stop_at_breakeven: bool = False
    high_water: Optional[float] = None   # best price seen (long: max; short: min)
    skill_version: str = "0.1.0"
    skill_id: Optional[str] = None

    @property
    def r_unit(self) -> float:
        return self.initial_stop_distance

    def sgn(self) -> int:
        return 1 if self.side == "long" else -1


@dataclass
class MonitorResult:
    action: str               # hold | tighten_stop | exit | escalate
    new_stop: Optional[float] = None
    reason: str = ""
    escalate: bool = False    # ambiguous -> ask agent; agent can't widen/cancel protection
    notes_for_log: str = ""


def _fee_breakeven_pad(pos: Position, cfg: Config) -> float:
    """Breakeven + fees: round-trip cost (+slippage) in price terms."""
    rt = cfg.taker_fee * 2 + cfg.slippage_pct
    return pos.entry * rt


def monitor(pos: Position, price: float, f5, ctx: MarketCtx, cfg: Config, now: float,
            state=None, tick: float = 0.0, last_adverse_candle: Optional[dict] = None) -> MonitorResult:
    """Evaluate one open position on a (closed-candle) update + live price. Stop only ever tightens."""
    sgn = pos.sgn()
    # ---- emergency exits (execution + risk, NOT agent) ----
    if ctx.now - ctx.last_candle_close_ts > cfg.max_data_age_s:
        return MonitorResult("exit", reason="stale_data")
    if not ctx.ws_healthy:
        return MonitorResult("exit", reason="ws_down_emergency")
    if now - ctx.last_candle_close_ts > cfg.ws_max_reconnect_gap_s and not ctx.ws_healthy:
        return MonitorResult("exit", reason="ws_gap_emergency")
    if state is not None:
        if state.kill_switch or cfg.kill_switch:
            return MonitorResult("exit", reason="kill_switch")
        if state.realized_pnl_today <= -cfg.daily_loss_limit_pct * cfg.total_capital:
            return MonitorResult("exit", reason="daily_loss_limit")
    # NOTE (req2): `halted` blocks NEW ENTRIES only (risk.can_open / hard_gates); it does NOT stop
    # auditing / protecting / tightening / flattening OWN open positions. kill_switch is separate (emergency).

    # update favorable excursion
    favorable = (price - pos.entry) * sgn
    r_unit = pos.r_unit if pos.r_unit > 0 else 1e-9
    pos.mfe_r = max(pos.mfe_r, favorable / r_unit)
    if pos.high_water is None:
        pos.high_water = price
    pos.high_water = max(pos.high_water, price) if pos.side == "long" else min(pos.high_water, price)

    # ---- invalidation exit (closed-candle break of structure WITH momentum) ----
    if f5 is not None and cfg.invalidation_use_momentum:
        atr5 = f5.atr
        pos.atr5 = atr5
        if pos.side == "long":
            broke = f5.close < f5.ema50
            momentum = f5.hist < f5.hist_prev
        else:
            broke = f5.close > f5.ema50
            momentum = f5.hist > f5.hist_prev
        if broke and momentum:
            return MonitorResult("exit", reason="invalidation_structure_break")

    # ---- time stop: close if trade hasn't worked within N minutes ----
    age_min = (now - pos.opened_ts) / 60.0
    worked = pos.mfe_r >= cfg.time_stop_min_r or pos.stop_at_breakeven
    if age_min >= cfg.time_stop_min and not worked:
        return MonitorResult("exit", reason="time_stop")

    # ---- breakeven after +1R, then ATR trailing; ONLY tighten ----
    new_stop = pos.stop
    reason = ""
    if pos.mfe_r >= cfg.breakeven_trigger_r:
        pad = _fee_breakeven_pad(pos, cfg)
        be = pos.entry + sgn * pad                       # breakeven + fees
        if not pos.stop_at_breakeven:
            if (pos.side == "long" and be > pos.stop) or (pos.side == "short" and be < pos.stop):
                new_stop = be; reason = "breakeven_plus_fees"; pos.stop_at_breakeven = True
        # trail by ATR multiple after breakeven, only tightening
        atr5 = (f5.atr if f5 is not None else pos.atr5)
        trail_ref = pos.high_water if pos.high_water is not None else price
        trail = trail_ref - sgn * cfg.trail_atr_mult * atr5
        if (pos.side == "long" and trail > new_stop) or (pos.side == "short" and trail < new_stop):
            new_stop = trail; reason = reason or "atr_trailing"
    if tick:
        new_stop = round_stop(new_stop, pos.side, tick)
    # never widen; keep current stop if rounding would loosen
    tighter = (pos.side == "long" and new_stop > pos.stop) or (pos.side == "short" and new_stop < pos.stop)
    if not tighter:
        return MonitorResult("hold", reason="no_change")
    # keep stop on correct side of price (never cross current price)
    if (pos.side == "long" and new_stop >= price) or (pos.side == "short" and new_stop <= price):
        return MonitorResult("hold", reason="stop_would_cross_price")
    return MonitorResult("tighten_stop", new_stop=new_stop, reason=reason or "tighten")


def is_ambiguous_near_target(pos: Position, price: float, mixed_signal: bool) -> bool:
    """Only ambiguous situations escalated to agent (doc 5.8): mixed signal near target, ..."""
    near_target = abs(price - pos.target) <= pos.r_unit * 0.25
    return near_target and mixed_signal


def is_large_adverse_not_stopped(pos: Position, price: float) -> bool:
    """...or a large adverse candle that has not yet hit the stop."""
    adverse = (pos.entry - price) * pos.sgn()
    not_stopped = (pos.side == "long" and price > pos.stop) or (pos.side == "short" and price < pos.stop)
    return adverse >= pos.r_unit * 0.75 and not_stopped
