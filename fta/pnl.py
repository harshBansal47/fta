"""Intraday profit & loss of RUNNING trades + estimated per-trade change.

"Profit & loss of running trades in a day" = REALIZED PnL so far today (closed) + UNREALIZED PnL
on currently OPEN positions, with a count of open trades, in USD (and % of capital). 

"assume estimated changes 0.4% of every trade" = for each running (open) trade, add an ESTIMATED
change of `assumed_change_pct` (default **0.004 = 0.4%**) applied to that trade's notional, so a
provisional PnL can be shown without needing a live mark price. 

Pure; no risk decision. Displayed in CLI + web GUI. Never used to size/open/protect.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Iterable, List, Optional

ASSUMED_CHANGE_PCT_DEFAULT = 0.004          # 0.4% per trade (assumed/estimated)


def _notional(qty: float, entry: float) -> float:
    return abs(qty) * entry


def unrealized_pnl(pos, price: Optional[float] = None) -> float:
    """Real unrealized PnL in USD if `price` given; else 0 (use `estimated_pnl` for the 0.4% assumption)."""
    if price is None:
        return 0.0
    sgn = 1.0 if getattr(pos, "side", "long") == "long" else -1.0
    return (price - pos.entry) * pos.qty * sgn


def estimated_pnl(pos, assumed_change_pct: float = ASSUMED_CHANGE_PCT_DEFAULT, direction: int = 1) -> float:
    """ASSUMED/ESTIMATED PnL for a running trade: `assumed_change_pct` of NOTIONAL, in `direction`.
    direction=+1 -> assume favorable +0.4%; -1 -> assume adverse -0.4%; `direction=0`->0.
    Not a prediction; a display assumption. Notional = |qty|*entry."""
    if direction == 0:
        return 0.0
    # `direction` is relative to the trade: +1 = assumed FAVORABLE change (price moves your way),
    # -1 = assumed ADVERSE; magnitude = `assumed_change_pct` of NOTIONAL. Side already accounts for long/short PnL sign.
    return _notional(pos.qty, pos.entry) * assumed_change_pct * direction


@dataclass
class TradePnl:
    symbol: str
    side: str
    qty: float
    entry: float
    margin: float
    notional: float
    current_price: Optional[float] = None
    unrealized_usd: float = 0.0                 # real unrealized if current_price known else 0
    estimated_change_usd: float = 0.0           # ASSUMED +0.4% (favorable) per trade
    estimated_adverse_usd: float = 0.0          # ASSUMED -0.4% (adverse) per trade
    estimated_change_pct_of_notional: float = ASSUMED_CHANGE_PCT_DEFAULT
    unrealized_if_estimated_usd: float = 0.0    # unrealized + estimated_change (provisional)


@dataclass
class DayPnl:
    """P&L of running trades in a day + assumed per-trade change. Display only."""
    realized_pnl_today: float = 0.0             # closed-trade PnL today (USD)
    unrealized_usd: float = 0.0                 # sum real unrealized on open (if marks known)
    estimated_change_usd: float = 0.0           # sum ASSUMED +0.4% per running trade
    estimated_adverse_usd: float = 0.0          # sum ASSUMED -0.4% per running trade
    total_today_usd: float = 0.0                # realized + unrealized
    total_today_with_estimate_usd: float = 0.0  # + assumed per-trade change (provisional)
    open_trades: int = 0
    open_positions: int = 0                     # alias
    total_capital: float = 0.0
    total_today_pct: float = 0.0                # total_today / capital
    assumed_change_pct: float = ASSUMED_CHANGE_PCT_DEFAULT
    per_trade: List[TradePnl] = field(default_factory=list)

    def to_dict(self) -> dict:
        d = dict(self.__dict__); d["per_trade"] = [t.__dict__ for t in self.per_trade]; return d


def day_pnl(positions: Iterable, realized_pnl_today: float = 0.0, *, total_capital: float = 0.0,
            current_prices: Optional[dict] = None, assumed_change_pct: float = ASSUMED_CHANGE_PCT_DEFAULT,
            assumed_direction: int = 1) -> DayPnl:
    """Build DayPnl. `current_prices`: optional {symbol: mark_price} for REAL unrealized; without it,
    only realized + the assumed per-trade change are shown. `assumed_direction`: +1 favorable / -1 adverse."""
    current_prices = current_prices or {}
    trades: List[TradePnl] = []
    unrealized = 0.0; est_fav = 0.0; est_adv = 0.0
    for p in positions:
        sym = getattr(p, "symbol", "?")
        price = current_prices.get(sym)
        notional = _notional(p.qty, p.entry)
        u = unrealized_pnl(p, price)
        ef = estimated_pnl(p, assumed_change_pct, direction=1)
        ea = estimated_pnl(p, assumed_change_pct, direction=-1)
        unrealized += u; est_fav += ef; est_adv += ea
        trades.append(TradePnl(symbol=sym, side=getattr(p, "side", "long"), qty=p.qty, entry=p.entry,
                               margin=getattr(p, "margin", 0.0), notional=notional, current_price=price,
                               unrealized_usd=u,
                               estimated_change_usd=ef if assumed_direction >= 0 else ea,
                               estimated_adverse_usd=ea, estimated_change_pct_of_notional=assumed_change_pct,
                               unrealized_if_estimated_usd=u + (ef if assumed_direction >= 0 else ea)))
    chosen = est_fav if assumed_direction >= 0 else est_adv
    total = realized_pnl_today + unrealized
    n = len(trades)
    return DayPnl(realized_pnl_today=realized_pnl_today, unrealized_usd=unrealized,
                  estimated_change_usd=chosen, estimated_adverse_usd=est_adv,
                  total_today_usd=total, total_today_with_estimate_usd=total + chosen,
                  open_trades=n, open_positions=n, total_capital=total_capital,
                  total_today_pct=(total / total_capital if total_capital else 0.0),
                  assumed_change_pct=assumed_change_pct, per_trade=trades)


def day_pnl_text(dp: DayPnl) -> str:
    """One-line display for CLI."""
    sign = "+" if dp.total_today_usd >= 0 else ""
    est = "+" if dp.total_today_with_estimate_usd >= 0 else ""
    return (f"Day P&L {sign}{dp.total_today_usd:.2f} USD "
            f"(realized {dp.realized_pnl_today:.2f} + unrealized {dp.unrealized_usd:.2f}) | "
            f"open {dp.open_trades} | assumed {dp.assumed_change_pct*100:.1f}%/trade +{dp.estimated_change_usd:.2f} "
            f"=> est {est}{dp.total_today_with_estimate_usd:.2f} USD")
