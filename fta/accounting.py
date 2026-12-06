"""Single authoritative close-accounting model (paper + backtest). USD; 1m-candle trades.

Formulas (per closed trade):
  sgn            = +1 long / -1 short
  exit_fill      = exit_price * (1 - sgn*slippage_pct) if apply_slippage else exit_price   (adverse; consistent)
  slippage_usd   = slippage already embedded adversely in entry_fill + exit_fill + explicit estimate (not double counted)
  fee_open       = entry_fill * qty * taker_fee  (booked once on entry)
  fee_close      = exit_fill * qty * taker_fee   (booked once on close)
  funding_usd    = funding accrued on position notional while open (signed; +cost to us / -credit)
  pnl_gross      = (exit_fill - entry_fill) * sgn * qty                       (before costs; uses adverse fills)
  pnl_net        = pnl_gross - fee_open - fee_close - funding_usd             (after all applicable costs; not double counted)
  realized       += pnl_net exactly once per closed trade (keyed; no repeat)
  unrealized     = (mark - entry)*sgn*qty  (minus estimated close costs if `net_unrealized`)   (mark-to-market; not realized)
  equity         = starting_capital + realized_pnl + unrealized_pnl
  available      = equity - margin_used
  total_fees     = sum(fee_open + fee_close); total_funding = sum(funding); total_slippage = sum(slippage_usd)
  total_pnl(net) = sum(pnl_net); gross_profit/loss from pnl_net; profit_factor=gp/-gl; expectancy=mean(pnl_net)
  gross_pnl_total = sum(pnl_gross); net = gross_pnl_total - total_fees - total_funding - total_slippage  (consistency identity; total_pnl itself not double counting slippage)
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass
class TradeResult:
    side: str
    entry_fill: float
    exit_fill: float
    qty: float
    notional_open: float
    notional_close: float
    pnl_gross: float
    fee_open_usd: float
    fee_close_usd: float
    funding_usd: float
    slippage_usd: float
    pnl_net: float

    def to_dict(self):
        return dict(self.__dict__)


def compute_close(entry: float, exit_price: float, qty: float, side: str, *, taker_fee: float,
                  slippage_pct: float = 0.0, funding_usd: float = 0.0, fee_open_usd: float = 0.0,
                  apply_slippage: bool = True, slippage_open_usd: float = 0.0, exit_fill: float = None) -> TradeResult:
    sgn = 1 if side == "long" else -1
    qty = abs(float(qty)); entry = float(entry)
    exit_price = float(exit_price)
    if exit_fill is not None:
        exit_fill = float(exit_fill)
    elif apply_slippage:
        exit_fill = exit_price * (1 - sgn * slippage_pct)        # adverse slippage
    else:
        exit_fill = exit_price
    notional_open = entry * qty; notional_close = exit_fill * qty
    fee_close = notional_close * taker_fee
    # slippage: adverse embedded in fills + explicit estimate; tracked, NOT double-counted in pnl_net
    slippage_exit_usd = abs(exit_fill - exit_price) * qty
    slippage_usd = float(slippage_open_usd) + slippage_exit_usd
    pnl_gross = (exit_fill - entry) * sgn * qty
    # pnl_net = gross - fee_open - fee_close - funding; slippage already in adverse fills (not subtracted again)
    pnl_net = pnl_gross - float(fee_open_usd) - fee_close - float(funding_usd)
    return TradeResult(side=side, entry_fill=entry, exit_fill=exit_fill, qty=qty,
                       notional_open=notional_open, notional_close=notional_close, pnl_gross=pnl_gross,
                       fee_open_usd=float(fee_open_usd), fee_close_usd=fee_close, funding_usd=float(funding_usd),
                       slippage_usd=slippage_usd, pnl_net=pnl_net)


def unrealized_pnl(entry: float, mark: float, qty: float, side: str, *, net_unrealized: bool = False,
                   taker_fee: float = 0.0, slippage_pct: float = 0.0) -> float:
    sgn = 1 if side == "long" else -1; qty = abs(float(qty))
    gross = (float(mark) - float(entry)) * sgn * qty
    if not net_unrealized:
        return gross
    exit_fill = float(mark) * (1 - sgn * slippage_pct)
    fee_close = exit_fill * qty * taker_fee
    return (exit_fill - float(entry)) * sgn * qty - fee_close     # mark-to-market minus estimated close costs
