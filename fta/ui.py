"""UI input interpretation + preview (design doc 3). Pure helpers; the desktop app binds these.

Inputs: Coins (validated vs exchangeInfo + brackets before start), Total capital
(max wallet; never exceeded), Amount per trade (= MARGIN; notional = margin*20;
UI shows both), Stoploss single number = MAX tolerated loss per trade price %
(UI shows equivalent margin loss = price% * leverage). Suggested extras with safe
defaults: max concurrent positions, daily loss limit, daily API budget,
testnet/live toggle. UI also shows live positions/PnL, cost-vs-realized panel,
kill switch (doc 4, 10).
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, List, Optional

from fta.config import Config


@dataclass
class UiPreview:
    margin_per_trade: float
    notional_per_trade: float            # margin * leverage; UI shows both
    leverage: int
    ui_stop_pct: float                   # price %
    margin_loss_on_stop_pct: float       # equivalent loss on margin = price% * leverage
    margin_loss_on_stop_usd: float
    internal_stop_note: str = "Internal stop is variable (ATR-based), always inside this cap; agent can only tighten."


def stoploss_preview(cfg: Config) -> UiPreview:
    return UiPreview(
        margin_per_trade=cfg.margin_per_trade,
        notional_per_trade=cfg.notional_per_trade(),
        leverage=cfg.leverage,
        ui_stop_pct=cfg.ui_stop_pct * 100.0,                 # show as %
        margin_loss_on_stop_pct=cfg.margin_loss_pct_on_stop() * 100.0,
        margin_loss_on_stop_usd=cfg.margin_per_trade * cfg.margin_loss_pct_on_stop(),
    )


def validate_inputs(cfg: Config, symbols_validator: Optional[Callable[[str], bool]] = None) -> List[str]:
    """Validate UI inputs before start (doc 3). Returns list of problems (empty = ok)."""
    problems = []
    if not isinstance(cfg.leverage, int) or isinstance(cfg.leverage, bool) or not (5 <= cfg.leverage <= 100):
        problems.append("leverage must be an integer in 5..100")
    if cfg.margin_mode not in ("isolated", "cross"):
        problems.append("margin_mode must be isolated or cross")
    if cfg.position_mode != "one_way":
        problems.append("position mode must be one_way")
    if cfg.total_capital <= 0:
        problems.append("total_capital must be > 0")
    if cfg.margin_per_trade <= 0 or cfg.margin_per_trade > cfg.total_capital:
        problems.append("amount per trade (margin) invalid")
    if not (0 < cfg.ui_stop_pct < 1):
        problems.append("stoploss must be 0<x<1 price fraction")
    # a stop wider than 40% of the distance to liquidation can never be traded (risk manager rejects it)
    max_stop = cfg.max_stop_liq_fraction * (1.0 / cfg.leverage - cfg.maint_margin_rate)
    if cfg.ui_stop_pct > max_stop + 1e-12:
        problems.append(f"stoploss {cfg.ui_stop_pct * 100:.2f}% is too wide: max is {max_stop * 100:.2f}% "
                        f"({cfg.max_stop_liq_fraction * 100:.0f}% of the distance to liquidation)")
    # margin per trade * max concurrent + buffer <= total capital
    if cfg.margin_per_trade * cfg.max_positions > cfg.total_capital * cfg.max_margin_fraction + 1e-9:
        problems.append("amount per trade * max positions exceeds max margin in use")
    if symbols_validator is not None:
        for s in cfg.symbols:
            if not symbols_validator(s):
                problems.append(f"symbol not tradable / configured leverage unsupported at size: {s}")
    return problems


def cost_vs_pnl_panel(spent_usd: float, realized_net_pnl_usd: float) -> dict:
    """Live cost vs realized PnL panel (doc 10)."""
    return {"llm_spend_usd": round(spent_usd, 4), "realized_net_pnl_usd": round(realized_net_pnl_usd, 2),
            "net_after_agent_cost_usd": round(realized_net_pnl_usd - spent_usd, 2)}
