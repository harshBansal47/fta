"""Situation analysis (appended requirement 4).

Plain code builds a Situation VECTOR on every closed 1m candle per symbol + derives
deterministic situation TAGS. Used by the skill selector. No LLM. No code execution.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional

from fta.rules import MarketCtx, regime
from fta.config import Config

# sessions (UTC hours) — for skill `applies_when`
def session_of(ts: float) -> str:
    h = (int(ts // 3600) % 24)
    if 0 <= h < 8:
        return "asia"
    if 8 <= h < 13:
        return "europe"
    return "us"


@dataclass
class Situation:
    symbol: str
    ts: float
    regime: Optional[str] = None             # long|short|None
    adx_1h: float = 0.0
    adx_15m: float = 0.0
    atr_percentile: float = 50.0             # ATR vs own last ~7d
    atr_ratio: float = 1.0
    rel_vol: float = 1.0
    dist_ema20_15m: float = 0.0
    dist_ema50_15m: float = 0.0
    dist_ema20_5m: float = 0.0
    dist_ema50_5m: float = 0.0
    rsi_state: str = "neutral"               # oversold|pullback|neutral|overbought
    macd_hist_state: str = "flat"            # rising|falling|positive|negative|flat
    funding_rate: float = 0.0
    secs_to_funding: float = 0.0
    spread_pct: float = 0.0
    session: str = "us"
    trend_1d_agrees: bool = True
    trend_1w_agrees: bool = True
    symbol_streak: int = 0                   # +wins / -losses recent streak for this symbol
    skill_perf: Dict[str, float] = field(default_factory=dict)   # recent expectancy per active skill
    tags: List[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        return self.__dict__.copy()


def _rsi_state(rsi: float, side: Optional[str]) -> str:
    if rsi < 30:
        return "oversold"
    if rsi > 70:
        return "overbought"
    if side == "long" and rsi < 45:
        return "pullback"
    if side == "short" and rsi > 55:
        return "pullback"
    return "neutral"


def _hist_state(hist: float, hist_prev: float) -> str:
    parts = []
    parts.append("rising" if hist > hist_prev else "falling" if hist < hist_prev else "flat")
    if hist > 0:
        parts.append("positive")
    elif hist < 0:
        parts.append("negative")
    return "_".join(parts) or "flat"


def build_situation(symbol: str, frames: dict, ctx: MarketCtx, cfg: Config, *,
                    symbol_streak: int = 0, skill_perf: Optional[Dict[str, float]] = None,
                    atr_history: Optional[List[float]] = None) -> Situation:
    f1m = frames.get("1m"); f5 = frames.get("5m"); f15 = frames.get("15m"); f1h = frames.get("1h"); f4h = frames.get("4h")
    side = regime(f4h, f1h, cfg) if (f4h and f1h) else None

    def dist(f, ema):
        if f is None or ema in (0, None) or f.close == 0:
            return 0.0
        e = getattr(f, ema, 0.0)
        return (f.close - e) / f.close if e else 0.0

    atr_pct = 50.0
    if atr_history and f5 is not None:
        xs = sorted(atr_history + [f5.atr])
        atr_pct = 100.0 * sum(1 for x in xs if x <= f5.atr) / len(xs)
    atr_ratio = f1m.atr_ratio if f1m else 1.0

    trend_1d = True; trend_1w = True
    f1d = frames.get("1d"); f1w = frames.get("1w")
    if side and f1d:
        trend_1d = (f1d.close > f1d.ema50) == (side == "long")
    if side and f1w:
        trend_1w = (f1w.close > f1w.ema50) == (side == "long")

    funding_against = (ctx.funding_rate > 0 and side == "long") or (ctx.funding_rate < 0 and side == "short")

    s = Situation(
        symbol=symbol, ts=ctx.now, regime=side,
        adx_1h=f1h.adx if f1h else 0.0, adx_15m=f15.adx if f15 else 0.0,
        atr_percentile=round(atr_pct, 1), atr_ratio=round(atr_ratio, 3),
        rel_vol=f1m.rel_vol if f1m else 1.0,
        dist_ema20_15m=round(dist(f15, "ema20"), 5), dist_ema50_15m=round(dist(f15, "ema50"), 5),
        dist_ema20_5m=round(dist(f5, "ema20"), 5), dist_ema50_5m=round(dist(f5, "ema50"), 5),
        rsi_state=_rsi_state(f1m.rsi if f1m else 50.0, side),
        macd_hist_state=_hist_state(f1m.hist if f1m else 0.0, f1m.hist_prev if f1m else 0.0),
        funding_rate=ctx.funding_rate, secs_to_funding=ctx.secs_to_funding, spread_pct=ctx.spread_pct,
        session=session_of(ctx.now), trend_1d_agrees=trend_1d, trend_1w_agrees=trend_1w,
        symbol_streak=symbol_streak, skill_perf=skill_perf or {},
    )
    s.tags = tag_situation(s, funding_against=funding_against)
    return s


def tag_situation(s: Situation, funding_against: bool = False) -> List[str]:
    tags = []
    if s.regime in ("long", "short"):
        tags.append("trend_" + s.regime)
        # pullback within trend
        if (s.regime == "long" and s.rsi_state == "pullback") or (s.regime == "short" and s.rsi_state == "pullback"):
            tags.append("trend_pullback")
        if s.adx_1h >= 25 and s.rel_vol >= 1.2:
            tags.append("trend_acceleration")
    else:
        tags.append("range_chop")
    if s.atr_percentile >= 85 or s.atr_ratio >= 2.5:
        tags.append("high_vol_shock")
    if s.atr_percentile <= 15 or s.atr_ratio <= 0.6:
        tags.append("low_vol_squeeze")
    if funding_against or (abs(s.funding_rate) > 0.001 and s.secs_to_funding < 300):
        tags.append("funding_squeeze_risk")
    return tags
