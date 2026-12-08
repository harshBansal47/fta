"""Market Snapshot Builder for the AI-assisted decision path.

Pure, offline, deterministic: converts existing frame objects + MarketCtx into a
compact structured snapshot for the unified AI analyst. It contains only market
information (no keys, no orders, no instructions). All risk/execution authority
stays with the deterministic engine.
"""
from __future__ import annotations

import hashlib
import json
from typing import Optional

SNAPSHOT_SCHEMA = "market_snapshot/v1"


def _round(v, n=6):
    try:
        return round(float(v), n)
    except (TypeError, ValueError):
        return None


def _frame_dict(f) -> dict:
    if f is None:
        return {}
    d = {
        "close": _round(f.close), "high": _round(f.high), "low": _round(f.low),
        "prev_high": _round(getattr(f, "prev_high", None)),
        "prev_low": _round(getattr(f, "prev_low", None)),
        "ema20": _round(getattr(f, "ema20", None)), "ema50": _round(getattr(f, "ema50", None)),
        "rsi14": _round(getattr(f, "rsi", None)), "rsi_prev": _round(getattr(f, "rsi_prev", None)),
        "macd_hist": _round(getattr(f, "hist", None)), "macd_hist_prev": _round(getattr(f, "hist_prev", None)),
        "atr14": _round(getattr(f, "atr", None)), "atr_ratio": _round(getattr(f, "atr_ratio", None)),
        "adx14": _round(getattr(f, "adx", None)), "rel_volume": _round(getattr(f, "rel_vol", None)),
        "swing_high": _round(getattr(f, "swing_high", None)),
        "swing_low": _round(getattr(f, "swing_low", None)),
        "vwap": _round(getattr(f, "vwap", None)),
    }
    return d


def build_market_snapshot(symbol: str, frames: dict, ctx, cfg, *,
                          open_positions: Optional[list] = None,
                          risk_state: Optional[object] = None) -> dict:
    """Build a serializable snapshot from existing frames/ctx. No network, no side effects."""
    primary = str(getattr(cfg, "ai_primary_timeframe", "15m"))
    context_tfs = [str(x) for x in (getattr(cfg, "ai_context_timeframes", ("1h", "4h")) or ())]
    entry_tf = str(getattr(cfg, "ai_entry_timeframe", "5m"))
    include_tfs = sorted(set([primary, entry_tf, *context_tfs, "1m", "5m", "15m", "30m", "1h", "4h", "1d", "1w"]),
                         key=lambda x: ("1w", "1d", "4h", "1h", "30m", "15m", "5m", "1m").index(x)
                         if x in ("1w", "1d", "4h", "1h", "30m", "15m", "5m", "1m") else 99)
    snap = {
        "schema": SNAPSHOT_SCHEMA,
        "symbol": str(symbol).upper(),
        "ts": _round(getattr(ctx, "now", 0.0), 3),
        "prompt_version": str(getattr(cfg, "ai_prompt_version", "v1")),
        "timeframes": {
            "primary": primary,
            "context": context_tfs,
            "entry_precision": entry_tf,
        },
        "last_closed": {
            "close_ts": _round(getattr(ctx, "last_candle_close_ts", 0.0), 3),
            "data_fresh": bool((getattr(ctx, "now", 0.0) - getattr(ctx, "last_candle_close_ts", 0.0))
                               <= float(getattr(cfg, "max_data_age_s", 90.0))),
        },
        "indicators": {tf: _frame_dict(frames.get(tf)) for tf in include_tfs if frames.get(tf) is not None},
        "market_context": {
            "spread_pct": _round(getattr(ctx, "spread_pct", 0.0), 8),
            "book_depth_usd": _round(getattr(ctx, "book_depth_usd", 0.0), 2),
            "funding_rate": _round(getattr(ctx, "funding_rate", 0.0), 8),
            "secs_to_funding": _round(getattr(ctx, "secs_to_funding", 0.0), 1),
            "ws_healthy": bool(getattr(ctx, "ws_healthy", True)),
            "no_gaps": bool(getattr(ctx, "no_gaps", True)),
        },
        # Read-only awareness for the analyst. It has NO authority here.
        "risk_state_summary": {
            "kill_switch": bool(getattr(risk_state, "kill_switch", False)),
            "halted": bool(getattr(risk_state, "halted", False)),
            "api_budget_exhausted": bool(getattr(risk_state, "api_budget_exhausted", False)),
            "open_positions_count": len(getattr(risk_state, "positions", []) or []),
            "realized_pnl_today": _round(getattr(risk_state, "realized_pnl_today", 0.0), 2),
        } if risk_state is not None else {},
        "open_positions": open_positions or [],
    }
    snap["snapshot_hash"] = hashlib.sha256(
        json.dumps(snap, sort_keys=True, default=str).encode()
    ).hexdigest()[:16]
    return snap
