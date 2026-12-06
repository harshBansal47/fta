"""Shared market data models (pure). Moved out of indicators for clean boundaries (Phase 5)."""
from __future__ import annotations

from dataclasses import dataclass
from typing import List

WARMUP = 100  # drop first ~100 candles (design doc 4)


@dataclass
class Candle:
    t: int; o: float; h: float; l: float; c: float; v: float
    quote_volume: float = 0.0; trades: int = 0; taker_buy_base: float = 0.0
    is_filled: bool = False


@dataclass
class Frame:
    close: float; high: float; low: float; prev_high: float; prev_low: float
    ema20: float; ema50: float; rsi: float; rsi_prev: float
    adx: float; atr: float; atr_ratio: float
    hist: float; hist_prev: float; rel_vol: float
    swing_low: float; swing_high: float            # last `swing_lookback` bars, incl. current
    macd: float = 0.0; macd_signal: float = 0.0    # MACD line + signal (doc 4)
    vwap: float = 0.0
    hist_prev2: float = 0.0                        # previous 2-3 values to show direction (doc 5.10)
    rsi_prev2: float = 0.0
