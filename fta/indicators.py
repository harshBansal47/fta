"""Pure-Python indicators + per-timeframe Frame (closed-candle values only).

Design doc 4: per table EMA20, EMA50, MACD(12,26,9), RSI14, ADX14, ATR14,
relative volume (vs 20-bar avg), session VWAP; warmup drop first ~100 candles;
closed-candle values for signals, live forming candle only for monitoring/exits.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import List, Optional

from fta.models import Candle, Frame, WARMUP  # noqa: F401 (pure move; re-exported)


# ---------- moving averages ----------
def ema(xs, n):
    k, e, out = 2 / (n + 1), None, []
    for x in xs:
        e = x if e is None else x * k + e * (1 - k)
        out.append(e)
    return out


def _wilder(xs, n):
    a, out = None, []
    for x in xs:
        a = x if a is None else (a * (n - 1) + x) / n
        out.append(a)
    return out


# ---------- momentum ----------
def rsi(c, n=14):
    g, l = [0.0], [0.0]
    for i in range(1, len(c)):
        d = c[i] - c[i - 1]; g.append(max(d, 0)); l.append(max(-d, 0))
    out = []
    for a, b in zip(_wilder(g, n), _wilder(l, n)):
        if a == 0 and b == 0:
            out.append(50.0)          # flat: no gains and no losses
        elif b == 0:
            out.append(100.0)
        else:
            out.append(100 - 100 / (1 + a / b))
    return out


@dataclass
class MACD:
    line: List[float]; signal: List[float]; hist: List[float]


def macd(c, fast=12, slow=26, signal=9) -> MACD:
    m = [a - b for a, b in zip(ema(c, fast), ema(c, slow))]
    s = ema(m, signal)
    return MACD(m, s, [a - b for a, b in zip(m, s)])


def macd_hist(c, fast=12, slow=26, signal=9):
    """Backwards-compatible histogram-only accessor."""
    return macd(c, fast, slow, signal).hist


# ---------- volatility ----------
def _tr(h, l, c):
    return [h[0] - l[0]] + [max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1])) for i in range(1, len(c))]


def atr(h, l, c, n=14):
    return _wilder(_tr(h, l, c), n)


def adx(h, l, c, n=14):
    pdm, mdm = [0.0], [0.0]
    for i in range(1, len(c)):
        up, dn = h[i] - h[i - 1], l[i - 1] - l[i]
        pdm.append(up if up > dn and up > 0 else 0.0)
        mdm.append(dn if dn > up and dn > 0 else 0.0)
    tr, p, m = _wilder(_tr(h, l, c), n), _wilder(pdm, n), _wilder(mdm, n)
    dx = []
    for t, a, b in zip(tr, p, m):
        pi, mi = (100 * a / t, 100 * b / t) if t else (0, 0)
        dx.append(0.0 if pi + mi == 0 else 100 * abs(pi - mi) / (pi + mi))
    return _wilder(dx, n)


# ---------- volume ----------
def rel_volume(v, n=20):
    out = []
    for i in range(len(v)):
        w = v[max(0, i - n):i]
        s = sum(w)
        out.append(v[i] / (s / len(w)) if w and s else 1.0)
    return out


def vwap(cs) -> List[float]:
    """Session VWAP. Resets per call (caller passes one session's closed candles)."""
    out, pv, vv = [], 0.0, 0.0
    for x in cs:
        tp = (x.h + x.l + x.c) / 3.0
        pv += tp * x.v; vv += x.v
        out.append(pv / vv if vv else tp)
    return out


# WARMUP moved to fta.models (re-exported)


def compute_frame_series(tbl, sec: int, warmup: int = WARMUP, swing_lookback: int = 10):
    """Per-timeframe indicator series computed ONCE (O(n)). Returns [(closed_ts, Frame|None)].
    Shared by backtest precompute and any full-series consumer (parity with CandleBook frame values)."""
    if not tbl:
        return []
    warmup = max(warmup, WARMUP)  # restore old clamp (future callers safe; parity-identical)
    h = [x.h for x in tbl]; l = [x.l for x in tbl]; c = [x.c for x in tbl]; v = [x.v for x in tbl]
    e20 = ema(c, 20); e50 = ema(c, 50); r = rsi(c); a = atr(h, l, c); ad = adx(h, l, c)
    m = macd(c); rv = rel_volume(v); vw = vwap(tbl)
    n_swing = swing_lookback; out = []
    atr_win = warmup if warmup else 100
    for k in range(len(tbl)):
        if k + 1 < warmup + 5:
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


def compute_frame(cs, swing_lookback: int = 10, warmup: int = WARMUP) -> Optional[Frame]:
    """cs must contain CLOSED candles only. Returns None until warmed up (~100 candles)."""
    if len(cs) < warmup + 5:
        return None
    h, l, c, v = ([getattr(x, k) for x in cs] for k in "hlcv")
    m = macd(c)
    a, hist, r = atr(h, l, c), m.hist, rsi(c)
    e20, e50 = ema(c, 20), ema(c, 50)
    denom = sum(a[-warmup:]) / warmup if len(a) >= warmup else (sum(a) / len(a) if a else 0.0)
    cur_atr = a[-1]
    if denom == 0:
        atr_ratio = float("inf") if cur_atr > 0 else 1.0     # flat recent window
    else:
        atr_ratio = cur_atr / denom
    n = max(1, swing_lookback)
    return Frame(
        c[-1], h[-1], l[-1], h[-2], l[-2],
        e20[-1], e50[-1], r[-1], r[-2],
        adx(h, l, c)[-1], cur_atr, atr_ratio,
        hist[-1], hist[-2], rel_volume(v)[-1],
        min(l[-n:]), max(h[-n:]),
        macd=m.line[-1], macd_signal=m.signal[-1],
        vwap=vwap(cs)[-1],
        hist_prev2=hist[-3] if len(hist) >= 3 else hist[-2],
        rsi_prev2=r[-3] if len(r) >= 3 else r[-2],
    )
