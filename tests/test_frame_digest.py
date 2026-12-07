"""G3: frame-digest gate. Baseline from df90ccf (deterministic, no network)."""
from __future__ import annotations
import hashlib, math
from fta.indicators import Candle
from fta.backtest import _precompute
from fta.config import Config

# Baseline captured from df90ccf on Python 3.13.13 (same deterministic candle set).
BASELINE_DIGEST = "1da1011016678035dbebf5dda869ec7bae769461adbdbe0984b24adea443a702"
BASELINE_COUNTS = {"1m": 30000, "5m": 6000, "15m": 2000, "1h": 500, "4h": 125}
FIELDS = ['close','high','low','prev_high','prev_low','ema20','ema50','rsi','rsi_prev','adx','atr','atr_ratio','hist','hist_prev','rel_vol','swing_low','swing_high','macd','macd_signal','vwap','hist_prev2','rsi_prev2']

def _candles(n=30000):
    out=[]; price=100.0
    for i in range(n):
        o=price
        c=price + ((i%9)-4)*0.02
        h=max(o,c)+0.1; l=min(o,c)-0.1; v=10+(i%7)
        out.append(Candle(t=i*60,o=o,h=h,l=l,c=c,v=v)); price=c
    return out

def _digest(series):
    h=hashlib.sha256()
    counts={}
    for tf in ('1m','5m','15m','1h','4h'):
        arr=series.get(tf,[])
        counts[tf]=len(arr)
        for ts, fr in arr:
            h.update(str(ts).encode())
            if fr is None:
                h.update(b'\x00')
            else:
                h.update(b'\x01')
                for f in FIELDS:
                    v=getattr(fr,f)
                    if v is None:
                        h.update(b'N')
                    elif isinstance(v,float):
                        h.update(repr(v).encode())
                    else:
                        h.update(str(v).encode())
            h.update(b'\n')
    return h.hexdigest(), counts


def test_frame_digest_baseline_df90ccf():
    cfg=Config(symbols=('BTCUSDT',), paper_trading=True)
    series=_precompute(_candles(), cfg)
    digest, counts = _digest(series)
    assert counts == BASELINE_COUNTS
    assert digest == BASELINE_DIGEST
