"""Phase 4 parity golden: backtest _precompute vs CandleBook frames on same candles.

Behaviour-preserving guard only. No strategy/risk/execution change.
"""
import os, tempfile, shutil
from fta.indicators import Candle
from fta.backtest import _precompute, _latest_closed
from fta.data.store import CandleBook, CandleStore
from fta.config import Config

def _candles(n=2000):
    out=[]; price=100.0
    for i in range(n):
        o=price; c=price+ (0.1 if i%2==0 else -0.05); h=max(o,c)+0.2; l=min(o,c)-0.2; v=10+i%5
        out.append(Candle(t=i*60, o=o,h=h,l=l,c=c,v=v)); price=c
    return out

def test_backtest_precompute_matches_candlebook_frames():
    cfg=Config(); candles=_candles(4000)
    series=_precompute(candles,cfg)
    d=tempfile.mkdtemp()
    try:
        s=CandleStore(path=os.path.join(d,'c'))
        s.write_many(candles,'BTCUSDT',interval='1m',source='rest'); s.flush()
        book=CandleBook(s,'BTCUSDT')
        book.hydrate(end_ms=(candles[-1].t+60)*1000)
        live=book.frames(warmup=cfg.warmup_candles)
        last_ts=candles[-1].t+60
        compared=0
        for tf in ('1m','5m','15m','30m'):
            bt=_latest_closed(series[tf], last_ts)
            lv=live.get(tf)
            if bt is None or lv is None:
                continue
            for k in ('close','high','low','ema20','ema50','rsi','rsi_prev','adx','atr','atr_ratio','hist','hist_prev','rel_vol','vwap','macd','macd_signal'):
                bv=getattr(bt,k); lvk=getattr(lv,k)
                if bv is None or lvk is None:
                    assert bv == lvk, (tf,k,bv,lvk)
                else:
                    assert abs(float(bv)-float(lvk)) < 1e-6, (tf,k,bv,lvk)
            compared += 1
        assert compared >= 3  # at least 1m/5m/15m
        s.close()
    finally:
        shutil.rmtree(d, ignore_errors=True)

def test_backtest_precompute_matches_candlebook_more_cases():
    # more cases: longer series + different path (still deterministic)
    cfg=Config(); candles=[]
    price=200.0
    for i in range(5000):
        o=price; c=price + ((i%7)-3)*0.03; h=max(o,c)+0.15; l=min(o,c)-0.15; v=5 + (i%11)
        candles.append(Candle(t=i*60, o=o,h=h,l=l,c=c,v=v)); price=c
    series=_precompute(candles,cfg)
    d=tempfile.mkdtemp()
    try:
        s=CandleStore(path=os.path.join(d,'c'))
        s.write_many(candles,'BTCUSDT',interval='1m',source='rest'); s.flush()
        book=CandleBook(s,'BTCUSDT')
        book.hydrate(end_ms=(candles[-1].t+60)*1000)
        live=book.frames(warmup=cfg.warmup_candles)
        last_ts=candles[-1].t+60
        compared=0
        for tf in ('1m','5m','15m','30m'):
            bt=_latest_closed(series[tf], last_ts)
            lv=live.get(tf)
            if bt is None or lv is None:
                continue
            for k in ('close','high','low','ema20','ema50','rsi','rsi_prev','adx','atr','atr_ratio','hist','hist_prev','rel_vol','vwap','macd','macd_signal'):
                bv=getattr(bt,k); lvk=getattr(lv,k)
                if bv is None or lvk is None:
                    assert bv == lvk, (tf,k,bv,lvk)
                else:
                    assert abs(float(bv)-float(lvk)) < 1e-6, (tf,k,bv,lvk)
            compared += 1
        assert compared >= 3
        s.close()
    finally:
        shutil.rmtree(d, ignore_errors=True)
