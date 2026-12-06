"""Phase 2/3 hardening: single-writer OS lock + readonly refusal. No trading/risk change."""
import pytest
from fta.data.store import CandleStore
from fta.indicators import Candle

def _c(t=0):
    return Candle(t=t,o=1,h=2,l=0.5,c=1.5,v=1)

def test_second_writer_fails_loud(tmp_path):
    p = str(tmp_path/"c.db")
    s1 = CandleStore(path=p)
    try:
        with pytest.raises(RuntimeError) as e:
            CandleStore(path=p)
        assert "single writer" in str(e.value).lower() or "lock" in str(e.value).lower()
    finally:
        s1.close()

def test_readonly_store_refuses_writes(tmp_path):
    p = str(tmp_path/"c.db")
    w = CandleStore(path=p)
    w.write_many([_c(0)], "BTCUSDT", interval="1m", source="rest"); w.flush(); w.close()
    r = CandleStore(path=p, readonly=True)
    try:
        with pytest.raises(RuntimeError):
            r.write_many([_c(60)], "BTCUSDT", interval="1m", source="rest")
        with pytest.raises(RuntimeError):
            r.enqueue(_c(120), "BTCUSDT")
        # reads still work
        rows = r.fetch_range("BTCUSDT", 0, 10**15, "1m")
        assert len(rows) == 1
    finally:
        r.close()
