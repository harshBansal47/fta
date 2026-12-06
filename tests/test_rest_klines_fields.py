"""fta.binance.BinanceBroker.rest_klines preserves full kline fields (not just OHLC+v)."""
from fta.binance import BinanceBroker
from fta.config import Config


def _broker(klines):
    b = BinanceBroker(Config(testnet=False, symbols=("BTCUSDT",), paper_trading=True))
    b.request = lambda method, url, *a, **k: klines          # injectable transport
    return b


def test_rest_klines_populates_quote_volume_trades_taker_buy_base():
    # Binance kline: [openTime,o,h,l,c,volume,closeTime,quoteVolume,numTrades,takerBuyBaseVol,takerBuyQuoteVol,ignore]
    kline = [1_796_500_000_000, "100.0", "101.0", "99.0", "100.5", "12.3",
             1_796_500_059_999, "1234.56", "77", "8.9", "900.1", "0"]
    b = _broker([kline])
    c = b.rest_klines("BTCUSDT", interval="1m", limit=1)[0]
    assert (c.t, c.o, c.h, c.l, c.c, c.v) == (1_796_500_000, 100.0, 101.0, 99.0, 100.5, 12.3)
    assert c.quote_volume == 1234.56
    assert c.trades == 77
    assert c.taker_buy_base == 8.9


def test_rest_klines_defaults_when_fields_absent_or_blank():
    kline = [1_796_500_000_000, "100.0", "101.0", "99.0", "100.5", "12.3"]   # only 6 fields
    b = _broker([kline])
    c = b.rest_klines("BTCUSDT", interval="1m", limit=1)[0]
    assert c.quote_volume == 0.0 and c.trades == 0 and c.taker_buy_base == 0.0
