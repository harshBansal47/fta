"""WS kline ingestion (closed 1m) into canonical store.

KlineWS is a thin adapter over KlineStream for backward compat (gui_runner unchanged).
"""
from __future__ import annotations

from fta_data.store import CandleStore
from fta_data.book import CandleBook, backfill_range
from fta_data.stream import KlineStream
from fta_data.stream import WS_INACTIVITY_WATCHDOG_S, WS_ROLLOVER_AFTER_S  # noqa: F401


class KlineWS:
    """Thin adapter: wires KlineStream callbacks to CandleBook (legacy API)."""

    def __init__(self, broker, store: CandleStore, book: CandleBook, symbol: str, interval: str = "1m", on_error=None):
        self.broker = broker
        self.store = store
        self.book = book
        self.symbol = str(symbol).lower()
        self.interval = interval
        self.on_error = on_error

        def _on_candle(c):
            try:
                self.book.merge_closed([c])
            except Exception:
                pass

        def _on_gap(start_ms, end_ms):
            # book-coupled backfill keeps book/confirmed_holes behavior
            try:
                backfill_range(self.broker, self.store, self.book, self.book.symbol, start_ms, end_ms)
            except Exception:
                pass

        self._stream = KlineStream(broker, store, self.symbol, on_candle=_on_candle, on_gap=_on_gap,
                                   interval=interval, on_error=on_error)

    @property
    def _thread(self):
        return self._stream._thread

    @_thread.setter
    def _thread(self, v):
        # legacy compat; stream owns the thread
        try:
            self._stream._thread = v
        except Exception:
            pass

    @property
    def _stop(self):
        return self._stream._stop

    @_stop.setter
    def _stop(self, v):
        try:
            self._stream._stop = v
        except Exception:
            pass

    @property
    def connected(self):
        return bool(getattr(self._stream, "connected", False))

    @connected.setter
    def connected(self, v):
        try:
            self._stream.connected = bool(v)
        except Exception:
            pass

    @property
    def last_msg_ts(self):
        return float(getattr(self._stream, "last_msg_ts", 0.0) or 0.0)

    @last_msg_ts.setter
    def last_msg_ts(self, v):
        try:
            self._stream.last_msg_ts = float(v)
        except Exception:
            pass

    def start(self):
        self._stream.start()

    def stop(self):
        self._stream.stop()

    def _handle_kline(self, msg):
        """Compat: closed candles only (kline.x). Gap -> REST backfill first."""
        k = msg.get("k") or {}
        if not k.get("x"):
            return False
        from fta_data.models import Candle
        from fta_data.store import BASE_MS
        ot = int(k.get("t", 0))
        c = Candle(t=ot // 1000, o=float(k["o"]), h=float(k["h"]), l=float(k["l"]), c=float(k["c"]), v=float(k["v"]))
        c.quote_volume = float(k.get("q", 0) or 0)
        c.trades = int(k.get("n", 0) or 0)
        c.taker_buy_base = float(k.get("V", 0) or 0)
        last = self.book.last_open_time_ms
        if last is not None and ot > last + BASE_MS:
            from fta_data.connectivity import default_connectivity
            if default_connectivity().available():
                self._backfill(last + BASE_MS, ot)
        self.store.write_many([c], self.book.symbol, interval="1m", source="ws")
        return self.book.merge_closed([c]) == 0

    def _backfill(self, start_ms, end_ms, conn=None, limiter=None):
        from fta_data.connectivity import default_connectivity
        from fta_data.rate_limit import default_limiter
        backfill_range(self.broker, self.store, self.book, self.book.symbol, start_ms, end_ms,
                       stop=self._stream._stop, connectivity=conn or default_connectivity(),
                       limiter=limiter or default_limiter())
