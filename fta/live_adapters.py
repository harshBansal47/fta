"""Engine-side live adapters: book-coupled sync wrapper and KlineWS adapter.

Moved out of fta_data in 1e. sync/backfill delegate store fetch/write to raw.
"""
from __future__ import annotations

import time
from typing import Optional

from fta_data.store import CandleStore, backfill_range_raw, BASE_MS
from fta_data.stream import KlineStream
from fta.features import CandleBook


def backfill_range(source, store: CandleStore, book: CandleBook, symbol: str, start_ms: int, end_ms: int, *,
                   page: int = 1000, max_pages: int = 80, stop=None, connectivity=None, limiter=None) -> int:
    """Book-coupled wrapper: delegates REST fetch/store/gap-recording to raw, then updates book."""
    candles = backfill_range_raw(source, store, symbol, start_ms, end_ms, page=page, max_pages=max_pages,
                                 stop=stop, connectivity=connectivity, limiter=limiter)
    if candles:
        book.merge_closed(candles, replace=True, end_ms=end_ms)
        last = int(start_ms)
        for c in sorted(candles, key=lambda x: int(x.t)):
            t_ms = int(c.t) * 1000
            if t_ms > last:
                book.confirmed_holes.add((last, t_ms))
            last = t_ms + BASE_MS
        if last < int(end_ms):
            # trailing gap: if raw returned fewer than full range, mark remainder as confirmed_missing
            # (raw already recorded store gap; mirror in book when range was incomplete)
            expected = (int(end_ms) - int(start_ms)) // BASE_MS
            if len(candles) < expected:
                book.confirmed_holes.add((last, int(end_ms)))
    else:
        if int(end_ms) > int(start_ms):
            book.confirmed_holes.add((int(start_ms), int(end_ms)))
    return len(candles)


def sync_closed_1m(broker, store: CandleStore, book: CandleBook, symbol: str,
                   now_ms: Optional[int] = None, stop=None, connectivity=None, limiter=None, cfg=None) -> dict:
    """Book-coupled per-minute sync. Delegates fetch/store to raw/backfill_range wrapper."""
    now_ms = int(now_ms if now_ms is not None else time.time() * 1000)
    end_ms = (now_ms // BASE_MS) * BASE_MS
    if book.last_open_time_ms is None:
        book.hydrate(end_ms=end_ms)
    start_ms = end_ms - book.need * BASE_MS
    from fta_data.connectivity import default_connectivity
    connectivity = connectivity or default_connectivity()
    fetched, runs = 0, 0
    if not connectivity.available():
        from fta_data.log import log_every
        log_every(("sync_circuit", symbol),
                  f"REST {symbol}: circuit open ({connectivity.cooldown_remaining():.0f}s); skipping per-minute sync",
                  "warn", every_s=60)
        return {"fetched": 0, "runs": 0, "mismatches": 0, "healthy": book.data_healthy(),
                "candles": len(book.snapshot_1m()), "skipped": True, "connectivity": connectivity.status()}
    for a, b in book.missing_runs(start_ms, end_ms):
        if (a, b) in book.confirmed_holes:
            continue
        runs += 1
        fetched += backfill_range(broker, store, book, symbol, a, b, stop=stop,
                                  connectivity=connectivity, limiter=limiter)
        if not connectivity.available():
            break
    if stop is not None and stop.is_set():
        return {"fetched": fetched, "runs": runs, "mismatches": 0, "healthy": book.data_healthy(),
                "candles": len(book.snapshot_1m()), "stopped": True}
    recent = broker.rest_klines(symbol, interval="1m", start=(end_ms - 3 * BASE_MS) // 1000, end=end_ms // 1000 - 1, limit=5) or []
    recent = [c for c in recent if end_ms - 3 * BASE_MS <= int(c.t) * 1000 < end_ms]
    mismatches = book.merge_closed(recent, replace=True, end_ms=end_ms)
    if recent:
        store.write_many(recent, symbol, interval="1m", source="rest")
    return {"fetched": fetched, "runs": runs, "mismatches": mismatches, "healthy": book.data_healthy(),
            "candles": len(book.snapshot_1m())}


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
