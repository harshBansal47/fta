"""Kline WS stream: reconnect, backfill, store writes, callbacks (no book coupling)."""
from __future__ import annotations

import json
import random
import threading
import time

from fta_data.models import Candle
from fta_data.store import BASE_MS, CandleStore, backfill_range_raw

WS_INACTIVITY_WATCHDOG_S = 90.0
WS_ROLLOVER_AFTER_S = 23 * 3600 + 300


class KlineStream:
    """Public <symbol>@kline_1m WS. Stores closed candles and emits callbacks.

    on_candle(candle): called after candle is written to store.
    on_gap(start_ms, end_ms): called when a gap is detected (caller may backfill/update book).
    """

    def __init__(self, source, store: CandleStore, symbol: str, *, on_candle=None, on_gap=None,
                 interval: str = "1m", on_error=None, limiter=None, connectivity=None):
        self.source = source
        self.store = store
        self.symbol = symbol.upper()
        self.ws_symbol = symbol.lower()
        self.interval = interval
        self.on_error = on_error
        self.on_candle = on_candle
        self.on_gap = on_gap
        self.limiter = limiter
        self.connectivity = connectivity
        self._stop = threading.Event()
        self._thread = None
        self.connected = False
        self.last_msg_ts = 0.0
        self._last_open_time_ms = None

    def start(self):
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, daemon=True, name=f"kline-ws-{self.symbol}")
        self._thread.start()

    def stop(self):
        self._stop.set()

    def _run(self):
        from fta_data.log import exception, log_every
        # WS is independent: do not use shared REST ban/circuit/limiter.
        conn = self.connectivity
        limiter = self.limiter
        try:
            import websocket
        except Exception as e:
            exception(f"kline WS {self.symbol}: websocket-client unavailable")
            if self.on_error:
                self.on_error(e)
            return
        base = getattr(self.source, "ws_base", "wss://fstream.binance.com")
        url = f"{base}/market/ws/{self.ws_symbol}@kline_{self.interval}"
        attempt = 0
        while not self._stop.is_set():
            try:
                ws = websocket.create_connection(url, timeout=30)
                self.connected = True
                self.last_msg_ts = time.time()
                conn_started = time.time()
                while not self._stop.is_set():
                    now = time.time()
                    if now - conn_started > WS_ROLLOVER_AFTER_S:
                        try: ws.close()
                        except Exception: pass
                        break
                    if now - self.last_msg_ts > WS_INACTIVITY_WATCHDOG_S:
                        try: ws.close()
                        except Exception: pass
                        break
                    try:
                        raw = ws.recv()
                    except websocket.WebSocketTimeoutException:
                        continue
                    self.last_msg_ts = time.time()
                    self._handle_kline(json.loads(raw))
                try: ws.close()
                except Exception: pass
            except Exception as e:  # noqa: BLE001
                self.connected = False
                attempt += 1
                delay = min(2.0 * (2 ** min(attempt, 5)), 60.0) * (0.5 + random.random())
                log_every(("ws_connect", self.symbol), f"kline WS {self.symbol}: {type(e).__name__}: {e}; reconnecting", "warn", every_s=30)
                self._stop.wait(delay)
                # WS is independent: do not block WS reconnect/backfill on REST circuit/ban.
                try:
                    last = self._last_open_time_ms
                    if last is None:
                        last = self.store.last_open_time(self.symbol, "1m")
                    now_ms = (int(time.time()*1000)//BASE_MS)*BASE_MS
                    if last is not None and now_ms > last + BASE_MS:
                        if self.on_gap:
                            try:
                                self.on_gap(last + BASE_MS, now_ms)
                            except Exception:
                                pass
                        else:
                            # best-effort backfill; never block WS itself
                            try:
                                self._backfill(last + BASE_MS, now_ms, None, None)
                            except Exception:
                                pass
                except Exception as be:  # noqa: BLE001
                    log_every(("ws_backfill", self.symbol), f"kline WS {self.symbol}: gap backfill failed: {type(be).__name__}: {be}", "warn", every_s=60)
        self.connected = False

    def _handle_kline(self, msg: dict) -> bool:
        k = msg.get("k") or {}
        if not k.get("x"):
            return False
        ot = int(k.get("t", 0))
        c = Candle(t=ot // 1000, o=float(k["o"]), h=float(k["h"]), l=float(k["l"]), c=float(k["c"]), v=float(k["v"]))
        c.quote_volume = float(k.get("q", 0) or 0)
        c.trades = int(k.get("n", 0) or 0)
        c.taker_buy_base = float(k.get("V", 0) or 0)
        last = self._last_open_time_ms
        if last is None:
            last = self.store.last_open_time(self.symbol, "1m")
        if last is not None and ot > last + BASE_MS:
            # WS is independent: never block on REST circuit/ban. Backfill best-effort.
            if self.on_gap:
                try:
                    self.on_gap(last + BASE_MS, ot)
                except Exception:
                    pass
            else:
                try:
                    self._backfill(last + BASE_MS, ot, conn=None, limiter=None)
                except Exception:
                    pass
        self.store.write_many([c], self.symbol, interval="1m", source="ws")
        self._last_open_time_ms = ot
        if self.on_candle:
            try:
                self.on_candle(c)
            except Exception:
                pass
        return True

    def _backfill(self, start_ms: int, end_ms: int, conn=None, limiter=None):
        # Independent best-effort REST backfill for WS gaps. No shared ban/circuit blocking.
        from fta_data.connectivity import RestConnectivity
        from fta_data.rate_limit import RateLimiter
        candles = backfill_range_raw(self.source, self.store, self.symbol, start_ms, end_ms,
                                     stop=self._stop, connectivity=conn or RestConnectivity(),
                                     limiter=limiter or RateLimiter(weight_per_min=1200, min_interval_s=0.25))
        # notify about backfilled candles in order
        if self.on_candle:
            for c in candles:
                try:
                    self.on_candle(c)
                except Exception:
                    pass
        if candles:
            self._last_open_time_ms = max(int(c.t) * 1000 for c in candles)
        return candles
