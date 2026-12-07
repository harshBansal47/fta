"""WS kline ingestion (closed 1m) into canonical store."""
from __future__ import annotations

import json
import random
import threading
import time

from fta_data.models import Candle
from fta_data.store import BASE_MS, CandleStore
from fta_data.book import CandleBook, backfill_range

# Binance USD-M Futures kline WS rules: proactive rollover ~23h50m before the 24h hard disconnect,
# and application-level silent-freeze watchdog based on last received frame.
WS_INACTIVITY_WATCHDOG_S = 90.0   # silent freeze -> treat as stale + reconnect
WS_ROLLOVER_AFTER_S = 23 * 3600 + 300     # 23h50m -> proactively replace before the 24h hard close

class KlineWS:
    """Public <symbol>@kline_1m WS. Stores only closed candles (kline.x). REST backfill on gaps/reconnect."""

    def __init__(self, broker, store: CandleStore, book: CandleBook, symbol: str, interval: str = "1m", on_error=None):
        self.broker = broker
        self.store = store
        self.book = book
        self.symbol = symbol.lower()
        self.interval = interval
        self.on_error = on_error
        self._stop = threading.Event()
        self._thread = None
        self.connected = False
        self.last_msg_ts = 0.0

    def start(self):
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, daemon=True, name=f"kline-ws-{self.symbol}")
        self._thread.start()

    def stop(self):
        self._stop.set()

    def _run(self):
        import json
        from fta_data.log import exception, log_every
        from fta_data.connectivity import default_connectivity
        from fta_data.rate_limit import default_limiter
        conn = default_connectivity()
        limiter = default_limiter()
        try:
            import websocket
        except Exception as e:
            exception(f"kline WS {self.symbol}: websocket-client unavailable")
            if self.on_error: self.on_error(e)
            return
        base = getattr(self.broker, "ws_base", "wss://fstream.binance.com")
        url = f"{base}/market/ws/{self.symbol}@kline_{self.interval}"   # Binance 2026: mandatory /market route for klines
        attempt = 0
        while not self._stop.is_set():
            try:
                ws = websocket.create_connection(url, timeout=30)
                self.connected = True
                self.last_msg_ts = time.time()
                conn_started = time.time()
                while not self._stop.is_set():
                    now = time.time()
                    if now - conn_started > WS_ROLLOVER_AFTER_S:             # proactive rollover before 24h hard close
                        try: ws.close()
                        except Exception:                 # noqa: BLE001
                            pass
                        break
                    if now - self.last_msg_ts > WS_INACTIVITY_WATCHDOG_S:   # silent freeze -> treat as stale
                        try: ws.close()
                        except Exception:                 # noqa: BLE001
                            pass
                        break
                    try:
                        raw = ws.recv()
                    except websocket.WebSocketTimeoutException:
                        continue            # idle within socket timeout; watchdog above decides
                    self.last_msg_ts = time.time()
                    self._handle_kline(json.loads(raw))
                try: ws.close()
                except Exception:                 # noqa: BLE001
                    pass
            except Exception as e:                # noqa: BLE001
                self.connected = False
                attempt += 1
                delay = min(2.0 * (2 ** min(attempt, 5)), 60.0) * (0.5 + random.random())   # backoff + jitter
                log_every(("ws_connect", self.symbol),
                          f"kline WS {self.symbol}: {type(e).__name__}: {e}; reconnecting", "warn", every_s=30)
                self._stop.wait(delay)
                if not conn.available():
                    log_every(("ws_circuit", self.symbol),
                              f"kline WS {self.symbol}: REST circuit open ({conn.cooldown_remaining():.0f}s); "
                              "skipping gap backfill", "warn", every_s=60)
                    continue
                try:
                    last = self.store.last_open_time(self.book.symbol, "1m")
                    now_ms = (int(time.time()*1000)//BASE_MS)*BASE_MS
                    if last is not None and now_ms > last + BASE_MS:
                        self._backfill(last + BASE_MS, now_ms, conn, limiter)
                except Exception as be:            # noqa: BLE001
                    log_every(("ws_backfill", self.symbol),
                              f"kline WS {self.symbol}: gap backfill failed: {type(be).__name__}: {be}",
                              "warn", every_s=60)
        self.connected = False

    def _handle_kline(self, msg: dict) -> bool:
        """Closed candles only (kline.x). Gap -> REST backfill first. Idempotent for duplicate messages."""
        k = msg.get("k") or {}
        if not k.get("x"):
            return False
        ot = int(k.get("t", 0))
        c = Candle(t=ot // 1000, o=float(k["o"]), h=float(k["h"]), l=float(k["l"]), c=float(k["c"]), v=float(k["v"]))
        c.quote_volume = float(k.get("q", 0) or 0)
        c.trades = int(k.get("n", 0) or 0)
        c.taker_buy_base = float(k.get("V", 0) or 0)
        from fta_data.log import debug
        debug(f"kline WS {self.book.symbol}: closed {c.t} o={c.o} h={c.h} l={c.l} c={c.c} v={c.v}")
        last = self.book.last_open_time_ms
        if last is not None and ot > last + BASE_MS:
            from fta_data.connectivity import default_connectivity
            if default_connectivity().available():
                self._backfill(last + BASE_MS, ot)
        self.store.write_many([c], self.book.symbol, interval="1m", source="ws")
        return self.book.merge_closed([c]) == 0

    def _backfill(self, start_ms: int, end_ms: int, conn=None, limiter=None):
        from fta_data.connectivity import default_connectivity
        from fta_data.rate_limit import default_limiter
        backfill_range(self.broker, self.store, self.book, self.book.symbol, start_ms, end_ms,
                       stop=self._stop, connectivity=conn or default_connectivity(),
                       limiter=limiter or default_limiter())


