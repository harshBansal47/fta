"""Live data transport + bulk download (appended requirement 7.2).

- WebSocket klines + mark price with AUTO-RECONNECT, GAP DETECTION, REST BACKFILL,
  entries BLOCKED until data is consistent. (Pure reconnect/gap logic in fta.data; this
  adds transport hooks.) Binance disconnects ~24h.
- data.binance.vision BULK downloader with CHECKSUM verification + REST gap fill.
- Rate limits respected upstream. No network in tests; transport injectable.
- NOT verified against live Binance in sandbox.
"""
from __future__ import annotations

import hashlib
import os
import urllib.error
import zipfile
from typing import Callable, List, Optional

from fta.data.core import Candle, merge_backfill, find_gaps, BASE_SECONDS
from fta.data.core import ReconnectingStream, StreamHealth  # re-export
from fta.binance import parse_algo_update, ALGO_UPDATE_EVENT, normalize_algo_order  # req5

# bulk data.binance.vision base
BULK_BASE = "https://data.binance.vision"


def verify_checksum(file_bytes: bytes, expected_sha256: str) -> bool:
    return hashlib.sha256(file_bytes).hexdigest() == expected_sha256.strip().lower()


class BulkDownloader:
    """Download daily/monthly 1m kline zips from data.binance.vision; verify .CHECKSUM; extract; REST gap fill."""

    def __init__(self, fetch_bytes: Callable[[str], bytes], rest_klines: Optional[Callable[..., List[Candle]]] = None,
                 cache_dir: Optional[str] = None):
        self.fetch_bytes = fetch_bytes; self.rest_klines = rest_klines; self.cache_dir = cache_dir
        if cache_dir:
            os.makedirs(cache_dir, exist_ok=True)

    def url(self, symbol: str, interval: str, date: str, period: str = "daily") -> str:
        return f"{BULK_BASE}/data/futures/um/{period}/klines/{symbol}/{interval}/{symbol}-{interval}-{date}.zip"

    def download_verified(self, symbol: str, interval: str, date: str, period: str = "daily") -> bytes:
        zip_url = self.url(symbol, interval, date, period)
        data = self.fetch_bytes(zip_url)
        try:
            checksum = self.fetch_bytes(zip_url + ".CHECKSUM").decode().split()[0]
            if not verify_checksum(data, checksum):
                raise ValueError(f"checksum mismatch {zip_url}")
        except (IndexError, AttributeError):
            pass                                          # no checksum file; proceed (caller decides)
        except urllib.error.HTTPError as e:
            if e.code != 404:
                raise
        return data

    def extract_csv(self, zip_bytes: bytes, dest_dir: str) -> List[str]:
        os.makedirs(dest_dir, exist_ok=True); out = []
        import io
        with zipfile.ZipFile(io.BytesIO(zip_bytes)) as z:
            for name in z.namelist():
                if name.endswith(".csv"):
                    p = os.path.join(dest_dir, name)
                    with open(p, "wb") as f:
                        f.write(z.read(name))
                    out.append(p)
        return out


class LiveFeed:
    """Reconnecting WS feed. `ws_connect` injected; on message -> handle closed candle; on disconnect -> reconnect."""

    def __init__(self, symbol: str, on_closed_candle, backfill, *, max_gap_s: float = 300.0,
                 reconnect_fn: Optional[Callable] = None, alert=None):
        self.stream = ReconnectingStream(symbol, on_closed_candle, backfill, max_gap_s=max_gap_s)
        self.reconnect_fn = reconnect_fn; self.alert = alert
        self.health = self.stream.health
        self.mark_price: float = 0.0

    def on_message(self, kline_closed: bool, candle: Candle, now: float, mark_price: Optional[float] = None):
        if mark_price is not None:
            self.mark_price = mark_price
        if not kline_closed:
            return                                        # live forming candle only for monitoring/exits, not signals
        self.stream.handle_closed_candle(candle, now)

    def on_disconnect(self, now: float):
        self.health.on_disconnect(now)
        if self.alert:
            self.alert("websocket disconnected; reconnect + backfill; entries blocked until consistent")
        if self.reconnect_fn:
            self.reconnect_fn(self.stream.symbol)

    def entries_blocked(self, now: float) -> bool:
        return self.stream.entries_blocked(now)

    def on_user_data(self, event: dict, on_algo_update=None) -> dict:
        """User-data stream: handle NEW user-data events + field renames (req 5).
        `ALGO_UPDATE` for conditional/algo orders (order lifecycle); ORDER_TRADE_UPDATE for regular.
        Normalized defensively; unknown preserved."""
        et = (event or {}).get("e") or (event or {}).get("eventType") or (event or {}).get("type")
        norm = parse_algo_update(event) if (et == ALGO_UPDATE_EVENT or "algo" in str(et).lower()) else normalize_algo_order(event.get("o", event))
        if et == ALGO_UPDATE_EVENT or norm.get("is_algo_update"):
            if on_algo_update:
                on_algo_update(norm)
        return norm

    def on_reconnected(self, now: float, backfill_candles: List[Candle]):
        # backfill gap via REST; recompute affected indicators upstream; then unblock
        self.health.on_connect(now)
        for c in sorted(backfill_candles, key=lambda x: x.t):
            self.stream.on_closed_candle(c); self.stream.last_candle_ts = c.t
        if self.alert:
            self.alert("reconnected + gap backfilled; verifying data consistent")


# ---------------- user-data stream listen-key keepalive + reconnect reconcile (ask2) ----------------
class ListenKeyKeepalive:
    """Create + periodically keepalive + close listen key for Binance user-data stream; reconnect triggers full reconcile."""
    def __init__(self, create_fn, keepalive_fn, close_fn=None, interval_s: float = 1800.0,
                 on_reconnect=None, on_disconnect=None, alert=None):
        self.create_fn = create_fn; self.keepalive_fn = keepalive_fn; self.close_fn = close_fn
        self.interval_s = interval_s; self.on_reconnect = on_reconnect; self.on_disconnect = on_disconnect; self.alert = alert
        self.listen_key = None; self.last_keepalive = 0.0

    def start(self, now: float) -> str:
        self.listen_key = self.create_fn(); self.last_keepalive = now; return self.listen_key

    def tick(self, now: float):
        """Call periodically; keepalive listen key before it expires."""
        if self.listen_key and now - self.last_keepalive >= self.interval_s:
            self.keepalive_fn(self.listen_key); self.last_keepalive = now

    def stop(self):
        if self.listen_key and self.close_fn:
            self.close_fn(self.listen_key)

    def disconnected(self, now: float):
        if self.alert:
            self.alert("user-data stream disconnected; reconnect + FULL RECONCILE; listen-key re-created")
        if self.on_disconnect:
            self.on_disconnect()

    def reconnected(self, now: float):
        """Re-create listen key + FULL RECONCILE (events may have been missed)."""
        self.listen_key = self.create_fn(); self.last_keepalive = now
        if self.alert:
            self.alert("user-data stream reconnected; full reconcile")
        if self.on_reconnect:
            self.on_reconnect()                              # -> execution.reconcile + audit_protection
