"""User-data stream helpers (order/position events). NOT part of data package (no order code in fta.data)."""
from __future__ import annotations

from fta.binance import parse_algo_update, ALGO_UPDATE_EVENT, normalize_algo_order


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


def normalize_user_data_event(event: dict, on_algo_update=None) -> dict:
    """Normalize user-data event (ALGO_UPDATE or ORDER_TRADE_UPDATE) without depending on data package."""
    et = (event or {}).get("e") or (event or {}).get("eventType") or (event or {}).get("type")
    norm = parse_algo_update(event) if (et == ALGO_UPDATE_EVENT or "algo" in str(et).lower()) else normalize_algo_order(event.get("o", event))
    if et == ALGO_UPDATE_EVENT or norm.get("is_algo_update"):
        if on_algo_update:
            on_algo_update(norm)
    return norm
