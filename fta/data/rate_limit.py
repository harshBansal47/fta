"""Thread-safe request pacing for Binance public REST.

Binance USD-M documents 2,400 request-weight per minute per IP. `/fapi/v1/klines`
with limit=1000 costs weight 5, so 480 requests/minute is the hard ceiling. The
default here targets ~50% utilisation (1,200 weight/min = 240 requests/min) with a
250 ms minimum gap between request starts, which is a safe balance for history
backfills that run alongside live trading.

Both knobs are env-overridable:
  FTA_REST_WEIGHT_PER_MIN   (default 1200)
  FTA_REST_MIN_INTERVAL_S   (default 0.25)
"""
from __future__ import annotations

import threading
import time
from typing import List, Tuple


class RateLimiter:
    """Sliding-window weighted limiter with a minimum interval between acquisitions."""

    def __init__(self, weight_per_min: float = 1200.0, min_interval_s: float = 0.25,
                 window_s: float = 60.0):
        self.cap = max(1.0, float(weight_per_min))
        self.min_interval = max(0.0, float(min_interval_s))
        self.window = max(1.0, float(window_s))
        self._lock = threading.Lock()
        self._events: List[Tuple[float, float]] = []
        self._last = 0.0
        self.acquired = 0
        self.total_weight = 0.0
        self.total_wait_s = 0.0

    def acquire(self, weight: float = 5.0) -> float:
        """Block until `weight` budget is available, then reserve it. Returns seconds waited."""
        weight = max(0.0, float(weight))
        waited = 0.0
        while True:
            with self._lock:
                now = time.monotonic()
                self._events = [(t, w) for t, w in self._events if now - t < self.window]
                used = sum(w for _, w in self._events)
                wait = max(0.0, self.min_interval - (now - self._last))
                if used + weight > self.cap:
                    need = used + weight - self.cap
                    freed = 0.0
                    for t, w in self._events:
                        freed += w
                        if freed >= need:
                            wait = max(wait, self.window - (now - t))
                            break
                if wait <= 0:
                    self._last = now
                    self._events.append((now, weight))
                    self.acquired += 1
                    self.total_weight += weight
                    self.total_wait_s += waited
                    return waited
            time.sleep(wait)
            waited += wait

    def stats(self) -> dict:
        with self._lock:
            now = time.monotonic()
            used = sum(w for t, w in self._events if now - t < self.window)
            return {"requests": self.acquired, "weight_in_window": used, "cap_per_min": self.cap,
                    "min_interval_s": self.min_interval, "total_wait_s": round(self.total_wait_s, 2),
                    "utilization": round(used / self.cap, 3) if self.cap else 0.0}


_DEFAULT: RateLimiter | None = None
_DEFAULT_LOCK = threading.Lock()


def default_limiter() -> RateLimiter:
    """Process-wide limiter shared by every REST caller (threads and event loops)."""
    global _DEFAULT
    with _DEFAULT_LOCK:
        if _DEFAULT is None:
            import os
            try:
                cap = float(os.environ.get("FTA_REST_WEIGHT_PER_MIN", "1200"))
            except ValueError:
                cap = 1200.0
            try:
                gap = float(os.environ.get("FTA_REST_MIN_INTERVAL_S", "0.25"))
            except ValueError:
                gap = 0.25
            _DEFAULT = RateLimiter(weight_per_min=cap, min_interval_s=gap)
        return _DEFAULT
