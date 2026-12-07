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
        self._external_used = 0.0
        self._pause_until = 0.0
        self.observations = 0
        self.bans = 0

    def acquire(self, weight: float = 5.0) -> float:
        """Block until `weight` budget is available, then reserve it. Returns seconds waited."""
        weight = max(0.0, float(weight))
        waited = 0.0
        while True:
            with self._lock:
                now = time.monotonic()
                self._events = [(t, w) for t, w in self._events if now - t < self.window]
                used = max(sum(w for _, w in self._events), self._external_used)
                pause = max(0.0, self._pause_until - now)
                wait = max(pause, self.min_interval - (now - self._last))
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

    def report_used_weight(self, used_1m) -> None:
        """Feedback from `X-MBX-USED-WEIGHT-1M`: all workers share one limiter."""
        try:
            used = float(used_1m)
        except (TypeError, ValueError):
            return
        with self._lock:
            self._external_used = max(0.0, used)
            self.observations += 1

    def pause(self, seconds: float) -> None:
        """Global pause on 418/429: no worker may send until the ban window ends."""
        try:
            sec = max(0.0, float(seconds))
        except (TypeError, ValueError):
            return
        with self._lock:
            self._pause_until = max(self._pause_until, time.monotonic() + sec)
            self.bans += 1

    def stats(self) -> dict:
        with self._lock:
            now = time.monotonic()
            used = max(sum(w for t, w in self._events if now - t < self.window), self._external_used)
            return {"requests": self.acquired, "weight_in_window": used, "cap_per_min": self.cap,
                    "min_interval_s": self.min_interval, "total_wait_s": round(self.total_wait_s, 2),
                    "utilization": round(used / self.cap, 3) if self.cap else 0.0,
                    "reported_weight": self._external_used, "observations": self.observations,
                    "bans": self.bans, "paused_s": round(max(0.0, self._pause_until - now), 1)}


_DEFAULT: RateLimiter | None = None
_DEFAULT_LOCK = threading.Lock()


def default_limiter() -> RateLimiter:
    """Process-wide limiter shared by every REST caller (threads and event loops)."""
    global _DEFAULT
    with _DEFAULT_LOCK:
        if _DEFAULT is None:
            import os
            try:
                cap = 1200.0
            except ValueError:
                cap = 1200.0
            try:
                gap = 0.25
            except ValueError:
                gap = 0.25
            _DEFAULT = RateLimiter(weight_per_min=cap, min_interval_s=gap)
        return _DEFAULT


def limiter_from_settings(settings) -> RestRateLimiter:
    """Build a limiter from DataSettings (no env reads)."""
    return RestRateLimiter(cap_per_min=float(getattr(settings, "weight_budget_per_min", 1200.0)),
                           min_interval_s=0.25)
