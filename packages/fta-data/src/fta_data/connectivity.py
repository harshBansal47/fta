"""REST connectivity preflight + shared circuit breaker for Binance fapi.

A single shared instance ensures every history worker agrees that the endpoint is
unreachable, so failed ranges are NOT retried every 300 seconds. Cooldown grows
exponentially up to 30 minutes; a successful preflight clears it immediately.
"""
from __future__ import annotations

import threading
import time
from typing import Optional

from fta_data.log import info, warn


class RestConnectivity:
    def __init__(self, *, base_cooldown_s: float = 60.0, max_cooldown_s: float = 1800.0,
                 clock=None):
        self.base = float(base_cooldown_s)
        self.max = float(max_cooldown_s)
        self.clock = clock or time.time
        self._lock = threading.Lock()
        self._ok: Optional[bool] = None
        self._cooldown_until = 0.0
        self._failures = 0
        self._last_error = ""
        self._last_check = 0.0
        self._last_success = 0.0
        self._checks = 0

    def available(self) -> bool:
        with self._lock:
            return self.clock() >= self._cooldown_until

    def cooldown_remaining(self) -> float:
        with self._lock:
            return max(0.0, self._cooldown_until - self.clock())

    def fail(self, error, *, source: str = "preflight") -> None:
        with self._lock:
            self._failures += 1
            self._ok = False
            self._last_error = str(error)[:500]
            self._last_check = self.clock()
            self._checks += 1
            delay = min(self.max, self.base * (2 ** max(0, self._failures - 1)))
            self._cooldown_until = self.clock() + delay
        warn(f"REST {source} failed ({self._last_error}); circuit open for {delay:.0f}s "
             f"(failure #{self._failures})")

    def succeed(self, *, source: str = "preflight") -> None:
        with self._lock:
            self._ok = True
            self._last_check = self.clock()
            self._last_success = self.clock()
            self._checks += 1
            self._failures = 0
            self._last_error = ""
            self._cooldown_until = 0.0
        info(f"REST {source} OK; circuit closed")

    def preflight(self, broker, symbol: str = "BTCUSDT", timeout: float = 3.0) -> bool:
        """One cheap public klines call. Never raises; records connectivity state."""
        if not self.available():
            warn(f"REST preflight skipped; circuit open for {self.cooldown_remaining():.0f}s")
            return False
        try:
            fn = broker.rest_klines
            try:
                fn(symbol, interval="1m", limit=1, timeout=timeout)
            except TypeError:                          # older brokers without timeout kw
                fn(symbol, interval="1m", limit=1)
            self.succeed()
            return True
        except Exception as e:  # noqa: BLE001
            self.fail(e)
            return False

    def status(self) -> dict:
        with self._lock:
            return {"ok": self._ok, "available": self.clock() >= self._cooldown_until,
                    "cooldown_remaining_s": round(max(0.0, self._cooldown_until - self.clock()), 1),
                    "failures": self._failures, "last_error": self._last_error,
                    "last_check_ts": self._last_check, "last_success_ts": self._last_success,
                    "checks": self._checks}


_DEFAULT: Optional[RestConnectivity] = None
_LOCK = threading.Lock()


def default_connectivity() -> RestConnectivity:
    global _DEFAULT
    with _LOCK:
        if _DEFAULT is None:
            _DEFAULT = RestConnectivity()
        return _DEFAULT
