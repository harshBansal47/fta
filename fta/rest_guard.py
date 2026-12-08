"""Engine-side REST guard (budget + shared ban file).

Limitation: paper exit evaluation depends on fresh price; during a ban the
engine skips REST refreshes and may defer price-dependent exit checks.
"""
from __future__ import annotations

import time
from typing import Any, Callable

from fta_data.ban import is_banned, write_ban
from fta_data.rate_limit import RateLimiter


class RestGuard:
    def __init__(self, data_dir: str, weight_budget_per_min: float = 300.0):
        self.data_dir = data_dir
        self.limiter = RateLimiter(weight_per_min=float(weight_budget_per_min), min_interval_s=0.25)

    def banned(self) -> tuple[bool, float]:
        b, obj = is_banned(self.data_dir)
        if not b:
            return False, 0.0
        until = float((obj or {}).get("banned_until", 0) or 0)
        return True, max(0.0, until - time.time())

    def call(self, fn: Callable[..., Any], *args, weight: float = 1.0, **kwargs):
        """Run fn if not banned and budget allows. Returns (ok, value_or_error)."""
        b, rem = self.banned()
        if b:
            return False, RuntimeError(f"rest_banned:{rem:.0f}s")
        self.limiter.acquire(weight=weight)
        try:
            val = fn(*args, **kwargs)
            return True, val
        except Exception as e:  # noqa: BLE001
            code = getattr(e, "code", None)
            if code in (418, 429):
                ra = None
                resp = getattr(e, "headers", None)
                if resp is not None:
                    ra = resp.get("Retry-After")
                try:
                    wait = float(ra) if ra is not None else 60.0
                except Exception:
                    wait = 60.0
                until = time.time() + max(1.0, wait)
                try:
                    self.limiter.pause(wait)
                except Exception:
                    pass
                try:
                    write_ban(self.data_dir, until, f"http_{code}")
                except Exception:
                    pass
            return False, e
