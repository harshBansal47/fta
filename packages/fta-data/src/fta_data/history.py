"""Background history builds, one daemon thread per symbol, bounded concurrency.

The runner loop only polls: `poll()` returns ("loading"|"done"|"error"|"waiting_connectivity"|"stopped", value)
instantly. `shutdown()` (or a shared stop event) actually cancels queued builds and makes running
builds stop at their next safe checkpoint, so "Stop runner" ends history work too.
"""
from __future__ import annotations

import threading
import time
from typing import Any, Callable, Dict, Optional, Tuple


class HistoryManager:
    def __init__(self, build: Callable[..., Any], *, max_workers: int = 2, retry_after_s: float = 300.0,
                 clock: Callable[[], float] = time.time, stop_event: Optional[threading.Event] = None):
        self._build, self._retry, self._clock = build, float(retry_after_s), clock
        self._sem = threading.BoundedSemaphore(max(1, int(max_workers)))
        self._lock = threading.Lock()
        self._st: Dict[str, dict] = {}
        self._stop = stop_event or threading.Event()
        self._own_stop = stop_event is None

    def stopped(self) -> bool:
        return self._stop.is_set()

    def _start(self, sym: str, kw: dict) -> None:
        st = {"status": "loading", "value": None, "at": self._clock()}
        self._st[sym] = st

        def work():
            if self.stopped():                         # do not start queued work after Stop
                with self._lock:
                    st.update(status="stopped", value=None, at=self._clock())
                return
            try:
                with self._sem:
                    if self.stopped():
                        raise InterruptedError("history build cancelled")
                    val = self._build(sym, **kw)
                new = ("stopped" if self.stopped() else "done", val)
            except Exception as e:  # noqa: BLE001
                from fta_data.log import exception
                if not isinstance(e, InterruptedError):
                    exception(f"history build failed for {sym}")
                new = ("stopped" if self.stopped() else "error", e)
            with self._lock:
                st.update(status=new[0], value=new[1], at=self._clock())
            from fta_data.log import info, warn
            if new[0] == "done":
                val = new[1] or {}
                complete = bool(val.get("history_ready"))
                (info if complete else warn)(
                    f"history {sym}: build {'complete' if complete else 'incomplete'} "
                    f"({val.get('history_candles', 0)}/{val.get('history_target_candles', 0)} candles, "
                    f"missing={val.get('missing_after', '?')}, errors={len(val.get('errors', []))})")
            elif new[0] == "stopped":
                info(f"history {sym}: build cancelled")
            else:
                warn(f"history {sym}: attempt failed; will retry in {self._retry:.0f}s")

        threading.Thread(target=work, name=f"fta-history-{sym}", daemon=True).start()

    def poll(self, sym: str, rebuild: Optional[Callable[[Any], bool]] = None, *,
             retry_allowed: Optional[Callable[[], bool]] = None, **build_kwargs) -> Tuple[str, Any]:
        """Start the build on first call; afterwards report state instantly.

        Incomplete results are retried after retry_after_s ONLY when `retry_allowed()`
        says the shared REST circuit is usable. An open circuit never restarts a build.
        """
        with self._lock:
            if self.stopped():
                return "stopped", None
            st = self._st.get(sym)
            if st is None:
                self._start(sym, build_kwargs)
                return "loading", None
            if st["status"] == "loading":
                return "loading", None
            if st["status"] == "stopped":
                return "stopped", st["value"]
            due = self._clock() - st["at"] >= self._retry
            allowed = True if retry_allowed is None else bool(retry_allowed())
            if due and allowed and (st["status"] == "error" or (rebuild is not None and rebuild(st["value"]))):
                self._start(sym, build_kwargs)
                return "loading", None
            if not allowed and (st["status"] == "error" or (rebuild is not None and rebuild(st["value"]))):
                return "waiting_connectivity", st["value"]
            return st["status"], st["value"]

    def shutdown(self) -> None:
        """Stop all builds at their next checkpoint; threads are daemons and are not joined."""
        self._stop.set()
        with self._lock:
            self._st.clear()
