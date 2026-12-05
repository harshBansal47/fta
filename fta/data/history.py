"""Background history builds, one daemon thread per symbol, bounded concurrency.

Before: the runner built each symbol's 365-day history inline, one symbol after another, blocking the whole loop
(and every other symbol) for the duration. Now builds run concurrently (bounded, to respect REST limits) and the
loop keeps polling: `poll()` returns ("loading"|"done"|"error", value) instantly."""
from __future__ import annotations

import threading
import time
from typing import Any, Callable, Dict, Optional, Tuple


class HistoryManager:
    def __init__(self, build: Callable[..., Any], *, max_workers: int = 2, retry_after_s: float = 300.0,
                 clock: Callable[[], float] = time.time):
        self._build, self._retry, self._clock = build, float(retry_after_s), clock
        self._sem = threading.BoundedSemaphore(max(1, int(max_workers)))
        self._lock = threading.Lock()
        self._st: Dict[str, dict] = {}

    def _start(self, sym: str, kw: dict) -> None:
        st = {"status": "loading", "value": None, "at": self._clock()}
        self._st[sym] = st

        def work():
            try:
                with self._sem:
                    val = self._build(sym, **kw)
                new = ("done", val)
            except Exception as e:  # noqa: BLE001
                from fta.log import exception
                exception(f"history build failed for {sym}")
                new = ("error", e)
            with self._lock:
                st.update(status=new[0], value=new[1], at=self._clock())
            from fta.log import info, warn
            if new[0] == "done":
                val = new[1] or {}
                complete = bool(val.get("history_ready"))
                (info if complete else warn)(
                    f"history {sym}: build {'complete' if complete else 'incomplete'} "
                    f"({val.get('history_candles', 0)}/{val.get('history_target_candles', 0)} candles, "
                    f"missing={val.get('missing_after', '?')}, errors={len(val.get('errors', []))})")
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
            st = self._st.get(sym)
            if st is None:
                self._start(sym, build_kwargs)
                return "loading", None
            if st["status"] == "loading":
                return "loading", None
            due = self._clock() - st["at"] >= self._retry
            allowed = True if retry_allowed is None else bool(retry_allowed())
            if due and allowed and (st["status"] == "error" or (rebuild is not None and rebuild(st["value"]))):
                self._start(sym, build_kwargs)
                return "loading", None
            if not allowed and (st["status"] == "error" or (rebuild is not None and rebuild(st["value"]))):
                return "waiting_connectivity", st["value"]
            return st["status"], st["value"]

    def shutdown(self) -> None:
        """Threads are daemons; nothing to join. Forget state so a restart rebuilds cleanly."""
        with self._lock:
            self._st.clear()
