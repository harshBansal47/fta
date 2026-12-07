"""Low-level paged REST kline collection.

One page = one Binance `/fapi/v1/klines` request, paced by the shared limiter,
retried on transient errors, written via the canonical CandleStore. Nothing in
this module knows about bulk archives or the full-year build orchestration.
"""
from __future__ import annotations

import asyncio
import os
import time
from typing import Callable, Optional

from fta_data.store import CandleStore, BASE_MS


class RestUnavailable(Exception):
    """The shared REST circuit breaker is open; no request was attempted."""


def _is_rate_limited(exc: Exception) -> bool:
    s = str(exc)
    code = getattr(exc, "code", None)
    return code in (418, 429) or "429" in s or "418" in s or "-1003" in s


def _is_transient(exc: Exception) -> bool:
    """Network/timeout/server errors worth retrying (bad requests are not)."""
    import socket
    import urllib.error
    if isinstance(exc, (TimeoutError, socket.timeout, ConnectionError)):
        return True
    if isinstance(exc, urllib.error.HTTPError):           # before URLError (subclass)
        return exc.code >= 500 or exc.code in (418, 429)
    if isinstance(exc, urllib.error.URLError):
        return True
    return getattr(exc, "code", None) in (418, 429) or _is_rate_limited(exc)


def _supports_timeout(fn) -> bool:
    import inspect
    try:
        return "timeout" in inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return False


_weight_fn = None  # optional neutral hook

def set_weight_fn(fn):
    global _weight_fn
    _weight_fn = fn

def _observe(broker, limiter) -> None:
    """Feed reported weight back into the shared limiter (hook or broker.last_used_weight). No fta.* imports."""
    if limiter is None:
        return
    try:
        fn = _weight_fn or getattr(broker, "last_used_weight", None)
        if fn is None:
            return
        used = fn()
        if used is not None:
            limiter.report_used_weight(used)
    except Exception:  # noqa: BLE001
        pass


def _klines_weight(limit: int) -> float:
    """Binance klines weight by requested row count."""
    if limit <= 100:
        return 2.0
    if limit <= 2000:
        return 5.0
    if limit <= 5000:
        return 50.0
    return 50.0


def _retry_budget_default() -> float:
    try:
        return float(os.environ.get("FTA_REST_RETRY_BUDGET_S", "90"))
    except ValueError:
        return 90.0


def _fetch_page(broker, symbol: str, a_ms: int, b_ms: int, page: int, *, timeout: Optional[float],
                max_retries: int, retry_budget_s: Optional[float] = None, limiter=None,
                weight: Optional[float] = None, connectivity=None) -> list:
    """Fetch one page with pacing, bounded retries and logged failures."""
    from fta_data.rate_limit import default_limiter
    from fta_data.log import debug, exception, warn

    limiter = limiter or default_limiter()
    weight = weight if weight is not None else _klines_weight(page)
    kwargs = {"interval": "1m", "start": a_ms // 1000, "end": b_ms // 1000 - 1,
              "limit": min(page, 1000)}
    if timeout is not None and _supports_timeout(broker.rest_klines):
        kwargs["timeout"] = timeout
    deadline = (time.time() + float(retry_budget_s)) if retry_budget_s else None
    consecutive = 0
    for attempt in range(max(1, max_retries)):
        waited = limiter.acquire(weight=weight)
        if waited > 1.0:
            debug(f"REST klines {symbol}: rate limiter waited {waited:.2f}s")
        t0 = time.time()
        try:
            batch = broker.rest_klines(symbol, **kwargs)
            _observe(broker, limiter)
        except Exception as e:  # noqa: BLE001
            _observe(broker, limiter)
            if getattr(e, "code", None) in (418, 429):
                if connectivity is not None:
                    connectivity.fail(e, source="429/418")
                limiter.pause(getattr(broker, "ban_remaining", lambda: 60.0)())
                raise RestUnavailable(str(e)) from e
            consecutive += 1
            if _is_transient(e) and attempt < max_retries - 1 and consecutive < 3:
                delay = min(120.0, max(float(2 ** attempt) + 1.0,
                                       float(getattr(broker, "ban_remaining", lambda: 0.0)())))
                if deadline is not None and time.time() + delay > deadline:
                    warn(f"REST klines {symbol} failed ({type(e).__name__}: {e}); retry budget exhausted")
                    raise
                warn(f"REST klines {symbol} failed ({type(e).__name__}: {e}); "
                     f"retry {attempt + 1}/{max_retries - 1} in {delay:.0f}s")
                time.sleep(delay)
                continue
            exception(f"REST klines {symbol} [{a_ms // 1000}..{b_ms // 1000}) failed permanently")
            raise
        consecutive = 0
        # logging is OUTSIDE the request try: a broken console must not look like a fetch error
        debug(f"REST klines {symbol} [{a_ms // 1000}..{b_ms // 1000}) rows={len(batch or [])} "
              f"in {time.time() - t0:.2f}s")
        return batch
    return []


class _Progress:
    """Throttled percent/rate/ETA logging for one long collection pass."""

    def __init__(self, symbol: str, total_minutes: int, started: float,
                 callback: Optional[Callable[[dict], None]]):
        self.symbol = symbol
        self.total = max(1, total_minutes)
        self.started = started
        self.callback = callback
        self.last_pct = 0.0
        self.last_log = 0.0

    def emit(self, *, cursor_ms: int, start_ms: int, end_ms: int, requests: int, fetched: int) -> None:
        from fta_data.log import info
        done = max(1, (cursor_ms - start_ms) // BASE_MS)
        pct = min(100.0, 100.0 * done / self.total)
        if self.callback:
            self.callback({"phase": "rest", "requests": requests, "fetched": fetched,
                           "cursor_ms": cursor_ms, "start_ms": start_ms, "end_ms": end_ms,
                           "pct": round(pct, 1)})
        now = time.time()
        if pct - self.last_pct >= 10 or now - self.last_log >= 10:
            elapsed = max(0.1, now - self.started)
            rate = done / elapsed
            eta = (self.total - done) / rate if rate > 0 else 0.0
            info(f"REST history {self.symbol}: {pct:.0f}% ({done}/{self.total} min, "
                 f"rows={fetched}, requests={requests}, {rate:.0f} min/s, ETA {eta:.0f}s)")
            self.last_pct, self.last_log = pct, now


async def rest_fetch_range_async(broker, store: CandleStore, symbol: str, start_ms: int, end_ms: int, *,
                                 page: int = 1000, pause_s: float = 0.0, max_retries: int = 8,
                                 progress: Optional[Callable[[dict], None]] = None,
                                 resume_existing: bool = True, timeout: Optional[float] = 30.0,
                                 max_concurrency: int = 3, retry_budget_s: Optional[float] = None,
                                 limiter=None, connectivity=None, preflight: bool = False,
                                 stop=None) -> dict:
    """Chunked REST fetch: shared pacing, bounded concurrency, ordered writes."""
    import concurrent.futures
    from fta_data.connectivity import default_connectivity
    from fta_data.rate_limit import default_limiter
    from fta_data.log import info, warn

    async def gather_blocking(calls, max_concurrency=4):
        loop = asyncio.get_running_loop()
        def run_one(c):
            fn, args, kwargs = c
            return fn(*args, **kwargs)
        with concurrent.futures.ThreadPoolExecutor(max_workers=max_concurrency) as ex:
            return await asyncio.gather(*[loop.run_in_executor(ex, run_one, c) for c in calls])

    limiter = limiter or default_limiter()
    connectivity = connectivity or default_connectivity()
    if preflight and not connectivity.preflight(broker, symbol):
        return {"fetched": 0, "requests": 0, "start_ms": start_ms, "end_ms": end_ms,
                "error": connectivity.status().get("last_error", "unreachable"), "skipped": True,
                "connectivity": connectivity.status()}

    start_ms, end_ms = (int(start_ms) // BASE_MS) * BASE_MS, (int(end_ms) // BASE_MS) * BASE_MS
    cursor = start_ms
    if resume_existing:
        last = store.last_open_time(symbol, "1m")
        if last is not None and start_ms <= last < end_ms:
            cursor = last + BASE_MS
    retry_budget_s = retry_budget_s if retry_budget_s is not None else _retry_budget_default()
    tracker = _Progress(symbol, (end_ms - cursor) // BASE_MS, time.time(), progress)
    fetched = requests = 0
    info(f"REST history {symbol}: fetching {cursor // 1000}..{end_ms // 1000} "
         f"({tracker.total} minutes, resume={resume_existing}, concurrency={max(1, int(max_concurrency))})")

    while cursor < end_ms:
        if stop is not None and stop.is_set():
            info(f"REST history {symbol}: stopped by operator")
            break
        while resume_existing and cursor < end_ms and store.has_open_time(symbol, cursor, "1m"):
            cursor += BASE_MS
        if cursor >= end_ms:
            break
        n_pages = max(1, min(int(max_concurrency),
                             (end_ms - cursor + page * BASE_MS - 1) // (page * BASE_MS)))
        starts = [cursor + i * page * BASE_MS for i in range(n_pages)]
        calls = [(_fetch_page, (broker, symbol, st, min(st + page * BASE_MS, end_ms), page),
                  {"timeout": timeout, "max_retries": max_retries, "retry_budget_s": retry_budget_s,
                   "limiter": limiter, "connectivity": connectivity, "weight": _klines_weight(page)})
                 for st in starts]
        try:
            results = await gather_blocking(calls, max_concurrency=n_pages)
        except RestUnavailable as e:
            warn(f"REST history {symbol}: circuit open, stopping collection ({e})")
            break
        requests += len(calls)
        batch_stop = stop_all = False
        for st, batch in zip(starts, results):
            if batch_stop:
                break
            page_end = min(st + page * BASE_MS, end_ms)
            closed = [c for c in (batch or []) if st <= int(c.t) * 1000 < page_end]
            if not closed:
                warn(f"REST history {symbol}: no candles returned from {st // 1000}; stopping this pass")
                batch_stop, stop_all = True, (st == starts[0])
                break
            await asyncio.to_thread(store.write_many, closed, symbol, "1m", "rest")
            fetched += len(closed)
            nxt = (int(closed[-1].t) + 60) * 1000
            cursor = nxt if nxt > cursor else cursor + BASE_MS
            if nxt < page_end:
                batch_stop = True                        # short page: exchange gap
            tracker.emit(cursor_ms=cursor, start_ms=start_ms, end_ms=end_ms,
                         requests=requests, fetched=fetched)
        if stop_all:
            break
        if pause_s:
            await asyncio.sleep(pause_s)
    try:
        info(f"REST history {symbol}: done, fetched={fetched} requests={requests} "
             f"limiter={limiter.stats()}")
    except Exception:  # noqa: BLE001
        info(f"REST history {symbol}: done, fetched={fetched} requests={requests}")
    return {"fetched": fetched, "requests": requests, "start_ms": start_ms, "end_ms": end_ms,
            "connectivity": connectivity.status(), "limiter": limiter.stats(),
            "last_success_ts": time.time() if fetched else 0.0}


def rest_fetch_range_resumable(broker, store: CandleStore, symbol: str, start_ms: int, end_ms: int, **kw) -> dict:
    """Sync wrapper: safe from a plain thread or from inside a running event loop."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(rest_fetch_range_async(broker, store, symbol, start_ms, end_ms, **kw))
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=1) as ex:
        return ex.submit(lambda: asyncio.run(
            rest_fetch_range_async(broker, store, symbol, start_ms, end_ms, **kw))).result()
