"""Helpers for running independent BLOCKING calls concurrently (I/O fan-out only).

The trading/risk path stays synchronous on purpose (deterministic ordering of risk veto -> order -> stop).
`run_concurrently` uses ONE shared thread pool (no event loop created per call), bounds concurrency by
back-pressure on the submitter, propagates logging context to workers, and can return exceptions in place.
"""
from __future__ import annotations

import asyncio
import atexit
import contextvars
import os
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Iterable, List, Tuple

# (fn, args, kwargs)
Call = Tuple[Callable[..., Any], tuple, dict]

_POOL_PREFIX = "fta-io"
_pool = None
_pool_lock = threading.Lock()


def _get_pool() -> ThreadPoolExecutor:
    global _pool
    with _pool_lock:
        if _pool is None:
            _pool = ThreadPoolExecutor(max_workers=max(4, int(os.environ.get("FTA_IO_THREADS", "16"))),
                                       thread_name_prefix=_POOL_PREFIX)
            atexit.register(lambda: _pool.shutdown(wait=False, cancel_futures=True))
        return _pool


async def run_blocking(fn: Callable[..., Any], *args, **kwargs) -> Any:
    """Run one blocking function in the default thread pool."""
    return await asyncio.to_thread(fn, *args, **kwargs)


async def gather_blocking(calls: Iterable[Call], max_concurrency: int = 8) -> List[Any]:
    """Async entry point (FastAPI handlers): run blocking calls concurrently (bounded), results in order."""
    sem = asyncio.Semaphore(max(1, int(max_concurrency)))

    async def _one(fn, args, kwargs):
        async with sem:
            return await asyncio.to_thread(fn, *args, **kwargs)

    return await asyncio.gather(*[_one(fn, args, kwargs) for fn, args, kwargs in calls])


def run_concurrently(calls: Iterable[Call], max_concurrency: int = 8, *, return_exceptions: bool = False,
                     timeout: float | None = None) -> List[Any]:
    """Synchronous entry point for code already running in a worker thread. Results keep input order.

    - at most `max_concurrency` calls in flight (the submitter blocks, pool threads never wait on a semaphore);
    - runs inline when there is one call, concurrency is 1, or we are already inside the pool (no nested deadlock);
    - first exception is raised after all calls finished, unless return_exceptions=True (exceptions returned in place);
    - `timeout` (seconds) bounds the wait for each result.
    """
    calls = list(calls)
    if not calls:
        return []
    inline = (len(calls) == 1 or int(max_concurrency) <= 1
              or threading.current_thread().name.startswith(_POOL_PREFIX))
    results: List[Any] = [None] * len(calls)
    first_exc = None
    if inline:
        for i, (fn, args, kwargs) in enumerate(calls):
            try:
                results[i] = fn(*args, **kwargs)
            except Exception as e:  # noqa: BLE001
                if return_exceptions:
                    results[i] = e
                elif first_exc is None:
                    first_exc = e
        if first_exc is not None:
            raise first_exc
        return results
    pool = _get_pool()
    sem = threading.BoundedSemaphore(max(1, int(max_concurrency)))
    futs = []
    for fn, args, kwargs in calls:
        sem.acquire()
        ctx = contextvars.copy_context()
        fut = pool.submit(ctx.run, lambda f=fn, a=args, k=kwargs: f(*a, **k))
        fut.add_done_callback(lambda _f: sem.release())
        futs.append(fut)
    for i, fut in enumerate(futs):
        try:
            results[i] = fut.result(timeout=timeout)
        except Exception as e:  # noqa: BLE001
            if return_exceptions:
                results[i] = e
            elif first_exc is None:
                first_exc = e
    if first_exc is not None:
        raise first_exc
    return results
