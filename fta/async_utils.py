"""Small async helpers for running independent BLOCKING calls concurrently.

The trading/risk path stays synchronous on purpose (deterministic ordering of
risk veto -> order -> stop). These helpers are for I/O fan-out only: independent
REST reads, per-symbol setup, etc.
"""
from __future__ import annotations

import asyncio
from typing import Any, Callable, Iterable, List, Tuple

# (fn, args, kwargs)
Call = Tuple[Callable[..., Any], tuple, dict]


async def run_blocking(fn: Callable[..., Any], *args, **kwargs) -> Any:
    """Run one blocking function in the default thread pool."""
    return await asyncio.to_thread(fn, *args, **kwargs)


async def gather_blocking(calls: Iterable[Call], max_concurrency: int = 8) -> List[Any]:
    """Run independent blocking calls concurrently (bounded) and return results in order."""
    sem = asyncio.Semaphore(max(1, int(max_concurrency)))

    async def _one(fn, args, kwargs):
        async with sem:
            return await asyncio.to_thread(fn, *args, **kwargs)

    return await asyncio.gather(*[_one(fn, args, kwargs) for fn, args, kwargs in calls])


def run_concurrently(calls: Iterable[Call], max_concurrency: int = 8) -> List[Any]:
    """Synchronous entry point for code already running in a worker thread."""
    return asyncio.run(gather_blocking(calls, max_concurrency=max_concurrency))
