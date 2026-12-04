"""REST backfill/sync helpers for canonical candle store."""
from __future__ import annotations

import time
from typing import Optional

from fta.data.store import CandleStore, CandleBook, sync_closed_1m as _sync_closed_1m

def sync_closed_1m(broker, store: CandleStore, book: CandleBook, symbol: str, cfg=None, now_ms: Optional[int] = None):
    """Compat wrapper: accepts (broker,store,book,symbol,cfg) or original signature."""
    if now_ms is None:
        now_ms = int(time.time() * 1000)
    return _sync_closed_1m(broker, store, book, symbol, now_ms=now_ms)
