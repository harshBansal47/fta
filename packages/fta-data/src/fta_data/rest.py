"""Public REST facade for candle data.

Implementation lives in three focused modules:
  * `data.bulk`          - Binance Vision archive import (primary history source)
  * `data.fetch`         - paged REST klines (missing ranges / recent candles)
  * `data.history_build` - orchestration, task reconciliation, verification

This module keeps the original import path and patch point for callers/tests.
"""
from __future__ import annotations

import time
from typing import Optional

from fta_data.bulk import (BulkImporter, _parse_binance_kline_csv,
                           _prefetch_ordered, default_fetch_bytes)
from fta_data.fetch import (RestUnavailable, _fetch_page, _is_rate_limited,
                            _is_transient, _observe, _supports_timeout,
                            rest_fetch_range_async, rest_fetch_range_resumable)
from fta_data.history_build import build_history_from_bulk_then_rest
from fta_data.store import CandleStore


def _sleep_rate_limit(i: int, backoff: float = 0.25) -> None:
    """Legacy pacing helper kept for callers; the shared limiter now does pacing."""
    time.sleep(backoff)


__all__ = [
    "sync_closed_1m", "build_history_from_bulk_then_rest",
    "rest_fetch_range_async", "rest_fetch_range_resumable", "RestUnavailable",
    "BulkImporter", "default_fetch_bytes", "_fetch_page", "_parse_binance_kline_csv",
    "_prefetch_ordered", "_is_rate_limited", "_is_transient", "_observe",
    "_supports_timeout", "_sleep_rate_limit",
]
