"""Compatibility: candle data operations."""
from fta_data.store import *  # noqa: F401,F403
from fta_data.stream import KlineStream  # noqa: F401
# CandleBook/sync_closed_1m/backfill_range moved to engine (fta.features / fta.live_adapters)
