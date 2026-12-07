"""Compat shim: raw storage in fta_data.store; book/sync in engine modules."""
from fta_data.store import *  # noqa: F401,F403
import fta_data.store as _impl  # noqa: F401
import sys as _sys
for _k, _v in _impl.__dict__.items():
    if not _k.startswith('__'):
        setattr(_sys.modules[__name__], _k, _v)
from fta.features import CandleBook  # noqa: F401
from fta.live_adapters import sync_closed_1m, backfill_range  # noqa: F401
# compat: some tests monkeypatch fta.data.store.compute_frame
from fta.indicators import compute_frame  # noqa: F401
