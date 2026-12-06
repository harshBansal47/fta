"""Compat shim (Phase 6): implementation lives in fta_data.candles."""
import sys as _sys
from fta_data import candles as _m
_sys.modules[__name__] = _m
