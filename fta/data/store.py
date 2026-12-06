"""Compat shim (Phase 6): implementation lives in fta_data.store."""
import sys as _sys
from fta_data import store as _m
_sys.modules[__name__] = _m
