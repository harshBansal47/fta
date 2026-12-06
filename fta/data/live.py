"""Compat shim (Phase 6): implementation lives in fta_data.live."""
import sys as _sys
from fta_data import live as _m
_sys.modules[__name__] = _m
