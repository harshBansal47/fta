"""Compat shim (Phase 6): implementation lives in fta_data.connectivity."""
import sys as _sys
from fta_data import connectivity as _m
_sys.modules[__name__] = _m
