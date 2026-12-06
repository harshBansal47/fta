"""Compat shim (Phase 6): implementation lives in fta_data.history_build."""
import sys as _sys
from fta_data import history_build as _m
_sys.modules[__name__] = _m
