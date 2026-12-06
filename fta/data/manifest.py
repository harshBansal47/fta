"""Compat shim (Phase 6): implementation lives in fta_data.manifest."""
import sys as _sys
from fta_data import manifest as _m
_sys.modules[__name__] = _m
