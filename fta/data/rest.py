"""Compat shim (Phase 6): implementation lives in fta_data.rest."""
import sys as _sys
from fta_data import rest as _m
_sys.modules[__name__] = _m
