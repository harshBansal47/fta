"""Compat shim (one-way): implementation lives in fta_data.rate_limit."""
import sys as _sys
from fta_data import rate_limit as _m
_sys.modules[__name__] = _m
