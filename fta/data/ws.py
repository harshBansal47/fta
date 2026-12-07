"""Compat shim (one-way): implementation lives in fta_data.ws."""
import sys as _sys
from fta_data import ws as _m
_sys.modules[__name__] = _m
