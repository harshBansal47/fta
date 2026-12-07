"""Compat shim (one-way): implementation lives in fta_data.core."""
import sys as _sys
from fta_data import core as _m
_sys.modules[__name__] = _m
