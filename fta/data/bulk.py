"""Compat shim (one-way): implementation lives in fta_data.bulk."""
import sys as _sys
from fta_data import bulk as _m
_sys.modules[__name__] = _m
