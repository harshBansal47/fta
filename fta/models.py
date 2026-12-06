"""Compat shim (Phase 6): implementation lives in fta_data.models."""
import sys as _sys
from fta_data import models as _m
_sys.modules[__name__] = _m
