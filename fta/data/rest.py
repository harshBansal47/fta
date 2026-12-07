"""Compat shim: raw REST from fta_data.rest; book-coupled sync from engine adapter."""
import sys as _sys
from fta_data import rest as _m
from fta.live_adapters import sync_closed_1m
_m.sync_closed_1m = sync_closed_1m
_sys.modules[__name__] = _m
