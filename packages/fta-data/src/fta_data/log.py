"""Logging for data package (stdlib only; no fta.* imports).

Default: stdlib logger 'fta_data' to stderr, level honoured.
Host can redirect via set_sink(fn) where fn is called as fn(msg, level=<level>).
"""
from __future__ import annotations
import logging, sys, time, traceback

_l = logging.getLogger("fta_data")
if not _l.handlers:
    _h = logging.StreamHandler(sys.stderr)
    _h.setFormatter(logging.Formatter("%(message)s"))
    _l.addHandler(_h)
    _l.setLevel(logging.DEBUG)
    _l.propagate = False

_LEVEL = {"debug": logging.DEBUG, "info": logging.INFO, "warn": logging.WARNING,
          "warning": logging.WARNING, "error": logging.ERROR}
_sink = None  # callable(msg, level=...) preferred

def set_sink(fn):
    """Redirect all fta_data log output to fn(msg, level=...). Pass None to restore stdlib."""
    global _sink
    _sink = fn

def _emit(level: str, msg: str) -> None:
    lvl = str(level or "info").lower()
    fn = _sink
    if fn is not None:
        try:
            fn(msg, level=lvl)
        except TypeError:
            fn(lvl, msg)
        return
    _l.log(_LEVEL.get(lvl, logging.INFO), msg)

_last: dict = {}

def debug(msg): _emit("debug", msg)
def info(msg): _emit("info", msg)
def warn(msg): _emit("warn", msg)
def error(msg): _emit("error", msg)

def exception(msg):
    tb = traceback.format_exc()
    _emit("error", f"{msg}\n{tb}" if tb and tb.strip() != "NoneType: None" else str(msg))

def log_every(key, msg: str = "", level: str = "warn", every_s: float = 30.0, **kw) -> bool:
    now = time.monotonic()
    k = key
    last = _last.get(k)
    if last is not None and (now - last) < float(every_s):
        return False
    _last[k] = now
    _emit(str(level or "warn").lower(), msg)
    return True

def log(msg, level="info"): _emit(str(level or "info").lower(), msg)
