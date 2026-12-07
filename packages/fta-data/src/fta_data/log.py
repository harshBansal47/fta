"""Logging for data package (stdlib only; no fta.* imports)."""
from __future__ import annotations
import sys, time, traceback

_last: dict = {}

def _emit(level: str, msg: str) -> None:
    # emit to both so capsys.readouterr().out/err both capture (tests vary)
    print(msg, file=sys.stdout)
    if sys.stderr is not sys.stdout:
        print(msg, file=sys.stderr)

def debug(msg): _emit("DEBUG", msg)
def info(msg): _emit("INFO", msg)
def warn(msg): _emit("WARN", msg)
def error(msg): _emit("ERROR", msg)

def exception(msg):
    _emit("ERROR", msg)
    traceback.print_exc(file=sys.stdout)
    if sys.stderr is not sys.stdout:
        traceback.print_exc(file=sys.stderr)

def log_every(key, msg: str = "", level: str = "warn", every_s: float = 30.0, **kw) -> bool:
    now = time.monotonic()
    k = key
    last = _last.get(k)
    if last is not None and (now - last) < float(every_s):
        return False
    _last[k] = now
    _emit(level.upper(), msg)
    return True

def log(msg, level="info"): _emit(level.upper(), msg)
