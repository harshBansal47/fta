"""Logging shim for data package: uses fta.log when available, else stdout/stderr print."""
from __future__ import annotations
try:
    from fta.log import debug, info, warn, error, exception, log_every, log  # noqa: F401
except Exception:  # pragma: no cover
    import traceback, sys
    def _p(level, msg):
        print(f"[{level}] {msg}", file=sys.stdout)
    def debug(msg): _p("DEBUG", msg)
    def info(msg): _p("INFO", msg)
    def warn(msg): _p("WARN", msg)
    def error(msg): _p("ERROR", msg)
    def exception(msg): _p("ERROR", msg); traceback.print_exc()
    def log_every(key, msg, interval_s=60, level="info"): _p(level.upper(), msg)
    def log(msg, level="info"): _p(level.upper(), msg)
