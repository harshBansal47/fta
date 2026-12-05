"""Small coloured console logger used across the project.

- ANSI colours only when the stream is a TTY (so logs, tests and JSON output stay clean).
- `NO_COLOR` disables colour; `FORCE_COLOR=1` enables it for pipes/CI.
- `FTA_LOG_LEVEL` filters levels (default `debug` = show everything).
- Logging NEVER raises: a broken/non-blocking/closed console (e.g. debugger consoles, which can
  raise `AttributeError('characters_written')` from TextIOWrapper) is handled and the line is
  dropped rather than crashing the caller.
"""
from __future__ import annotations

import os
import sys
import threading
from typing import Optional

_RESET = "\033[0m"
_BOLD = "\033[1m"
_LEVELS = {
    "debug": ("DEBUG", "\033[90m"),   # grey
    "info": ("INFO", "\033[36m"),     # cyan
    "ok": ("OK", "\033[32m"),         # green
    "warn": ("WARN", "\033[33m"),     # yellow
    "error": ("ERROR", "\033[31m"),   # red
}
_ORDER = {"debug": 10, "info": 20, "ok": 20, "warn": 30, "error": 40}
_WRITE_LOCK = threading.Lock()


def color_enabled(stream=None) -> bool:
    if os.environ.get("NO_COLOR"):
        return False
    if os.environ.get("FORCE_COLOR", "").lower() in ("1", "true", "yes", "on"):
        return True
    st = stream or sys.stdout
    try:
        return bool(st.isatty())
    except Exception:  # noqa: BLE001
        return False


def min_level() -> str:
    """`FTA_LOG_LEVEL` (default `debug` = show everything; set `info` to quiet debug lines)."""
    return os.environ.get("FTA_LOG_LEVEL", "debug").strip().lower()


def format_line(msg: str, level: str = "info", *, color: bool = False) -> str:
    tag, col = _LEVELS.get(str(level).lower(), _LEVELS["info"])
    if color:
        return f"{col}{_BOLD}[{tag}]{_RESET} {msg}"
    return f"[{tag}] {msg}"


def _safe_write(stream, line: str) -> None:
    """Write one complete line without ever raising (thread-safe)."""
    with _WRITE_LOCK:
        try:
            stream.write(line + "\n")
            stream.flush()
            return
        except (BlockingIOError, OSError, ValueError, UnicodeError, AttributeError):
            pass
        # fall back to a raw fd write (handles TextIOWrapper failures / odd encodings)
        try:
            fd = stream.fileno()
            os.write(fd, (line + "\n").encode("utf-8", "replace"))
        except Exception:  # noqa: BLE001
            pass


def log(msg: str, level: str = "info", *, stream=None, color: Optional[bool] = None) -> None:
    """Print one coloured line. Warnings/errors default to stderr. Never raises."""
    try:
        lvl = str(level).lower()
        if _ORDER.get(lvl, 20) < _ORDER.get(min_level(), 10):
            return
        st = stream or (sys.stderr if lvl in ("warn", "error") else sys.stdout)
        if color is None:
            color = color_enabled(st)
        _safe_write(st, format_line(str(msg), lvl, color=color))
    except Exception:  # noqa: BLE001
        pass


def exception(msg: str, **kw) -> None:
    """Log an error with the current exception traceback (when inside an except block)."""
    import traceback
    tb = traceback.format_exc()
    text = msg if tb.strip() in ("NoneType: None", "") else f"{msg}\n{tb.rstrip()}"
    log(text, "error", **kw)


def debug(msg: str, **kw) -> None: log(msg, "debug", **kw)
def info(msg: str, **kw) -> None: log(msg, "info", **kw)
def ok(msg: str, **kw) -> None: log(msg, "ok", **kw)
def warn(msg: str, **kw) -> None: log(msg, "warn", **kw)
def error(msg: str, **kw) -> None: log(msg, "error", **kw)
