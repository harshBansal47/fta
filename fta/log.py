"""Project logger. Same API as before (debug/info/ok/warn/error/exception/log, format_line, color_enabled, min_level) plus:

- ATOMIC console lines (one write under a lock): lines from many threads never interleave.
- UTC millisecond timestamp on every console line, and optional context (`with bind(symbol="BTCUSDT"):`).
- Optional ROTATING FILE sink fed through a bounded queue (producers never block on disk): `setup_logging()`.
  Text by default, JSON lines with FTA_LOG_JSON=1. Console and file levels are independent
  (FTA_LOG_LEVEL for console, FTA_FILE_LOG_LEVEL for the file; both default to debug).
- `log_every(key, msg, ...)` collapses error storms ("+N similar suppressed"); `timed(label, warn_ms)` times operations.
- Logging NEVER raises: a broken/non-blocking/closed console (debugger consoles can raise AttributeError
  ('characters_written'); non-blocking fds raise BlockingIOError) falls back to a raw fd write, then drops the line.
- ANSI colour only on a TTY; NO_COLOR disables, FORCE_COLOR=1 forces.
"""
from __future__ import annotations

import contextlib
import contextvars
import json
import logging
import logging.handlers
import os
import queue
import sys
import threading
import time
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
_PY_LEVEL = {"debug": logging.DEBUG, "info": logging.INFO, "ok": logging.INFO, "warn": logging.WARNING, "error": logging.ERROR}

_console_lock = threading.Lock()
_ctx: contextvars.ContextVar = contextvars.ContextVar("fta_log_ctx", default=())

# Console writes go through a daemon worker with a circuit breaker: if a console
# (e.g. a debugger or a full pipe) blocks, producers wait at most 0.5s once, then
# console output is abandoned and only the rotating file sink is used. This keeps
# the trading/GUI event loop responsive.
try:
    _console_max = max(100, int(os.environ.get("FTA_LOG_CONSOLE_QUEUE", "2000")))
except ValueError:
    _console_max = 2000
_console_q: "queue.Queue" = queue.Queue(maxsize=_console_max)
_console_broken = [False]
_console_retry_after = [0.0]
_console_dropped = [0]
_console_broken_lock = threading.Lock()


def _console_worker():
    while True:
        stream, line, done = _console_q.get()
        try:
            _safe_write(stream, line)
        finally:
            done.set()
            _console_q.task_done()


threading.Thread(target=_console_worker, name="fta-console", daemon=True).start()


def _console_emit(stream, line: str) -> None:
    now = time.monotonic()
    with _console_broken_lock:
        if _console_broken[0]:
            if now < _console_retry_after[0]:
                return                              # console stalled, file sink still has the line
            _console_broken[0] = False              # periodic retry (console may recover)
    done = threading.Event()
    try:
        _console_q.put_nowait((stream, line, done))
    except queue.Full:
        with _console_broken_lock:
            _console_dropped[0] += 1
        return
    if not done.wait(timeout=0.5):                 # console stalled -> stop using it for a while
        with _console_broken_lock:
            _console_broken[0] = True
            _console_retry_after[0] = time.monotonic() + 60.0
            try:
                _to_file("error", "console output stalled; continuing with file log only "
                                  "(set FTA_LOG_FILE=off only if you do not need logs)")
            except Exception:  # noqa: BLE001
                pass


def console_health() -> dict:
    with _console_broken_lock:
        return {"console_ok": not _console_broken[0], "pending": _console_q.qsize(),
                "queue_max": _console_max, "dropped": _console_dropped[0],
                "retry_in_s": round(max(0.0, _console_retry_after[0] - time.monotonic()), 1)}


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


def format_line(msg: str, level: str = "info", *, color: bool = False) -> str:
    tag, col = _LEVELS.get(str(level).lower(), _LEVELS["info"])
    if color:
        return f"{col}{_BOLD}[{tag}]{_RESET} {msg}"
    return f"[{tag}] {msg}"


def min_level() -> str:
    """`FTA_LOG_LEVEL` for the CONSOLE (default `debug` = show everything; `info` quiets debug lines)."""
    return os.environ.get("FTA_LOG_LEVEL", "debug").strip().lower()


def _file_level() -> str:
    return os.environ.get("FTA_FILE_LOG_LEVEL", "debug").strip().lower()


@contextlib.contextmanager
def bind(**fields):
    """Attach context (e.g. symbol) to every log line emitted inside the block, including from pooled tasks."""
    cur = dict(_ctx.get())
    cur.update({k: v for k, v in fields.items() if v is not None})
    tok = _ctx.set(tuple(cur.items()))
    try:
        yield
    finally:
        _ctx.reset(tok)


def _ts() -> str:
    now = time.time()
    t = time.gmtime(now)
    return f"{t.tm_hour:02d}:{t.tm_min:02d}:{t.tm_sec:02d}.{int((now % 1) * 1000):03d}"


# ---------------- file sink (rotating, queue-fed) ----------------
class _DropQueueHandler(logging.handlers.QueueHandler):
    dropped = 0

    def enqueue(self, record):                       # never block the caller; count drops instead
        try:
            self.queue.put_nowait(record)
        except queue.Full:
            type(self).dropped += 1


class _TextFmt(logging.Formatter):
    def format(self, record):
        ts = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(record.created)) + f".{int(record.msecs):03d}Z"
        ctx = getattr(record, "fta_ctx", None)
        c = (" {" + ",".join(f"{k}={v}" for k, v in ctx.items()) + "}") if ctx else ""
        return f"{ts} {getattr(record, 'fta_level', record.levelname):<5} [{getattr(record, 'fta_thread', '?')}]{c} {record.getMessage()}"


class _JsonFmt(logging.Formatter):
    def format(self, record):
        ts = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(record.created)) + f".{int(record.msecs):03d}Z"
        return json.dumps({"ts": ts, "level": getattr(record, "fta_level", record.levelname),
                           "thread": getattr(record, "fta_thread", "?"), **(getattr(record, "fta_ctx", None) or {}),
                           "msg": record.getMessage()}, default=str)


_sink = {"listener": None, "logger": None, "path": None}
_sink_lock = threading.Lock()


def setup_logging(path: Optional[str] = None, *, json_lines: Optional[bool] = None, max_bytes: int = 10_000_000,
                  backups: int = 5, queue_size: int = 10_000) -> Optional[str]:
    """Enable the rotating file sink (idempotent). path defaults to $FTA_LOG_FILE or logs/fta.log;
    FTA_LOG_FILE=off disables. Returns the path in use (or None)."""
    path = path if path is not None else os.environ.get("FTA_LOG_FILE", "logs/fta.log")
    if str(path).strip().lower() in ("", "off", "0", "false", "none"):
        return None
    with _sink_lock:
        if _sink["listener"] is not None:
            return _sink["path"]
        d = os.path.dirname(os.path.abspath(path))
        os.makedirs(d, exist_ok=True)
        handler = logging.handlers.RotatingFileHandler(path, maxBytes=max_bytes, backupCount=backups, encoding="utf-8")
        use_json = json_lines if json_lines is not None else os.environ.get("FTA_LOG_JSON", "").lower() in ("1", "true", "yes", "on")
        handler.setFormatter(_JsonFmt() if use_json else _TextFmt())
        q: queue.Queue = queue.Queue(maxsize=queue_size)
        listener = logging.handlers.QueueListener(q, handler, respect_handler_level=False)
        listener.start()
        lg = logging.getLogger("fta.filesink")
        lg.handlers[:] = [_DropQueueHandler(q)]
        lg.propagate = False
        lg.setLevel(logging.DEBUG)
        _sink.update(listener=listener, logger=lg, path=path)
        import atexit
        atexit.register(shutdown_logging)
        return path


def shutdown_logging(timeout_s: float = 2.0) -> None:
    """Flush and stop the file sink; NEVER hang (bounded join on a daemon flusher)."""
    with _sink_lock:
        lst, lg = _sink["listener"], _sink["logger"]
        if lst is not None:
            t = threading.Thread(target=lst.stop, name="fta-log-flush", daemon=True)
            t.start()
            t.join(timeout=max(0.0, float(timeout_s)))   # if it is still stuck, leave it as a daemon
        if lg is not None:
            lg.handlers[:] = []
        _sink.update(listener=None, logger=None, path=None)


def _to_file(lvl: str, text: str) -> None:
    lg = _sink["logger"]
    if lg is None or _ORDER.get(lvl, 20) < _ORDER.get(_file_level(), 10):
        return
    try:
        lg.log(_PY_LEVEL.get(lvl, logging.INFO), text,
               extra={"fta_level": _LEVELS.get(lvl, _LEVELS["info"])[0], "fta_thread": threading.current_thread().name,
                      "fta_ctx": dict(_ctx.get()) or None})
    except Exception:                                # noqa: BLE001
        pass


def _safe_write(stream, line: str) -> None:
    """Write one complete line without ever raising.

    Atomicity comes from the single console worker thread (one writer), NOT from a
    lock held across the write: a stalled console must not block other threads.
    """
    try:
        stream.write(line + "\n")
        stream.flush()
        return
    except (BlockingIOError, OSError, ValueError, UnicodeError, AttributeError):
        pass
    try:                                             # raw fd fallback (TextIOWrapper failures / odd encodings)
        os.write(stream.fileno(), (line + "\n").encode("utf-8", "replace"))
    except Exception:                                # noqa: BLE001
        pass


def log(msg: str, level: str = "info", *, stream=None, color: Optional[bool] = None) -> None:
    """Emit one line. Warnings/errors default to stderr. Console writes are atomic; file writes are queued. Never raises."""
    try:
        lvl = str(level).lower()
        text = str(msg)
        _to_file(lvl, text)
        if _ORDER.get(lvl, 20) < _ORDER.get(min_level(), 10):
            return
        st = stream or (sys.stderr if lvl in ("warn", "error") else sys.stdout)
        if color is None:
            color = color_enabled(st)
        ctx = _ctx.get()
        prefix = ("[" + ",".join(str(v) for _, v in ctx) + "] ") if ctx else ""
        _console_emit(st, f"{_ts()} {format_line(prefix + text, lvl, color=color)}")
    except Exception:                                # noqa: BLE001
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


# ---------------- rate limiting + timing ----------------
_every: dict = {}
_every_lock = threading.Lock()


def log_every(key, msg: str, level: str = "warn", every_s: float = 30.0, **kw) -> bool:
    """Log at most once per `every_s` for `key`; suppressed repeats are counted and reported on the next emit."""
    now = time.monotonic()
    with _every_lock:
        n, last = _every.get(key, (0, None))
        if last is not None and now - last < every_s:
            _every[key] = (n + 1, last)
            return False
        _every[key] = (0, now)
        if len(_every) > 2000:                       # bound memory
            for k in sorted(_every, key=lambda x: _every[x][1] or 0)[:500]:
                _every.pop(k, None)
    log(msg + (f" (+{n} similar suppressed)" if n else ""), level, **kw)
    return True


class timed(contextlib.ContextDecorator):
    """`with timed("sync BTCUSDT", warn_ms=800):` or `@timed("frames")`. Logs duration; WARN when slower than warn_ms."""

    def __init__(self, label: str, warn_ms: float = 1000.0, level: str = "debug"):
        self.label, self.warn_ms, self.level, self.ms, self._t0 = label, float(warn_ms), level, 0.0, 0.0

    def _recreate_cm(self):                          # fresh state per call (thread-safe decorator use)
        return timed(self.label, self.warn_ms, self.level)

    def __enter__(self):
        self._t0 = time.perf_counter()
        return self

    def __exit__(self, et, ev, tb):
        self.ms = (time.perf_counter() - self._t0) * 1000.0
        slow = self.ms >= self.warn_ms
        log(f"{self.label} took {self.ms:.0f} ms" + (" (failed)" if et else "") + (" [SLOW]" if slow else ""),
            "warn" if slow else self.level)
        return False
