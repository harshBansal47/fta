"""Persistent canonical candle store (1m base) + derived higher-TF frames.

Canonical candle data = Parquet files (partitioned by symbol/month/day), atomic writes,
dedup by (symbol,interval,open_time). Metadata (gaps/conflicts) in small SQLite.
REST is authoritative on conflicts. No WS-only truth.
"""
from __future__ import annotations

import glob
import json
import os
from collections import OrderedDict
import queue
import sqlite3
import threading
import time
from typing import Dict, Iterable, List, Optional

import pyarrow as pa
import pyarrow.parquet as pq

from fta_data.models import Candle, WARMUP

def compute_frame(*a, **k):
    """Lazy wrapper (keeps module-level name for monkeypatch compat; avoids hard import at module load)."""
    from fta.indicators import compute_frame as _cf
    return _cf(*a, **k)

BASE_MS = 60_000
BASE_S = 60
TF_SECONDS = {"1m": 60, "5m": 300, "15m": 900, "30m": 1800,
              "1h": 3600, "4h": 14400, "1d": 86400, "1w": 604800}
DERIVED_TFS = ("5m", "15m", "30m", "1h", "4h", "1d", "1w")
WEEKLY_FRAME_WARMUP = 45
HISTORY_DAYS = 365

CANDLE_SCHEMA = pa.schema([
    ("symbol", pa.string()), ("interval", pa.string()), ("open_time", pa.int64()),
    ("o", pa.float64()), ("h", pa.float64()), ("l", pa.float64()), ("c", pa.float64()), ("v", pa.float64()),
    ("quote_volume", pa.float64()), ("trades", pa.int64()), ("taker_buy_base", pa.float64()),
    ("source", pa.string()), ("ingested_at", pa.int64()), ("is_filled", pa.bool_()),
])

META_SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
CREATE TABLE IF NOT EXISTS gaps (
  symbol TEXT NOT NULL, interval TEXT NOT NULL, start INTEGER NOT NULL, end INTEGER NOT NULL,
  detected_at INTEGER NOT NULL, filled_at INTEGER, attempts INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL,
  PRIMARY KEY(symbol, interval, start, end)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS conflicts (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  symbol TEXT NOT NULL, open_time INTEGER NOT NULL,
  rest_values TEXT NOT NULL, ws_values TEXT NOT NULL, resolved_to TEXT NOT NULL, ts INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS history_tasks (
  symbol TEXT NOT NULL, interval TEXT NOT NULL, start INTEGER NOT NULL, end INTEGER NOT NULL,
  status TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, last_error TEXT NOT NULL DEFAULT '',
  updated_at INTEGER NOT NULL, completed_at INTEGER,
  PRIMARY KEY(symbol, interval, start, end)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS history_status (
  symbol TEXT PRIMARY KEY, payload TEXT NOT NULL, updated_at INTEGER NOT NULL
) WITHOUT ROWID;
"""


def required_1m(warmup: int = WARMUP) -> int:
    """1m candles needed so the SLOWEST required frame (4h) can warm up: (warmup+5) 4h bars + one bucket of slack.
    A smaller window silently yields no 1h/4h frames, which blocks every entry ("insufficient_frames")."""
    return (int(warmup) + 5) * (TF_SECONDS["4h"] // 60) + TF_SECONDS["4h"] // 60


def _now_ms() -> int:
    return int(time.time() * 1000)


def _canon_ot(t) -> int:
    ot = int(t) * 1000 if int(t) < 10**12 else int(t)
    return (ot // BASE_MS) * BASE_MS


def _bucket_start_ms(open_ms: int, tf: str) -> int:
    bucket_ms = TF_SECONDS[tf] * 1000
    if tf == "1w":
        monday_offset_ms = 3 * 24 * 60 * 60 * 1000
        return ((open_ms + monday_offset_ms) // bucket_ms) * bucket_ms - monday_offset_ms
    return (open_ms // bucket_ms) * bucket_ms


def _canon_row(symbol: str, interval: str, c: Candle, source: str, ingested_at: Optional[int] = None) -> dict:
    ot = _canon_ot(c.t)
    return {
        "symbol": symbol, "interval": interval, "open_time": ot,
        "o": float(c.o), "h": float(c.h), "l": float(c.l), "c": float(c.c), "v": float(c.v),
        "quote_volume": float(getattr(c, "quote_volume", 0.0) or 0.0),
        "trades": int(getattr(c, "trades", 0) or 0),
        "taker_buy_base": float(getattr(c, "taker_buy_base", 0.0) or 0.0),
        "source": source, "ingested_at": int(ingested_at or _now_ms()),
        "is_filled": bool(getattr(c, "is_filled", False)),
    }


def _same_values(a: dict, b: dict) -> bool:
    keys = ["o", "h", "l", "c", "v", "quote_volume", "trades", "taker_buy_base"]
    for k in keys:
        va, vb = a.get(k), b.get(k)
        if isinstance(va, (int, float)) and isinstance(vb, (int, float)):
            if abs(float(va) - float(vb)) > 1e-12:
                return False
        elif va != vb:
            return False
    return True


def _normalize_row(r: dict) -> dict:
    if "is_filled" not in r:
        r["is_filled"] = False
    return r


def _row_to_candle(r: dict) -> Candle:
    c = Candle(t=int(r["open_time"]) // 1000, o=float(r["o"]), h=float(r["h"]), l=float(r["l"]), c=float(r["c"]), v=float(r["v"]))
    c.quote_volume = float(r.get("quote_volume", 0.0) or 0.0)
    c.trades = int(r.get("trades", 0) or 0)
    c.taker_buy_base = float(r.get("taker_buy_base", 0.0) or 0.0)
    c.is_filled = bool(r.get("is_filled", False))
    return c


_OT_CACHE: "OrderedDict" = OrderedDict()
_OT_LOCK = threading.Lock()


def _open_times(path: str, include_filled: bool):
    """Set of open_times in one day partition, cached by (path, mtime, size, flag): resuming a long build no longer
    re-reads a Parquet file for every minute. Unreadable/missing file -> None."""
    try:
        st = os.stat(path)
    except OSError:
        return None
    key = (path, st.st_mtime_ns, st.st_size, include_filled)
    with _OT_LOCK:
        hit = _OT_CACHE.get(key)
        if hit is not None:
            _OT_CACHE.move_to_end(key)
            return hit
    try:
        cols = ["open_time"] if include_filled else ["open_time", "is_filled"]
        rows = pq.read_table(path, columns=cols).to_pylist()
    except Exception:
        return None
    ots = {int(r["open_time"]) for r in rows if include_filled or not bool(r.get("is_filled", False))}
    with _OT_LOCK:
        _OT_CACHE[key] = ots
        while len(_OT_CACHE) > 16:
            _OT_CACHE.popitem(last=False)
    return ots


class CandleStore:
    """Parquet canonical candle data + SQLite metadata. Single writer lock for candle partitions.

    Phase 2: OS-level exclusive writer lockfile (single writer). `readonly=True` forbids writes.
    Engine process hosts WS+REST writer and holds lock for now (separate recorder deferred).
    """

    def __init__(self, path: str = "candles.db", batch_size: int = 200, flush_interval_s: float = 0.25, readonly: bool = False):
        self.path = path
        self.base_dir = path if os.path.isdir(path) or not os.path.splitext(path)[1] else os.path.splitext(path)[0] + "_parquet"
        self.meta_path = path if path.endswith(".db") else os.path.join(self.base_dir, "meta.db")
        self.readonly = bool(readonly)
        os.makedirs(self.base_dir, exist_ok=True)
        os.makedirs(os.path.dirname(self.meta_path) or ".", exist_ok=True)
        self.batch_size = batch_size
        self.flush_interval_s = flush_interval_s
        self._q: "queue.Queue[dict]" = queue.Queue()
        self._stop = threading.Event()
        self._write_lock = threading.Lock()
        self._lock_fd = None
        self._acquire_os_lock()
        self._writer = threading.Thread(target=self._writer_loop, daemon=True, name="candle-writer")
        self._init_meta()
        if not self.readonly:
            self._writer.start()

    def _acquire_os_lock(self) -> None:
        """OS-level single-writer lock. Writer takes exclusive non-blocking flock; readers do not write."""
        import fcntl
        lock_path = os.path.join(self.base_dir, ".writer.lock")
        fd = open(lock_path, "a+")
        self._lock_fd = fd
        if self.readonly:
            # read-only: do not take exclusive lock (writer may hold it); never write
            return
        try:
            fcntl.flock(fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as e:
            fd.close(); self._lock_fd = None
            raise RuntimeError(f"CandleStore writer lock busy (single writer only): {lock_path}") from e

    def _release_os_lock(self) -> None:
        try:
            if self._lock_fd is not None:
                import fcntl
                try: fcntl.flock(self._lock_fd.fileno(), fcntl.LOCK_UN)
                except Exception: pass
                try: self._lock_fd.close()
                except Exception: pass
        finally:
            self._lock_fd = None

    def _connect_meta(self, *, readonly: Optional[bool] = None) -> sqlite3.Connection:
        ro = self.readonly if readonly is None else bool(readonly)
        if ro:
            # read-only metadata connection (no schema writes)
            uri = f"file:{os.path.abspath(self.meta_path)}?mode=ro"
            conn = sqlite3.connect(uri, uri=True, timeout=30, isolation_level=None, check_same_thread=False)
            conn.execute("PRAGMA busy_timeout=30000")
            return conn
        conn = sqlite3.connect(self.meta_path, timeout=30, isolation_level=None, check_same_thread=False)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA busy_timeout=30000")
        return conn

    def _init_meta(self) -> None:
        if self.readonly:
            return
        conn = self._connect_meta(readonly=False)
        try:
            conn.executescript(META_SCHEMA)
        finally:
            conn.close()

    def close(self) -> None:
        self._stop.set()
        if self._writer.is_alive():
            self._writer.join(timeout=5)
        self._release_os_lock()

    def _partition_path(self, symbol: str, interval: str, open_time_ms: int) -> str:
        day = time.strftime("%Y-%m-%d", time.gmtime(open_time_ms / 1000))
        month = day[:7]
        d = os.path.join(self.base_dir, f"symbol={symbol}", f"interval={interval}", f"month={month}")
        os.makedirs(d, exist_ok=True)
        return os.path.join(d, f"day={day}.parquet")

    def _writer_loop(self) -> None:
        buf: List[dict] = []
        last = time.time()
        while not self._stop.is_set() or not self._q.empty():
            try:
                item = self._q.get(timeout=0.1)
                if item is None:
                    break
                buf.append(item)
            except queue.Empty:
                pass
            now = time.time()
            if buf and (len(buf) >= self.batch_size or now - last >= self.flush_interval_s or self._stop.is_set()):
                try:
                    self._flush(buf)
                    buf.clear(); last = now
                except Exception:                      # noqa: BLE001
                    from fta_data.log import exception
                    exception("candle store: flush failed; keeping rows buffered for retry")
                    last = now
        if buf:
            try:
                self._flush(buf)
            except Exception:                          # noqa: BLE001
                from fta_data.log import exception
                exception("candle store: final flush failed")

    def _flush(self, rows: List[dict]) -> None:
        if not rows:
            return
        from fta_data.log import debug
        debug(f"candle store: flushing {len(rows)} rows")
        by_part: Dict[str, List[dict]] = {}
        for r in rows:
            p = self._partition_path(r["symbol"], r["interval"], int(r["open_time"]))
            by_part.setdefault(p, []).append(r)
        with self._write_lock:
            meta = self._connect_meta()
            try:
                for path, part_rows in by_part.items():
                    self._merge_partition(meta, path, part_rows)
            finally:
                meta.close()

    def _merge_partition(self, meta: sqlite3.Connection, path: str, rows: List[dict]) -> None:
        existing: Dict[int, dict] = {}
        if os.path.exists(path):
            try:
                table = pq.read_table(path)
                for rec in table.to_pylist():
                    rec = _normalize_row(rec)
                    existing[int(rec["open_time"])] = rec
            except Exception:
                # unreadable file: NEVER overwrite it with a partial day. Quarantine it; the missing minutes
                # show up as gaps and are re-fetched from REST.
                bad = f"{path}.corrupt-{_now_ms()}"
                try:
                    os.replace(path, bad)
                except OSError:
                    pass
                existing = {}
                sym = rows[0]["symbol"] if rows else ""
                try:
                    meta.execute("INSERT OR REPLACE INTO gaps(symbol,interval,start,end,detected_at,filled_at,attempts,status) VALUES(?,?,?,?,?,?,?,?)",
                                 (sym, rows[0]["interval"], 0, 0, _now_ms(), None, 0, "open"))
                except Exception as e:                  # noqa: BLE001
                    from fta_data.log import warn
                    warn(f"candle store: could not record gap for {sym}: {e}")
        for row in rows:
            ot = int(row["open_time"])
            old = existing.get(ot)
            if old is None:
                existing[ot] = row
                continue
            if _same_values(old, row):
                if old.get("is_filled") and not row.get("is_filled"):
                    existing[ot] = row
                continue
            # conflict: REST authoritative
            rest_vals = str([row[k] for k in ["o","h","l","c","v","quote_volume","trades","taker_buy_base"]]) if row.get("source") == "rest" else str([old[k] for k in ["o","h","l","c","v","quote_volume","trades","taker_buy_base"]])
            ws_vals = str([row[k] for k in ["o","h","l","c","v","quote_volume","trades","taker_buy_base"]]) if row.get("source") != "rest" else str([old[k] for k in ["o","h","l","c","v","quote_volume","trades","taker_buy_base"]])
            resolved = "rest" if (row.get("source") == "rest" or old.get("source") == "rest") else "existing"
            meta.execute("INSERT INTO conflicts(symbol,open_time,rest_values,ws_values,resolved_to,ts) VALUES(?,?,?,?,?,?)",
                         (row["symbol"], ot, rest_vals, ws_vals, resolved, _now_ms()))
            if row.get("source") == "rest" or old.get("source") != "rest":
                existing[ot] = row
        out = [existing[k] for k in sorted(existing)]
        table = pa.Table.from_pylist(out, schema=CANDLE_SCHEMA)
        tmp = path + ".tmp"
        pq.write_table(table, tmp, compression="zstd")
        os.replace(tmp, path)                                 # data atomic FIRST...
        try:
            from fta.data.manifest import _fsync_dir; _fsync_dir(os.path.dirname(path) or ".")
        except Exception: pass
        try:                                                  # ...then manifest atomic AFTER data it describes (mid-crash safe)
            from fta.data.manifest import update_partition_in_manifest
            sym = out[0]["symbol"] if out else (rows[0]["symbol"] if rows else "")
            iv = out[0]["interval"] if out else (rows[0]["interval"] if rows else "1m")
            update_partition_in_manifest(self.base_dir, self.meta_path, sym, iv, path)
        except Exception as e:  # noqa: BLE001
            from fta_data.log import warn; warn(f"candle store: manifest update failed for {path}: {e}")

    def _assert_writable(self) -> None:
        if self.readonly:
            raise RuntimeError("CandleStore is read-only; writes are forbidden")

    def enqueue(self, candle: Candle, symbol: str, interval: str = "1m", source: str = "rest") -> None:
        self._assert_writable(); self._q.put(_canon_row(symbol, interval, candle, source))

    def write_many(self, candles: Iterable[Candle], symbol: str, interval: str = "1m", source: str = "rest") -> None:
        self._assert_writable(); rows = [_canon_row(symbol, interval, c, source) for c in candles]
        self._flush(rows)

    def flush(self) -> None:
        deadline = time.time() + 5
        while not self._q.empty() and time.time() < deadline:
            time.sleep(0.01)
        time.sleep(self.flush_interval_s + 0.05)

    def _iter_partition_paths(self, symbol: str, interval: str = "1m") -> List[str]:
        pat = os.path.join(self.base_dir, f"symbol={symbol}", f"interval={interval}", "month=*", "day=*.parquet")
        return sorted(glob.glob(pat))

    def last_open_time(self, symbol: str, interval: str = "1m") -> Optional[int]:
        paths = self._iter_partition_paths(symbol, interval)
        if not paths:
            return None
        # read last file only
        try:
            table = pq.read_table(paths[-1], columns=["open_time"])
            vals = table.column("open_time").to_pylist()
            return int(max(vals)) if vals else None
        except Exception:
            return None

    def has_open_time(self, symbol: str, open_time: int, interval: str = "1m", *,
                      include_filled: bool = True) -> bool:
        ot = int(open_time)
        ots = _open_times(self._partition_path(symbol, interval, ot), include_filled)
        return ots is not None and ot in ots

    def fetch_range(self, symbol: str, start_ms: int, end_ms: int, interval: str = "1m") -> List[Candle]:
        out = []
        for p in self._iter_partition_paths(symbol, interval):
            try:
                table = pq.read_table(p)
            except Exception as e:                      # noqa: BLE001
                from fta_data.log import warn
                warn(f"candle store: skipping unreadable partition {p}: {e}")
                continue
            for r in table.to_pylist():
                r = _normalize_row(r)
                ot = int(r["open_time"])
                if ot < start_ms or ot >= end_ms:
                    continue
                out.append(_row_to_candle(r))
        out.sort(key=lambda c: c.t)
        by_t = {c.t: c for c in out}
        return [by_t[t] for t in sorted(by_t)]

    def fetch_last(self, symbol: str, n: int, interval: str = "1m") -> List[Candle]:
        paths = self._iter_partition_paths(symbol, interval)
        rows = []
        for p in reversed(paths):
            try:
                table = pq.read_table(p)
                rows.extend([_normalize_row(r) for r in table.to_pylist()])
            except Exception as e:                      # noqa: BLE001
                from fta_data.log import warn
                warn(f"candle store: skipping unreadable partition {p}: {e}")
                continue
            if len(rows) >= n * 2:
                break
        rows.sort(key=lambda r: int(r["open_time"]))
        rows = rows[-int(n):]
        return [_row_to_candle(r) for r in rows]

    # ---------------- history persistence ----------------
    def save_history_status(self, symbol: str, payload: dict) -> None:
        self._assert_writable()
        conn = self._connect_meta()
        try:
            conn.execute("INSERT OR REPLACE INTO history_status(symbol,payload,updated_at) VALUES(?,?,?)",
                         (symbol, json.dumps(payload, default=str, sort_keys=True), _now_ms()))
        finally:
            conn.close()

    def load_history_status(self, symbol: str) -> Optional[dict]:
        conn = self._connect_meta()
        try:
            row = conn.execute("SELECT payload FROM history_status WHERE symbol=?", (symbol,)).fetchone()
            return json.loads(row[0]) if row else None
        except Exception:  # noqa: BLE001
            return None
        finally:
            conn.close()

    def upsert_history_task(self, symbol: str, start_ms: int, end_ms: int, *, status: str = "pending",
                            attempts: int = 0, last_error: str = "") -> None:
        conn = self._connect_meta()
        try:
            conn.execute("""INSERT OR REPLACE INTO history_tasks
                (symbol,interval,start,end,status,attempts,last_error,updated_at,completed_at)
                VALUES(?,?,?,?,?,?,?,?,NULL)""",
                (symbol, "1m", int(start_ms), int(end_ms), status, int(attempts), str(last_error)[:500], _now_ms()))
        finally:
            conn.close()

    def pending_history_tasks(self, symbol: str) -> List[dict]:
        conn = self._connect_meta()
        try:
            rows = conn.execute("""SELECT start,end,status,attempts,last_error FROM history_tasks
                WHERE symbol=? AND interval='1m' AND status IN ('pending','failed')
                ORDER BY start""", (symbol,)).fetchall()
            return [{"start": int(r[0]), "end": int(r[1]), "status": r[2],
                     "attempts": int(r[3]), "last_error": r[4]} for r in rows]
        finally:
            conn.close()

    def complete_history_task(self, symbol: str, start_ms: int, end_ms: int) -> None:
        conn = self._connect_meta()
        try:
            conn.execute("""UPDATE history_tasks SET status='done', completed_at=?, updated_at=?
                WHERE symbol=? AND interval='1m' AND start=? AND end=?""",
                (_now_ms(), _now_ms(), symbol, int(start_ms), int(end_ms)))
        finally:
            conn.close()

    def get_history_task(self, symbol: str, start_ms: int, end_ms: int) -> Optional[dict]:
        conn = self._connect_meta()
        try:
            row = conn.execute("""SELECT status,attempts,last_error FROM history_tasks
                WHERE symbol=? AND interval='1m' AND start=? AND end=?""",
                (symbol, int(start_ms), int(end_ms))).fetchone()
            return {"status": row[0], "attempts": int(row[1]), "last_error": row[2]} if row else None
        finally:
            conn.close()

    def delete_history_task(self, symbol: str, start_ms: int, end_ms: int) -> None:
        conn = self._connect_meta()
        try:
            conn.execute("DELETE FROM history_tasks WHERE symbol=? AND interval='1m' AND start=? AND end=?",
                         (symbol, int(start_ms), int(end_ms)))
        finally:
            conn.close()


    # ---------------- gaps/conflicts (SQLite metadata) ----------------
    def record_gap(self, symbol: str, start_ms: int, end_ms: int, interval: str = "1m", status: str = "open") -> None:
        conn = self._connect_meta()
        try:
            conn.execute("INSERT OR IGNORE INTO gaps(symbol,interval,start,end,detected_at,filled_at,attempts,status) VALUES(?,?,?,?,?,?,?,?)",
                         (symbol, interval, int(start_ms), int(end_ms), _now_ms(), None, 0, status))
        finally:
            conn.close()

    def mark_gap(self, symbol: str, start_ms: int, end_ms: int, status: str, interval: str = "1m", filled_at: Optional[int] = None) -> None:
        self._assert_writable()
        conn = self._connect_meta()
        try:
            conn.execute("UPDATE gaps SET status=?, filled_at=?, attempts=attempts+1 WHERE symbol=? AND interval=? AND start=? AND end=?",
                         (status, filled_at, symbol, interval, int(start_ms), int(end_ms)))
        finally:
            conn.close()

    def open_gaps(self, symbol: str, interval: str = "1m") -> List[tuple]:
        conn = self._connect_meta()
        try:
            return conn.execute("SELECT start,end,status,attempts FROM gaps WHERE symbol=? AND interval=? AND status='open' ORDER BY start", (symbol, interval)).fetchall()
        finally:
            conn.close()

    def has_blocking_gaps(self, symbol: str, start_ms: int, end_ms: int, interval: str = "1m") -> bool:
        """Blocking gaps: runs of >=10 consecutive missing candles in [start_ms, end_ms).

        Detected live from the stored candle data (missing-minute scan) -- no persisted gap state.
        """
        missing = self.missing_minutes(symbol, start_ms, end_ms)
        runs = self._contiguous_runs(missing)
        return any(((b - a) // BASE_MS) >= 10 for a, b in runs)

    def conflict_count(self, symbol: Optional[str] = None) -> int:
        conn = self._connect_meta()
        try:
            row = conn.execute("SELECT COUNT(*) FROM conflicts WHERE symbol=?" if symbol else "SELECT COUNT(*) FROM conflicts", ((symbol,) if symbol else ())).fetchone()
            return int(row[0] or 0)
        finally:
            conn.close()

    # ---------------- continuity / quality ----------------
    def missing_minutes(self, symbol: str, start_ms: int, end_ms: int, include_filled: bool = True) -> List[int]:
        """Minutes absent from [start,end). Uses the cached per-day open-time index: no full row scan."""
        start_ms = (int(start_ms) // BASE_MS) * BASE_MS
        end_ms = (int(end_ms) // BASE_MS) * BASE_MS
        have: set = set()
        day = start_ms // 86_400_000 * 86_400_000
        while day < end_ms:
            ots = _open_times(self._partition_path(symbol, "1m", day), include_filled)
            if ots:
                have.update(ots)
            day += 86_400_000
        return [t for t in range(start_ms, end_ms, BASE_MS) if t not in have]

    def filled_count(self, symbol: str, start_ms: int, end_ms: int) -> int:
        rows = self.fetch_range(symbol, start_ms, end_ms, "1m")
        return sum(1 for c in rows if bool(getattr(c, "is_filled", False)))

    def _contiguous_runs(self, missing: List[int]) -> List[tuple]:
        if not missing:
            return []
        runs=[]; a=missing[0]; b=a+BASE_MS
        for t in missing[1:]:
            if t == b:
                b += BASE_MS
            else:
                runs.append((a,b)); a=t; b=t+BASE_MS
        runs.append((a,b))
        return runs

    def continuity_ok(self, symbol: str, start_ms: int, end_ms: int) -> bool:
        return len(self.missing_minutes(symbol, start_ms, end_ms)) == 0

    def fill_small_gaps(self, symbol: str, start_ms: int, end_ms: int, *, max_fill: int = 9) -> dict:
        self._assert_writable()
        """Fill gaps of <10 consecutive missing 1m candles by forward-fill (flat) ONLY when REST has no data.
        Never back-fill. Gaps >=10 are recorded and left open (entries blocked)."""
        missing = self.missing_minutes(symbol, start_ms, end_ms)
        runs = self._contiguous_runs(missing)
        filled = 0
        blocked_runs = []
        for a,b in runs:
            n = (b-a)//BASE_MS
            if n >= 10:
                self.record_gap(symbol, a, b, "1m", status="open")
                blocked_runs.append({"start":a,"end":b,"n":n})
                continue
            # try REST is done by caller before calling this; only fill if still missing
            prev_rows = self.fetch_range(symbol, a-BASE_MS*5, a, "1m")
            prev = prev_rows[-1] if prev_rows else None
            if prev is None:
                # cannot forward-fill without previous close; record as open
                self.record_gap(symbol, a, b, "1m", status="open")
                blocked_runs.append({"start":a,"end":b,"n":n,"reason":"no_prev_close"})
                continue
            rows=[]
            px = float(prev.c)
            t=a
            while t < b:
                c = Candle(t=t//1000, o=px, h=px, l=px, c=px, v=0.0)
                c.is_filled = True
                rows.append(c)
                t += BASE_MS
            self.write_many(rows, symbol, interval="1m", source="filled")
            self.record_gap(symbol, a, b, "1m", status="filled")
            self.mark_gap(symbol, a, b, status="filled", interval="1m", filled_at=_now_ms())
            filled += n
        return {"filled": filled, "blocked_runs": blocked_runs}

    def ohlc_sanity_violations(self, symbol: str, start_ms: int, end_ms: int) -> List[dict]:
        rows = self.fetch_range(symbol, start_ms, end_ms, "1m")
        bad = []
        for c in rows:
            o, h, l, cl, v = c.o, c.h, c.l, c.c, c.v
            if l > min(o, cl) + 1e-12 or h < max(o, cl) - 1e-12 or v < -1e-12 or h < l - 1e-12:
                bad.append({"open_time": int(c.t)*1000, "o": o, "h": h, "l": l, "c": cl, "v": v})
        return bad

    def duplicates(self, symbol: Optional[str] = None) -> int:
        # Parquet rewrite dedups by key; check anyway
        syms = [symbol] if symbol else self._all_symbols()
        dup = 0
        for sym in syms:
            for p in self._iter_partition_paths(sym, "1m"):
                try:
                    t = pq.read_table(p, columns=["open_time"]).column("open_time").to_pylist()
                    dup += len(t) - len(set(t))
                except Exception as e:                  # noqa: BLE001
                    from fta_data.log import warn
                    warn(f"candle store: duplicate check skipped {p}: {e}")
        return dup

    def _all_symbols(self) -> List[str]:
        pat = os.path.join(self.base_dir, "symbol=*")
        out = []
        for p in glob.glob(pat):
            name = os.path.basename(p)
            if name.startswith("symbol="):
                out.append(name.split("=",1)[1])
        return sorted(set(out))

    # ---------------- derived TFs (strict, complete bucket) ----------------
    def derive_tf(self, symbol: str, tf: str, start_ms: int, end_ms: int) -> List[Candle]:
        if tf == "1m":
            return self.fetch_range(symbol, start_ms, end_ms, "1m")
        sec = TF_SECONDS[tf]
        bucket_ms = sec * 1000
        base = [c for c in self.fetch_range(symbol, start_ms, end_ms, "1m")
                if not bool(getattr(c, "is_filled", False))]
        by_bucket: Dict[int, List[Candle]] = {}
        for c in base:
            b = _bucket_start_ms(int(c.t) * 1000, tf)
            by_bucket.setdefault(b, []).append(c)
        out = []
        for b in sorted(by_bucket):
            if b + bucket_ms > end_ms:
                continue
            members = by_bucket[b]
            expected = sec // 60
            if len(members) != expected:
                continue
            members.sort(key=lambda x: x.t)
            ok = all(int(m.t) * 1000 == b + i * BASE_MS for i, m in enumerate(members))
            if not ok:
                continue
            out.append(Candle(t=b // 1000, o=members[0].o, h=max(m.h for m in members), l=min(m.l for m in members), c=members[-1].c, v=sum(m.v for m in members)))
        return out

    def derive_all(self, symbol: str, start_ms: int, end_ms: int) -> Dict[str, List[Candle]]:
        out = {"1m": self.fetch_range(symbol, start_ms, end_ms, "1m")}
        for tf in DERIVED_TFS:
            out[tf] = self.derive_tf(symbol, tf, start_ms, end_ms)
        return out


class CandleBook:
    """Per-symbol in-memory ring buffer hydrated from Parquet; incremental on closed 1m."""

    def __init__(self, store: CandleStore, symbol: str, warmup: int = WARMUP, maxlen: Optional[int] = None,
                 need_1m: Optional[int] = None):
        self.store = store
        self.symbol = symbol
        self.warmup = warmup
        self.need = int(need_1m) if need_1m else required_1m(warmup)       # contiguous 1m candles required for health
        self.maxlen = int(maxlen) if maxlen else self.need + 1560           # keep a little more than needed
        self._lock = threading.Lock()
        self._m1: List[Candle] = []
        self.healthy = False
        self.last_open_time_ms: Optional[int] = None
        self.confirmed_holes: set = set()
        self._history_frame_cache = {}
        self._tf_series_cache: Dict[str, tuple] = {}        # tf -> (m1_epoch, strict series); exact-equivalent to _derive_strict
        self._frame_cache: Dict[str, tuple] = {}             # tf -> (series, tf_warmup, Frame); recompute only when series changed
        self._m1_epoch = 0                                  # bumped on every in-memory 1m mutation

    def hydrate(self, end_ms: Optional[int] = None) -> None:
        end_ms = int(end_ms or _now_ms())
        start_ms = end_ms - self.maxlen * BASE_MS
        rows = self.store.fetch_range(self.symbol, start_ms, end_ms, "1m")
        with self._lock:
            self._m1 = rows[-self.maxlen:]
            self.last_open_time_ms = int(self._m1[-1].t) * 1000 if self._m1 else None
            self.healthy = self._is_contiguous_locked(end_ms)
            self._bump_epoch()

    def _is_contiguous_locked(self, end_ms: int) -> bool:
        """Healthy only if the WHOLE window needed for the slowest frame is gap-free. A hole anywhere in it would
        silently shift higher-timeframe bars and distort EMA/ATR/ADX. Filled candles are kept for continuity but
        block entries (treated as unhealthy for trading)."""
        if len(self._m1) < self.need:
            return False
        tail = self._m1[-self.need:]
        if any(bool(getattr(c, "is_filled", False)) for c in tail):
            return False
        for a, b in zip(tail, tail[1:]):
            if int(b.t) - int(a.t) != 60:
                return False
        return True

    def missing_runs(self, start_ms: int, end_ms: int) -> List[tuple]:
        """[(a_ms, b_ms)) runs of missing 1m candles inside [start_ms, end_ms). Used to drive REST backfill."""
        with self._lock:
            ts = [int(c.t) * 1000 for c in self._m1 if start_ms <= int(c.t) * 1000 < end_ms]
        if not ts:
            return [(start_ms, end_ms)] if end_ms > start_ms else []
        runs = []
        if ts[0] > start_ms:
            runs.append((start_ms, ts[0]))
        for a, b in zip(ts, ts[1:]):
            if b - a > BASE_MS:
                runs.append((a + BASE_MS, b))
        if ts[-1] + BASE_MS < end_ms:
            runs.append((ts[-1] + BASE_MS, end_ms))
        return runs

    def merge_closed(self, candles: Iterable[Candle], replace: bool = False, end_ms: Optional[int] = None) -> int:
        """Insert closed 1m candles (sorted, de-duplicated). replace=True lets REST values overwrite (REST is
        authoritative). Returns how many existing candles had DIFFERENT values (REST/WS mismatches)."""
        mismatches = 0
        with self._lock:
            by_t = {int(c.t): c for c in self._m1}
            for c in candles:
                old = by_t.get(int(c.t))
                if old is not None:
                    if (old.o, old.h, old.l, old.c, old.v) != (c.o, c.h, c.l, c.c, c.v):
                        mismatches += 1
                        if replace:
                            by_t[int(c.t)] = c
                    continue
                by_t[int(c.t)] = c
            self._m1 = [by_t[t] for t in sorted(by_t)][-self.maxlen:]
            self.last_open_time_ms = int(self._m1[-1].t) * 1000 if self._m1 else None
            self.healthy = self._is_contiguous_locked(int(end_ms or _now_ms()))
            self._bump_epoch()
        return mismatches

    def on_closed_1m(self, c: Candle, end_ms: Optional[int] = None) -> bool:
        ot = int(c.t) * 1000
        with self._lock:
            if self.last_open_time_ms is not None:
                if ot == self.last_open_time_ms:
                    return False
                if ot != self.last_open_time_ms + BASE_MS:
                    self.healthy = False
            if self.last_open_time_ms is None or ot > self.last_open_time_ms:
                self._m1.append(c)
                if len(self._m1) > self.maxlen:
                    self._m1 = self._m1[-self.maxlen:]
                self.last_open_time_ms = ot
                self._bump_epoch()
            else:
                return False
            self.healthy = self._is_contiguous_locked(int(end_ms or _now_ms()))
            return True

    def snapshot_1m(self) -> List[Candle]:
        with self._lock:
            return list(self._m1)

    def _bump_epoch(self) -> None:
        self._m1_epoch += 1

    def _derive_strict_cached(self, m1: List[Candle], tf: str) -> List[Candle]:
        """Exact-equivalent to _derive_strict, memoized per tf and bumped on any 1m mutation; rebuild once per change."""
        ent = self._tf_series_cache.get(tf)
        if ent is not None and ent[0] == self._m1_epoch:
            return ent[1]
        series = self._derive_strict(m1, tf)
        self._tf_series_cache[tf] = (self._m1_epoch, series)
        return series

    def _derive_strict(self, m1: List[Candle], tf: str) -> List[Candle]:
        # exclude filled candles from signal/indicator data (they create gaps -> no entry)
        m1 = [c for c in m1 if not bool(getattr(c, "is_filled", False))]
        if tf == "1m":
            return list(m1)
        sec = TF_SECONDS[tf]
        bucket_ms = sec * 1000
        by_bucket: Dict[int, List[Candle]] = {}
        for c in m1:
            b = _bucket_start_ms(int(c.t) * 1000, tf)
            by_bucket.setdefault(b, []).append(c)
        out = []
        if not by_bucket:
            return out
        last_end = int(m1[-1].t) * 1000 + BASE_MS
        for b in sorted(by_bucket):
            if b + bucket_ms > last_end:
                continue
            members = by_bucket[b]
            expected = sec // 60
            if len(members) != expected:
                continue
            members.sort(key=lambda x: x.t)
            if not all(int(m.t) * 1000 == b + i * BASE_MS for i, m in enumerate(members)):
                continue
            out.append(Candle(t=b // 1000, o=members[0].o, h=max(m.h for m in members), l=min(m.l for m in members), c=members[-1].c, v=sum(m.v for m in members)))
        return out

    def frames_with_status(self, warmup: Optional[int] = None, *,
                           history_start_ms: Optional[int] = None,
                           history_end_ms: Optional[int] = None) -> tuple[Dict[str, object], dict]:
        with self._lock:
            m1 = list(self._m1)
        warm = warmup or self.warmup
        frames = {}; status = {}
        for tf in TF_SECONDS.keys():
            tf_warmup = WEEKLY_FRAME_WARMUP if tf == "1w" else warm
            history_frame = tf in ("1d", "1w") and history_start_ms is not None
            if history_frame:
                end_ms = int(history_end_ms or
                             ((int(m1[-1].t) + 1) * 1000 if m1 else _now_ms()))
                cache_key = (tf, int(history_start_ms), end_ms // (TF_SECONDS[tf] * 1000))
                cached = self._history_frame_cache.get(tf)
                if cached and cached["key"] == cache_key:
                    series = cached["series"]
                else:
                    series = self.store.derive_tf(self.symbol, tf, int(history_start_ms), end_ms)
                    self._history_frame_cache[tf] = {"key": cache_key, "series": series}
            else:
                if len(m1) < (tf_warmup + 5) * (TF_SECONDS[tf] // 60):
                    continue
                series = self._derive_strict_cached(m1, tf)
            if len(series) < tf_warmup + 5:
                continue            # cannot warm up from this much history; do not waste time deriving it
            # ---- per-tf gating + Frame memoization (exact): recompute ONLY when this tf's closed series changed ----
            cached_frame = self._frame_cache.get(tf)
            if cached_frame is not None and cached_frame[0] == series and cached_frame[1] == tf_warmup:
                fr = cached_frame[2]                                    # series unchanged -> compute_frame would return same Frame
            else:
                fr = compute_frame(series, swing_lookback=10, warmup=tf_warmup)
                if fr is not None:
                    self._frame_cache[tf] = (list(series), tf_warmup, fr)
            if fr is not None:
                frames[tf] = fr
                last_open_ms = int(series[-1].t) * 1000
                status[tf] = {"candles": len(series), "last_open_time_ms": last_open_ms,
                              "last_close_time_ms": last_open_ms + TF_SECONDS[tf] * 1000}
        return frames, status

    def frames(self, warmup: Optional[int] = None) -> Dict[str, object]:
        return self.frames_with_status(warmup)[0]

    def data_healthy(self) -> bool:
        with self._lock:
            return bool(self.healthy)


def audit_store(store: CandleStore, symbols: List[str], interval: str = "1m", lookback_minutes: int = 24*60) -> dict:
    report = {"ok": True, "symbols": {}, "interval": interval, "lookback_minutes": lookback_minutes}
    now_ms = (_now_ms() // BASE_MS) * BASE_MS
    start_ms = now_ms - lookback_minutes * BASE_MS
    for sym in symbols:
        missing = store.missing_minutes(sym, start_ms, now_ms)
        ohlc_bad = store.ohlc_sanity_violations(sym, start_ms, now_ms)
        dups = store.duplicates(sym)
        conflicts = store.conflict_count(sym)
        filled = store.filled_count(sym, start_ms, now_ms)
        blocking = store.has_blocking_gaps(sym, start_ms, now_ms, interval)
        rows = store.fetch_range(sym, start_ms, now_ms, interval)
        sym_report = {
            "rows": len(rows),
            "duplicates": dups,
            "missing_minutes": len(missing),
            "missing_sample": missing[:10],
            "filled_candles": filled,
            "blocking_gaps": blocking,
            "ohlc_sanity_violations": len(ohlc_bad),
            "ohlc_sample": ohlc_bad[:5],
            "conflicts": conflicts,
            "rest_vs_store_mismatches": None,
            "derived_vs_native_mismatches": None,
            "notes": ["rest_vs_store and derived_vs_native require live Binance checks; run with online broker for full audit"],
        }
        sym_report["ok"] = (dups == 0 and len(ohlc_bad) == 0 and len(missing) == 0 and not blocking)
        if not sym_report["ok"]:
            report["ok"] = False
        report["symbols"][sym] = sym_report
    return report


def export_daily_parquet(store: CandleStore, symbol: str, out_root: str = "data/parquet",
                         start_ms: Optional[int] = None, end_ms: Optional[int] = None) -> List[str]:
    """Export closed 1m candles to daily Parquet files partitioned by symbol/month. Requires pyarrow."""
    now_ms = (_now_ms() // BASE_MS) * BASE_MS
    end_ms = int(end_ms or now_ms)
    if start_ms is None:
        first = store.fetch_range(symbol, 0, end_ms, "1m")
        if not first:
            return []
        start_ms = int(first[0].t) * 1000
    start_ms = (int(start_ms) // BASE_MS) * BASE_MS
    rows = store.fetch_range(symbol, start_ms, end_ms, "1m")
    if not rows:
        return []
    by_day: Dict[str, List[dict]] = {}
    for c in rows:
        ot = int(c.t) * 1000
        day = time.strftime("%Y-%m-%d", time.gmtime(ot / 1000))
        month = day[:7]
        key = f"{month}|{day}"
        by_day.setdefault(key, []).append({
            "symbol": symbol, "interval": "1m", "open_time": ot,
            "o": float(c.o), "h": float(c.h), "l": float(c.l), "c": float(c.c), "v": float(c.v),
            "quote_volume": float(getattr(c, "quote_volume", 0.0) or 0.0),
            "trades": int(getattr(c, "trades", 0) or 0),
            "taker_buy_base": float(getattr(c, "taker_buy_base", 0.0) or 0.0),
        })
    written = []
    for key, items in sorted(by_day.items()):
        month, day = key.split("|")
        dir_path = os.path.join(out_root, f"symbol={symbol}", f"month={month}")
        os.makedirs(dir_path, exist_ok=True)
        path = os.path.join(dir_path, f"day={day}.parquet")
        table = pa.Table.from_pylist(items)
        pq.write_table(table, path, compression="zstd")
        written.append(path)
    return written


def load_parquet_candles(path_or_root: str, symbol: Optional[str] = None, start_ms: Optional[int] = None, end_ms: Optional[int] = None) -> List[Candle]:
    """Load closed 1m candles from Parquet file/dir for backtester."""
    if os.path.isdir(path_or_root):
        pattern = os.path.join(path_or_root, "**", "*.parquet")
        files = sorted(glob.glob(pattern, recursive=True))
        if symbol:
            files = [f for f in files if f"symbol={symbol}" in f.replace("\\", "/")]
    else:
        files = [path_or_root]
    out = []
    for f in files:
        try:
            table = pq.read_table(f)
        except Exception as e:                          # noqa: BLE001
            from fta_data.log import warn
            warn(f"candle store: skipping unreadable parquet {f}: {e}")
            continue
        d = table.to_pydict()
        n = len(d.get("open_time", []))
        for i in range(n):
            ot = int(d["open_time"][i])
            if start_ms is not None and ot < start_ms: continue
            if end_ms is not None and ot >= end_ms: continue
            c = Candle(t=ot // 1000, o=float(d["o"][i]), h=float(d["h"][i]), l=float(d["l"][i]), c=float(d["c"][i]), v=float(d["v"][i]))
            c.quote_volume = float((d.get("quote_volume") or [0]*n)[i] or 0)
            c.trades = int((d.get("trades") or [0]*n)[i] or 0)
            c.taker_buy_base = float((d.get("taker_buy_base") or [0]*n)[i] or 0)
            out.append(c)
    out.sort(key=lambda x: x.t)
    by_t = {c.t: c for c in out}
    return [by_t[t] for t in sorted(by_t)]




def sync_closed_1m(broker, store: CandleStore, book: CandleBook, symbol: str,
                   now_ms: Optional[int] = None, stop=None, connectivity=None, limiter=None) -> dict:
    """One sync step (call every minute). 1) fill every hole in the window the slowest frame needs (first run pages
    ~26 REST calls per symbol; later runs fetch only the new minute), 2) re-check the last 3 closed candles against
    REST (REST wins). Never stores the in-progress candle."""
    now_ms = int(now_ms if now_ms is not None else time.time() * 1000)
    end_ms = (now_ms // BASE_MS) * BASE_MS                      # exclusive: the current minute is still forming
    if book.last_open_time_ms is None:
        book.hydrate(end_ms=end_ms)                             # fast restart from stored history
    start_ms = end_ms - book.need * BASE_MS
    from fta.data.connectivity import default_connectivity
    connectivity = connectivity or default_connectivity()
    fetched, runs = 0, 0
    if not connectivity.available():
        from fta_data.log import log_every
        log_every(("sync_circuit", symbol),
                  f"REST {symbol}: circuit open ({connectivity.cooldown_remaining():.0f}s); skipping per-minute sync",
                  "warn", every_s=60)
        return {"fetched": 0, "runs": 0, "mismatches": 0, "healthy": book.data_healthy(),
                "candles": len(book.snapshot_1m()), "skipped": True, "connectivity": connectivity.status()}
    for a, b in book.missing_runs(start_ms, end_ms):
        if (a, b) in book.confirmed_holes:
            continue
        runs += 1
        fetched += backfill_range(broker, store, book, symbol, a, b, stop=stop,
                                  connectivity=connectivity, limiter=limiter)
        if not connectivity.available():
            break
    if stop is not None and stop.is_set():
        return {"fetched": fetched, "runs": runs, "mismatches": 0, "healthy": book.data_healthy(),
                "candles": len(book.snapshot_1m()), "stopped": True}
    recent = broker.rest_klines(symbol, interval="1m", start=(end_ms - 3 * BASE_MS) // 1000, end=end_ms // 1000 - 1, limit=5) or []
    recent = [c for c in recent if end_ms - 3 * BASE_MS <= int(c.t) * 1000 < end_ms]
    mismatches = book.merge_closed(recent, replace=True, end_ms=end_ms)
    if recent:
        store.write_many(recent, symbol, interval="1m", source="rest")
    return {"fetched": fetched, "runs": runs, "mismatches": mismatches, "healthy": book.data_healthy(),
            "candles": len(book.snapshot_1m())}


def backfill_range(broker, store: CandleStore, book: CandleBook, symbol: str, start_ms: int, end_ms: int,
                   page: int = 1000, max_pages: int = 80, stop=None, connectivity=None, limiter=None) -> int:
    """REST-fetch CLOSED 1m candles in [start_ms, end_ms), paged. Writes to the store (REST authoritative) and the
    book. If the exchange itself has no candle for part of the range, that hole is recorded as confirmed_missing
    (and remembered) instead of being re-requested forever. Returns the number of candles fetched."""
    cursor, got = int(start_ms), 0
    for _ in range(max_pages):
        if cursor >= end_ms or (stop is not None and stop.is_set()):
            break
        if connectivity is not None and not connectivity.available():
            from fta_data.log import log_every
            log_every(("backfill_circuit", symbol),
                      f"REST {symbol}: circuit open; skipping gap backfill from {cursor // 1000}",
                      "warn", every_s=60)
            break
        if limiter is not None:
            limiter.acquire(5.0)
        try:
            batch = broker.rest_klines(symbol, interval="1m", start=cursor // 1000, end=end_ms // 1000 - 1, limit=page)
        except Exception as e:  # noqa: BLE001
            if connectivity is not None:
                connectivity.fail(e, source="gap backfill")
            raise
        closed = [c for c in (batch or []) if start_ms <= int(c.t) * 1000 < end_ms]
        if not closed:
            store.record_gap(symbol, cursor, end_ms, "1m", status="confirmed_missing")
            book.confirmed_holes.add((cursor, end_ms))
            break
        prev = cursor                                            # exchange has nothing wherever consecutive candles jump
        for c in closed:
            t_ms = int(c.t) * 1000
            if t_ms > prev:
                store.record_gap(symbol, prev, t_ms, "1m", status="confirmed_missing")
                book.confirmed_holes.add((prev, t_ms))
            prev = t_ms + BASE_MS
        store.write_many(closed, symbol, interval="1m", source="rest")
        book.merge_closed(closed, replace=True, end_ms=end_ms)
        got += len(closed)
        nxt = (int(closed[-1].t) + 60) * 1000
        if nxt <= cursor:
            break
        cursor = nxt
    return got
