"""Phase 1: dataset manifest + canonical-binary content hash + read-only verifying reader.

CONTRACT IS THE DATASET, NOT PYTHON INTERNALS. Raw candles only. No order code. No trading imports.
Per symbol+interval manifest (atomic, written AFTER data it describes):
  dataset_version, writer_version, first_open_time, last_open_time, row_count, content_hash,
  known_gaps (confirmed_missing), filled_count, conflict_count, created_at  (+ per-partition hash cache).
content_hash: canonical BINARY over LOGICAL content only; rows sorted by open_time; fields
  symbol, interval, open_time, o,h,l,c,v,quote_volume,trades,taker_buy_base,is_filled.
Fixed-width: int64, float64, bool bytes (big-endian); length-prefixed UTF-8 strings. NEVER Parquet file bytes
or float strings. EXCLUDES ingested_at + source (re-ingestion does not change it). is_filled INCLUDED
(fill_small_gaps writes synthetic rows; manifest records filled_count; consumers can exclude is_filled).
Per-partition hash cached in manifest -> incremental update; no 365-day rehash. Per-partition hashes rolled
up in SORTED order. Atomic tmp+os.replace + fsync. Mid-crash manifest can't describe missing data.
Read-only reader: verifies manifest hash for ONLY partitions it reads; clear error on mismatch; NO silent
fallback; separate full_verify. Manifest hash recorded at runner start (log + Memory.note; no schema change;
trades table untouched; memory_db=':memory:' -> log line durable).
"""
from __future__ import annotations

import hashlib
import math
import json
import os
import sqlite3
import struct
import time
from typing import Iterable, List, Optional

# stable dataset schema version; bump when logical schema/encoding changes (independent of writer_version)
DATASET_VERSION = "fta-candle-1m-raw-v1"
WRITER_VERSION = "fta/0.1.0"
SCHEMA_NAME = "fta.candle"

# logical content fields (symbol/interval included). order-independent (we sort rows; fixed field order).
LOGICAL_FIELDS = ("symbol", "interval", "open_time",
                  "o", "h", "l", "c", "v", "quote_volume", "trades", "taker_buy_base", "is_filled")
VALUE_FIELDS = ("o", "h", "l", "c", "v", "quote_volume", "trades", "taker_buy_base", "is_filled")
EXCLUDED_FIELDS = ("ingested_at", "source")            # excluded from hash: re-ingestion doesn't change it

MANIFEST_NAME = "manifest.json"
_KNOWN_GAPS_ERROR = {"last": None}


class ManifestMismatch(Exception):
    """content_hash mismatch / missing manifest / missing partition / corrupted dataset. Fail closed. NOT silently fallback."""


class ManifestStale(Exception):
    """Data has MORE or NEWER rows than the manifest describes (retryable; e.g. crash-window: partition replaced,
    manifest not yet updated). Reader retries a stale read once after a short delay, then raises ManifestStale."""


def _i64(x) -> bytes:
    return struct.pack(">q", int(x))


def _f64(x) -> bytes:
    return struct.pack(">d", float(x))


def _bool(x) -> bytes:
    return struct.pack(">?", bool(x))


def _s(x) -> bytes:
    b = str(x).encode("utf-8"); return _i64(len(b)) + b


def _now_ms() -> int:
    return int(time.time() * 1000)


def _norm_row(r: dict) -> dict:
    """Validated raw row. REJECT NULL in o,h,l,c,v; reject NaN/inf in ANY float; do NOT coerce NULL->0.0;
    normalize -0.0 -> 0.0. is_filled bool. (No silent repair.)"""
    out = dict(r)
    if out.get("symbol") is None: raise ValueError("NULL symbol")
    if out.get("interval") is None: raise ValueError("NULL interval")
    if out.get("open_time") is None: raise ValueError("NULL open_time")
    try: out["open_time"] = int(out["open_time"])
    except Exception as e: raise ValueError(f"invalid open_time {out.get('open_time')!r}") from e
    for k in ("o", "h", "l", "c", "v", "quote_volume", "taker_buy_base"):
        v = out.get(k)
        if v is None: raise ValueError(f"NULL {k} (not coerced to 0.0)")          # reject NULL
        try: f = float(v)
        except Exception as e: raise ValueError(f"non-numeric {k} {v!r}") from e
        if not math.isfinite(f): raise ValueError(f"NaN/inf {k} {v!r}")           # reject NaN + infinity in any float
        out[k] = 0.0 if f == 0.0 else f                                            # normalize -0.0 -> 0.0
    if out.get("trades") is None: raise ValueError("NULL trades")
    try: out["trades"] = int(out["trades"])
    except Exception as e: raise ValueError(f"invalid trades {out.get('trades')!r}") from e
    if out["trades"] < 0: raise ValueError("negative trades")
    out["is_filled"] = bool(out.get("is_filled", False))
    return out


def canonical_row_bytes(r: dict) -> bytes:
    """Fixed-width canonical encoding of one logical row (no ingested_at/source; no float strings)."""
    r = _norm_row(r)
    # explicit value columns in fixed order
    parts = [_s(r["symbol"]), _s(r["interval"]), _i64(r["open_time"]),
             _f64(r["o"]), _f64(r["h"]), _f64(r["l"]), _f64(r["c"]), _f64(r["v"]),
             _f64(r["quote_volume"]), _i64(r["trades"]), _f64(r["taker_buy_base"]), _bool(r["is_filled"])]
    return b"".join(parts)


def canonical_partition_bytes(rows: Iterable[dict]) -> bytes:
    """Rows sorted by open_time (then full row); canonical bytes concatenated. Nothing else."""
    rs = sorted((_norm_row(r) for r in rows), key=lambda r: (r["open_time"], canonical_row_bytes(r)))
    return b"".join(canonical_row_bytes(r) for r in rs)


def partition_hash(rows: Iterable[dict]) -> str:
    return hashlib.sha256(canonical_partition_bytes(rows)).hexdigest()


def partition_hash_from_parquet(path: str) -> str:
    import pyarrow.parquet as pq
    table = pq.read_table(path)
    return partition_hash([_norm_row(r) for r in table.to_pylist()])


def rollup_hash(partition_hashes_in_sorted_order: Iterable[str]) -> str:
    """content_hash = sha256 over per-partition hashes concatenated in SORTED order."""
    h = hashlib.sha256()
    for ph in sorted(partition_hashes_in_sorted_order):
        h.update(ph.encode("ascii")); h.update(b"\n")
    return h.hexdigest()


def partition_relpath(store_base_dir: str, path: str) -> str:
    return os.path.relpath(path, store_base_dir).replace(os.sep, "/")


def manifest_path(store_base_dir: str, symbol: str, interval: str) -> str:
    return os.path.join(store_base_dir, f"symbol={symbol}", f"interval={interval}", MANIFEST_NAME)


def _fsync_dir(dirpath: str) -> None:
    """fsync directory after os.replace for crash-durable atomic rename."""
    try:
        fd = os.open(dirpath or ".", os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    except OSError:
        return
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _atomic_write_json(path: str, data: dict) -> None:
    d = os.path.dirname(os.path.abspath(path)) or "."; os.makedirs(d, exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, sort_keys=True); f.flush(); os.fsync(f.fileno())
    os.replace(tmp, path); _fsync_dir(d)                 # atomic + durable


def _read_json(path: str) -> dict:
    with open(path, encoding="utf-8") as f:
        d = json.load(f)
    if not isinstance(d, dict):
        raise ManifestMismatch(f"manifest not a JSON object: {path}")
    return d


def _partitions_on_disk(store_base_dir: str, symbol: str, interval: str) -> List[str]:
    d = os.path.join(store_base_dir, f"symbol={symbol}", f"interval={interval}")
    out = []
    if not os.path.isdir(d):
        return out
    for root, _dirs, files in os.walk(d):
        for fn in files:
            if fn.endswith(".parquet"):
                out.append(os.path.join(root, fn))
    return sorted(out, key=lambda p: partition_relpath(store_base_dir, p))


def _read_meta_ro(meta_path: str):
    uri = "file:" + os.path.abspath(meta_path) + "?mode=ro"
    return sqlite3.connect(uri, uri=True, timeout=30, check_same_thread=False)


def _known_gaps(meta_path: str, symbol: str, interval: str) -> List[dict]:
    """confirmed_missing = gaps recorded by writer that are NOT filled (status != 'filled')."""
    if not os.path.exists(meta_path):
        return []
    try:
        conn = _read_meta_ro(meta_path)
        try:
            rows = conn.execute(
                "SELECT start,end,status,attempts,filled_at FROM gaps WHERE symbol=? AND interval=? AND status != 'filled' ORDER BY start,end",
                (symbol, interval)).fetchall()
        finally:
            conn.close()
    except Exception as e:  # noqa: BLE001
        # known_gaps failure -> NOT an element of known_gaps; separate known_gaps_error (raise-or-report)
        _KNOWN_GAPS_ERROR["last"] = str(e)
        return []                                          # never insert error object into known_gaps
    _KNOWN_GAPS_ERROR["last"] = None
    return [{"start": int(r[0]), "end": int(r[1]), "status": r[2], "attempts": int(r[3] or 0), "filled_at": r[4]} for r in rows]


def _conflict_count(meta_path: str, symbol: str, interval: str) -> int:
    if not os.path.exists(meta_path):
        return 0
    try:
        conn = _read_meta_ro(meta_path)
        try:
            # conflicts table has symbol+open_time; interval not stored in conflicts -> count by symbol
            return int(conn.execute("SELECT COUNT(*) FROM conflicts WHERE symbol=?", (symbol,)).fetchone()[0])
        finally:
            conn.close()
    except Exception:
        return 0


def build_manifest(store_base_dir: str, meta_path: str, symbol: str, interval: str,
                   partition_hashes: Optional[dict] = None) -> dict:
    """Recompute per-partition hashes for partitions on disk; rebuild manifest. `partition_hashes` cache -> incremental."""
    cache = dict(partition_hashes or {})
    parts = _partitions_on_disk(store_base_dir, symbol, interval)
    new_cache = {}
    row_count = 0; filled_count = 0; first = None; last = None
    rels = [partition_relpath(store_base_dir, p) for p in parts]
    for p, rel in zip(parts, rels):
        mtime_ns = None
        try:
            st = os.stat(p); mtime_ns = (st.st_mtime_ns, st.st_size)
        except OSError:
            pass
        cached = cache.get(rel)
        mt_list = [int(mtime_ns[0]), int(mtime_ns[1])] if mtime_ns else None
        if cached and cached.get("mtime") == mt_list:
            ph = cached["partition_hash"]; pc = cached["row_count"]; pf = cached["filled_count"]
            pfirst = cached.get("first_open_time"); plast = cached.get("last_open_time")
        else:
            import pyarrow.parquet as pq
            rows = [_norm_row(r) for r in pq.read_table(p).to_pylist()]
            ph = partition_hash(rows); pc = len(rows); pf = sum(1 for r in rows if r["is_filled"])
            pfirst = min((r["open_time"] for r in rows), default=None); plast = max((r["open_time"] for r in rows), default=None)
        new_cache[rel] = {"partition_hash": ph, "row_count": pc, "filled_count": pf,
                          "first_open_time": pfirst, "last_open_time": plast, "mtime": mt_list}
        row_count += pc; filled_count += pf
        if pfirst is not None:
            first = pfirst if first is None else min(first, pfirst)
        if plast is not None:
            last = plast if last is None else max(last, plast)
    content_hash = rollup_hash(v["partition_hash"] for v in new_cache.values()) if new_cache else hashlib.sha256(b"").hexdigest()
    known_gaps = _known_gaps(meta_path, symbol, interval); kge = _KNOWN_GAPS_ERROR.get("last")
    gaps_as_of_ms = _now_ms()  # gaps/conflicts refreshed only at runner start / explicit write_manifest() (no periodic timer implemented); NOT on every write
    return {
        "dataset_version": DATASET_VERSION, "schema": SCHEMA_NAME, "writer_version": WRITER_VERSION,
        "symbol": symbol, "interval": interval,
        "first_open_time": first, "last_open_time": last, "row_count": row_count,
        "content_hash": content_hash, "known_gaps": known_gaps, "known_gaps_error": kge, "gaps_as_of_ms": gaps_as_of_ms,
        "filled_count": filled_count, "conflict_count": _conflict_count(meta_path, symbol, interval),
        "created_at": _now_ms(), "partition_count": len(new_cache), "partition_hashes": new_cache,
    }


def write_manifest(store_base_dir: str, meta_path: str, symbol: str, interval: str,
                   partition_hashes: Optional[dict] = None) -> dict:
    """Atomically write per-symbol+interval manifest AFTER the data it describes. Mid-crash -> old/no manifest;
    reader recomputes hash and rejects mismatch; never a manifest describing missing data."""
    existing_cache = {}
    mp = manifest_path(store_base_dir, symbol, interval)
    if os.path.exists(mp):
        try:
            existing_cache = (_read_json(mp).get("partition_hashes", {}) or {})
        except Exception:
            existing_cache = {}
    cache = dict(existing_cache); cache.update(partition_hashes or {})
    m = build_manifest(store_base_dir, meta_path, symbol, interval, partition_hashes=cache)
    _atomic_write_json(mp, m)
    return m


def manifest_hash(store_base_dir: str, symbol: str, interval: str) -> Optional[str]:
    mp = manifest_path(store_base_dir, symbol, interval)
    if not os.path.exists(mp):
        return None
    return _read_json(mp).get("content_hash")


def update_partition_in_manifest(store_base_dir: str, meta_path: str, symbol: str, interval: str,
                                 partition_path: str) -> dict:
    """CHEAP WRITE PATH. Only update THIS partition's cached entry + recompute rolled content_hash from CACHED hashes.
    Does NOT walk all partitions, NOT stat all, NOT query known_gaps/conflicts. Atomic + dir-fsync. Gaps/conflicts
    refreshed only at runner start / explicit write_manifest() (no periodic timer); see gaps_as_of_ms. No silent re-bless (see reconcile_at_start)."""
    mp = manifest_path(store_base_dir, symbol, interval)
    prev = {}
    prev_row_count_total = 0; prev_filled_total = 0; first = None; last = None
    if os.path.exists(mp):
        try:
            m0 = _read_json(mp); prev = (m0.get("partition_hashes", {}) or {})
        except Exception:
            prev = {}
    rel = partition_relpath(store_base_dir, partition_path)
    st = os.stat(partition_path); mtime = [int(st.st_mtime_ns), int(st.st_size)]
    import pyarrow.parquet as pq
    rows = [_norm_row(r) for r in pq.read_table(partition_path).to_pylist()]   # read this partition ONCE
    ph = partition_hash(rows); pc = len(rows); pf = sum(1 for r in rows if r["is_filled"])
    pfirst = min((r["open_time"] for r in rows), default=None); plast = max((r["open_time"] for r in rows), default=None)
    old_entry = prev.get(rel)
    old_row_count = (old_entry or {}).get("row_count", 0)
    prev[rel] = {"partition_hash": ph, "row_count": pc, "filled_count": pf,
                 "first_open_time": pfirst, "last_open_time": plast, "mtime": mtime}
    # recompute rollup + totals FROM CACHED hashes only; no rescan
    content_hash = rollup_hash(v["partition_hash"] for v in prev.values())
    row_count = sum(int(v.get("row_count", 0)) for v in prev.values())
    filled_count = sum(int(v.get("filled_count", 0)) for v in prev.values())
    for v in prev.values():
        f = v.get("first_open_time"); l = v.get("last_open_time")
        if f is not None: first = f if first is None else min(first, f)
        if l is not None: last = l if last is None else max(last, l)
    # retain known_gaps / conflict_count / known_gaps_error from previous manifest (NOT re-queried here)
    keep = {}
    if os.path.exists(mp):
        try:
            m0 = _read_json(mp)
            keep = {k: m0.get(k) for k in ("known_gaps", "known_gaps_error", "gaps_as_of_ms", "conflict_count", "created_at", "repair_log", "dataset_repaired") if k in m0}
        except Exception:
            keep = {}
    out = {"dataset_version": DATASET_VERSION, "schema": SCHEMA_NAME, "writer_version": WRITER_VERSION,
           "symbol": symbol, "interval": interval, "first_open_time": first, "last_open_time": last,
           "row_count": row_count, "content_hash": content_hash, "filled_count": filled_count,
           "partition_count": len(prev), "partition_hashes": prev, "created_at": _now_ms()}
    out.setdefault("known_gaps", []); out.setdefault("known_gaps_error", None); out.setdefault("conflict_count", 0)
    out.update(keep)
    _atomic_write_json(mp, out); return out



_SCHEMA_FIELDS = ("symbol","interval","open_time","o","h","l","c","v","quote_volume","trades","taker_buy_base","is_filled","source","ingested_at")

def _arrow_type(k):
    import pyarrow as pa
    if k in ("open_time","trades","ingested_at"): return pa.int64()
    if k == "is_filled": return pa.bool_()
    if k in ("symbol","interval","source"): return pa.string()
    return pa.float64()

def _filter_time(table, start_ms, end_ms):
    import pyarrow.compute as pc
    ot = table.column("open_time")
    mask = None
    if start_ms is not None:
        m = pc.greater_equal(ot, start_ms); mask = m if mask is None else pc.and_(mask, m)
    if end_ms is not None:
        m = pc.less_equal(ot, end_ms); mask = m if mask is None else pc.and_(mask, m)
    return table.filter(mask) if mask is not None else table

class ReadOnlyReader:
    """Thin read-only dataset layer. Verifies manifest hash. Clear error on mismatch. NO silent fallback."""

    def __init__(self, store_base_dir: str, meta_path: Optional[str] = None):
        self.base = store_base_dir
        self.meta_path = meta_path or os.path.join(store_base_dir, "meta.db")

    def _sym_dir(self, symbol: str, interval: str) -> str:
        return os.path.join(self.base, f"symbol={symbol}", f"interval={interval}")

    def read_manifest(self, symbol: str, interval: str) -> dict:
        mp = manifest_path(self.base, symbol, interval)
        if not os.path.exists(mp):
            raise ManifestMismatch(f"manifest missing: {mp}")
        return _read_json(mp)

    def _partitions_for(self, symbol: str, interval: str, partitions: Optional[List[str]]) -> List[str]:
        if partitions is not None:
            return sorted(partitions, key=lambda p: partition_relpath(self.base, p))
        return _partitions_on_disk(self.base, symbol, interval)

    def _partitions_for_range(self, symbol: str, interval: str, start_ms: Optional[int], end_ms: Optional[int]) -> List[str]:
        """Map time range to partitions that overlap it BEFORE reading/verifying (uses manifest cache first/last_open_time).
        A 2-day query on a 365-partition store reads/verifies only overlapping partitions."""
        parts = _partitions_on_disk(self.base, symbol, interval)
        if start_ms is None and end_ms is None:
            return parts
        mp = manifest_path(self.base, symbol, interval)
        cache = {}
        if os.path.exists(mp):
            try:
                cache = (_read_json(mp).get("partition_hashes", {}) or {})
            except Exception:
                cache = {}
        out = []
        for p in parts:
            rel = partition_relpath(self.base, p)
            e = cache.get(rel)
            if e and (e.get("first_open_time") is not None) and (e.get("last_open_time") is not None):
                pf = int(e["first_open_time"]); pl = int(e["last_open_time"])
                if end_ms is not None and pf > int(end_ms): continue
                if start_ms is not None and pl < int(start_ms): continue
            # no manifest bounds -> include conservatively
            out.append(p)
        return out

    def _read_verified_partition(self, path: str, cache_entry: dict):
        """Read partition ONCE; hash the in-memory table; return SAME table. ManifestStale vs ManifestMismatch."""
        import pyarrow.parquet as pq
        table = pq.read_table(path)                                          # read once
        rows = [_norm_row(r) for r in table.to_pylist()]
        actual = partition_hash(rows)
        ce = cache_entry or {}
        actual_rc = len(rows)
        actual_first = min((r["open_time"] for r in rows), default=None)
        actual_last = max((r["open_time"] for r in rows), default=None)
        # ManifestStale: data has MORE or NEWER rows than manifest (crash-window; retryable)
        if ce.get("row_count") is not None and actual_rc > int(ce["row_count"]):
            raise ManifestStale(f"data has more rows than manifest: {os.path.basename(path)} manifest_row_count={ce['row_count']} actual={actual_rc}")
        if ce.get("last_open_time") is not None and actual_last is not None and int(actual_last) > int(ce["last_open_time"]):
            raise ManifestStale(f"data has newer rows than manifest: {os.path.basename(path)} manifest_last={ce['last_open_time']} actual_last={actual_last}")
        # ManifestMismatch: hash differs for the same row range (corruption; NOT silently fallback)
        if actual != ce.get("partition_hash"):
            raise ManifestMismatch(f"partition content_hash mismatch: {os.path.basename(path)} manifest={ce.get('partition_hash')} actual={actual}")
        return table, rows

    def _read_table_once(self, symbol: str, interval: str, start_ms: Optional[int], end_ms: Optional[int],
                         partitions: Optional[List[str]]):
        import pyarrow as pa
        manifest = self.read_manifest(symbol, interval)   # re-read manifest (retry uses fresh manifest)
        cache = manifest.get("partition_hashes", {}) or {}
        if partitions is not None:
            parts = self._partitions_for(symbol, interval, partitions)
        elif start_ms is not None or end_ms is not None:
            parts = self._partitions_for_range(symbol, interval, start_ms, end_ms)  # map range -> overlapping partitions BEFORE read/verify
        else:
            parts = self._partitions_for(symbol, interval, None)
        tables = []
        for p in parts:
            if not os.path.exists(p):
                raise ManifestMismatch(f"partition missing: {p}")
            rel = partition_relpath(self.base, p)
            if rel not in cache:
                raise ManifestMismatch(f"partition not in manifest: {rel}")
            table, _rows = self._read_verified_partition(p, cache[rel])  # read once; verify; return same table
            tables.append(table)
        # verify global rolled hash ONLY when the whole set is requested
        if partitions is None and start_ms is None and end_ms is None:
            rels = sorted(partition_relpath(self.base, p) for p in parts)
            rolled = rollup_hash(cache[r]["partition_hash"] for r in sorted(rels) if r in cache)
            if rolled != manifest.get("content_hash"):
                raise ManifestMismatch(f"content_hash mismatch {symbol}/{interval}: manifest={manifest.get('content_hash')} recomputed={rolled}")
        if not tables:
            return pa.table({k: pa.array([], type=_arrow_type(k)) for k in _SCHEMA_FIELDS})
        out = pa.concat_tables(tables)
        if start_ms is not None or end_ms is not None:
            out = _filter_time(out, start_ms, end_ms)
        return out

    def read_table(self, symbol: str, interval: str, start_ms: Optional[int] = None, end_ms: Optional[int] = None,
                   partitions: Optional[List[str]] = None):
        """Return a pyarrow.Table of raw validated candles. Read each partition ONCE; verify manifest hash; return the
        SAME in-memory table verified. Time-range filter `start_ms<=open_time<=end_ms`; maps range to overlapping
        partitions BEFORE reading/verifying. Retries once on ManifestStale or ManifestMismatch (re-reads manifest) then raises."""
        try:
            return self._read_table_once(symbol, interval, start_ms, end_ms, partitions)
        except (ManifestStale, ManifestMismatch):
            time.sleep(0.02)
            return self._read_table_once(symbol, interval, start_ms, end_ms, partitions)  # retry once; re-reads manifest

    def read(self, symbol: str, interval: str, partitions: Optional[List[str]] = None) -> List[dict]:
        """Thin convenience over read_table(): verified raw candles sorted by open_time. Retries once on stale/mismatch."""
        t = self.read_table(symbol, interval, partitions=partitions)
        rows = [_norm_row(r) for r in t.to_pylist()]; rows.sort(key=lambda r: r["open_time"]); return rows

    def full_verify(self, symbol: str, interval: str) -> dict:
        """Separate full-dataset verification (not implied by read()). Recomputes every partition + rolled hash."""
        manifest = self.read_manifest(symbol, interval)
        parts = self._partitions_for(symbol, interval, None)
        cache = manifest.get("partition_hashes", {}) or {}
        rels = sorted(partition_relpath(self.base, p) for p in parts)
        ok = True; problems = []
        recomputed = {}
        for p, rel in zip(sorted(parts, key=lambda p: partition_relpath(self.base, p)), rels):
            actual = partition_hash_from_parquet(p); recomputed[rel] = actual
            if cache.get(rel, {}).get("partition_hash") != actual:
                ok = False; problems.append(f"partition mismatch: {rel}")
        rolled = rollup_hash(recomputed[r] for r in sorted(recomputed))
        if rolled != manifest.get("content_hash"):
            ok = False; problems.append(f"content_hash mismatch: manifest={manifest.get('content_hash')} recomputed={rolled}")
        result = {"ok": ok, "problems": problems, "partitions": len(parts), "content_hash": manifest.get("content_hash"),
                  "recomputed": rolled, "row_count": manifest.get("row_count"), "filled_count": manifest.get("filled_count")}
        if not ok:
            raise ManifestMismatch(f"full_verify failed for {symbol}/{interval}: {problems}")   # clear error; no silent fallback
        return result


def partitions_not_full(parts: List[str], all_parts: List[str]) -> bool:
    return sorted(os.path.abspath(p) for p in parts) != sorted(os.path.abspath(p) for p in all_parts)


def reader(store_base_dir: str, meta_path: Optional[str] = None) -> ReadOnlyReader:
    return ReadOnlyReader(store_base_dir, meta_path=meta_path)


def reconcile_at_start(mem, store_base_dir: str, meta_path: str, symbol: str, interval: str, stop_event=None) -> tuple:
    """NO SILENT RE-BLESS. At runner start, compare each partition vs EXISTING manifest. For any partition that differs:
    WARN log (partition, old hash, new hash, row_count before/after), append bounded repair_log in manifest
    (timestamp,partition,old,new,row_count before/after), Memory.note. Never regenerate quietly. Refresh known_gaps/
    conflicts at runner start. Returns (manifest, changes). `dataset_repaired` flag."""
    from fta_data.log import warn as _warn
    # M3: warn on case-split symbol partitions
    try:
        for name in os.listdir(store_base_dir):
            if name.startswith("symbol="):
                sym = name.split("=",1)[1]
                if sym != sym.upper():
                    _warn(f"symbol-case partition detected: {name} (expected symbol={sym.upper()}); run migration tool")
    except Exception:
        pass
    mp = manifest_path(store_base_dir, symbol, interval)
    prev = None; old_cache = {}
    if os.path.exists(mp):
        try:
            prev = _read_json(mp); old_cache = (prev.get("partition_hashes", {}) or {})
        except Exception:
            prev = None; old_cache = {}
    parts = _partitions_on_disk(store_base_dir, symbol, interval)
    changes = []
    for p in parts:
        if stop_event is not None and getattr(stop_event, "is_set", lambda: False)():
            break
        rel = partition_relpath(store_base_dir, p)
        old_entry = old_cache.get(rel)
        old_hash = (old_entry or {}).get("partition_hash"); old_rc = (old_entry or {}).get("row_count")
        try:
            st = os.stat(p); mt = [int(st.st_mtime_ns), int(st.st_size)]
        except Exception:
            mt = None
        # cheap compare: unchanged mtime+size vs manifest cache => no diff (no hash). Hash only when different/missing.
        if old_entry is not None and mt is not None and old_entry.get("mtime") == mt:
            continue
        try:
            table_rows = [_norm_row(r) for r in __import__("pyarrow.parquet", fromlist=["read_table"]).read_table(p).to_pylist()]
            actual = partition_hash(table_rows); rc = len(table_rows)
        except Exception as e:  # noqa: BLE001
            actual = f"ERROR:{e}"; rc = None
        if old_entry is None or old_hash != actual or old_rc != rc:
            change = {"ts": _now_ms(), "partition": rel, "old": old_hash, "new": actual,
                      "row_count_before": old_rc, "row_count_after": rc, "mtime": mt}
            changes.append(change)
            _warn(f"dataset partition differs from manifest; NOT silently re-blessing: partition={rel} old_hash={old_hash} new_hash={actual} row_count_before={old_rc} row_count_after={rc}")
    # partitions in cache no longer on disk
    on_disk_rels = {partition_relpath(store_base_dir, p) for p in parts}
    for rel in old_cache:
        if rel not in on_disk_rels:
            change = {"ts": _now_ms(), "partition": rel, "old": old_cache[rel].get("partition_hash"), "new": None,
                      "row_count_before": old_cache[rel].get("row_count"), "row_count_after": 0}
            changes.append(change); _warn(f"dataset partition missing vs manifest: partition={rel} old_hash={old_cache[rel].get('partition_hash')}")
    m = write_manifest(store_base_dir, meta_path, symbol, interval)   # refresh gaps/conflicts at runner start
    # preserve prior repair log
    prev_log = list((prev or {}).get("repair_log", []))
    if changes:
        log = (prev_log + changes)[-50:]                                  # bounded
        m["repair_log"] = log; m["dataset_repaired"] = True
        _atomic_write_json(mp, m)
        if mem is not None and hasattr(mem, "note"):
            for ch in changes:
                try: mem.note(f"dataset_repaired partition={ch['partition']} old={ch['old']} new={ch['new']} row_count {ch['row_count_before']}->{ch['row_count_after']}", kind="dataset_repaired", title="manifest repair")
                except Exception: pass
    else:
        if prev_log:
            m["repair_log"] = prev_log; m["dataset_repaired"] = bool((prev or {}).get("dataset_repaired", False))
        elif prev and prev.get("dataset_repaired"):
            m["dataset_repaired"] = True
        if (m.get("repair_log") or m.get("dataset_repaired")) and prev:
            _atomic_write_json(mp, m)
    return m, changes


def record_manifest_at_runner_start(mem, store_base_dir: str, meta_path: str, symbols, intervals=("1m",),
                                    log=None, stop_event=None) -> List[dict]:
    """Record manifest hash at runner start. log line (durable) + Memory.note. NO schema change; trades untouched;
    memory_db=':memory:' -> log line durable. `mem` optional Memory. Not order code. NO SILENT RE-BLESS (reconcile_at_start).
    Provenance failure -> ERROR log + `dataset_unpinned` + NEVER stops runner. `dataset_repaired` flag."""
    log = log or (lambda msg, level="info": None)
    recorded = []; dataset_unpinned = False; dataset_repaired = False
    for sym in symbols:
        for interval in intervals:
            try:
                m, changes = reconcile_at_start(mem, store_base_dir, meta_path, sym, interval, stop_event=stop_event)
                if changes: dataset_repaired = True
            except Exception as e:  # noqa: BLE001
                m = {"symbol": sym, "interval": interval, "error": str(e), "content_hash": None}
                changes = []
                dataset_unpinned = True
                try:
                    from fta_data.log import error as _err; _err(f"dataset provenance FAILED; dataset_unpinned; NOT stopping runner: symbol={sym} interval={interval} err={e}")
                except Exception: pass
                try: log(f"[runner] dataset provenance FAILED dataset_unpinned symbol={sym} interval={interval} err={e}", "error")
                except Exception: pass
            h = m.get("content_hash")
            line = (f"dataset_manifest symbol={sym} interval={interval} dataset_version={m.get('dataset_version')} "
                    f"writer_version={m.get('writer_version')} manifest_hash={h} row_count={m.get('row_count')} "
                    f"filled_count={m.get('filled_count')} known_gaps={len(m.get('known_gaps', []) or [])} "
                    f"known_gaps_error={m.get('known_gaps_error')} conflict_count={m.get('conflict_count')} "
                    f"first_open_time={m.get('first_open_time')} last_open_time={m.get('last_open_time')} "
                    f"dataset_repaired={bool(changes)} dataset_unpinned={h is None}")
            try: log(f"[runner] {line}", "info")
            except Exception: pass
            try:
                from fta_data.log import info as _info; _info(line)
            except Exception: pass
            if h is None: dataset_unpinned = True
            if mem is not None and hasattr(mem, "note"):
                try: mem.note(line, kind="dataset_manifest", title=f"manifest {sym}/{interval}")
                except Exception: pass
            recorded.append(m)
    # expose flags on returned structure for runner status
    if recorded is not None:
        pass
    recorded_flags = {"dataset_unpinned": dataset_unpinned, "dataset_repaired": dataset_repaired}
    try:
        record_manifest_at_runner_start.last_flags = recorded_flags
    except Exception: pass
    # return list but also stash flags
    _ret = recorded
    _ret_flags = recorded_flags
    # can't attach to list; caller reads `record_manifest_at_runner_start.last_flags`
    return _ret

