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


class ManifestMismatch(Exception):
    """content_hash mismatch / missing manifest / missing partition / corrupted dataset. Fail closed."""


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
    out = dict(r)
    out.setdefault("is_filled", False)
    out["open_time"] = int(out["open_time"])
    for k in ("o", "h", "l", "c", "v", "quote_volume", "taker_buy_base"):
        out[k] = float(out.get(k, 0.0) or 0.0)
    out["trades"] = int(out.get("trades", 0) or 0)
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
    return partition_hash(table.to_pylist())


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


def _atomic_write_json(path: str, data: dict) -> None:
    os.makedirs(os.path.dirname(os.path.abspath(path)) or ".", exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, sort_keys=True); f.flush(); os.fsync(f.fileno())
    os.replace(tmp, path)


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
        return [{"error": f"gaps read failed: {e}"}]   # surface; never hide known_gaps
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
        if cached and cached.get("mtime") == mtime_ns:
            ph = cached["partition_hash"]; pc = cached["row_count"]; pf = cached["filled_count"]
            pfirst = cached.get("first_open_time"); plast = cached.get("last_open_time")
        else:
            import pyarrow.parquet as pq
            rows = [_norm_row(r) for r in pq.read_table(p).to_pylist()]
            ph = partition_hash(rows); pc = len(rows); pf = sum(1 for r in rows if r["is_filled"])
            pfirst = min((r["open_time"] for r in rows), default=None); plast = max((r["open_time"] for r in rows), default=None)
        new_cache[rel] = {"partition_hash": ph, "row_count": pc, "filled_count": pf,
                          "first_open_time": pfirst, "last_open_time": plast, "mtime": list(mtime_ns) if mtime_ns else None}
        row_count += pc; filled_count += pf
        if pfirst is not None:
            first = pfirst if first is None else min(first, pfirst)
        if plast is not None:
            last = plast if last is None else max(last, plast)
    content_hash = rollup_hash(v["partition_hash"] for v in new_cache.values()) if new_cache else hashlib.sha256(b"").hexdigest()
    return {
        "dataset_version": DATASET_VERSION, "schema": SCHEMA_NAME, "writer_version": WRITER_VERSION,
        "symbol": symbol, "interval": interval,
        "first_open_time": first, "last_open_time": last, "row_count": row_count,
        "content_hash": content_hash, "known_gaps": _known_gaps(meta_path, symbol, interval),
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
    """Incremental: recompute ONLY this partition's hash + merge cache; rewrite manifest atomically (data already
    written atomically first). No 365-day rehash."""
    mp = manifest_path(store_base_dir, symbol, interval)
    prev_cache = {}
    if os.path.exists(mp):
        try:
            prev_cache = _read_json(mp).get("partition_hashes", {}) or {}
        except Exception:
            prev_cache = {}
    rel = partition_relpath(store_base_dir, partition_path)
    st = os.stat(partition_path); mtime = (st.st_mtime_ns, st.st_size)
    import pyarrow.parquet as pq
    rows = [_norm_row(r) for r in pq.read_table(partition_path).to_pylist()]
    prev_cache[rel] = {"partition_hash": partition_hash(rows), "row_count": len(rows),
                       "filled_count": sum(1 for r in rows if r["is_filled"]),
                       "first_open_time": min((r["open_time"] for r in rows), default=None),
                       "last_open_time": max((r["open_time"] for r in rows), default=None), "mtime": [mtime[0], mtime[1]]}
    return write_manifest(store_base_dir, meta_path, symbol, interval, partition_hashes=prev_cache)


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

    def _verify(self, symbol: str, interval: str, parts: List[str], manifest: dict) -> None:
        cache = manifest.get("partition_hashes", {}) or {}
        rels = [partition_relpath(self.base, p) for p in parts]
        # verify ONLY the partitions being read
        for p, rel in zip(parts, rels):
            if not os.path.exists(p):
                raise ManifestMismatch(f"partition missing: {rel}")
            actual = partition_hash_from_parquet(p)
            if rel not in cache:
                raise ManifestMismatch(f"partition not in manifest: {rel}")
            if cache[rel].get("partition_hash") != actual:
                raise ManifestMismatch(f"partition content_hash mismatch: {rel} (manifest={cache[rel].get('partition_hash')} actual={actual})")
        if partitions_not_full(parts, self._partitions_for(symbol, interval, None)):
            # reading a subset: verify subset's rolled hash against recomputed subset, not global; global checked in full_verify
            pass
        # recomputed rolled hash over READ partitions must match recomputation; global content_hash checked only for full set
        read_rollup = rollup_hash(cache[r]["partition_hash"] for r in sorted(rels))
        # no silent fallback: if reading all partitions, rolled hash must equal manifest.content_hash
        all_rels = sorted(partition_relpath(self.base, p) for p in self._partitions_for(symbol, interval, None))
        if sorted(rels) == all_rels:
            if read_rollup != manifest.get("content_hash"):
                raise ManifestMismatch(f"content_hash mismatch for {symbol}/{interval}: manifest={manifest.get('content_hash')} recomputed={read_rollup}")

    def read(self, symbol: str, interval: str, partitions: Optional[List[str]] = None) -> List[dict]:
        """Return raw validated candles for verified partitions. Raise ManifestMismatch on any mismatch."""
        manifest = self.read_manifest(symbol, interval)
        parts = self._partitions_for(symbol, interval, partitions)
        self._verify(symbol, interval, parts, manifest)
        import pyarrow.parquet as pq
        rows = []
        for p in parts:
            rows.extend(_norm_row(r) for r in pq.read_table(p).to_pylist())
        rows.sort(key=lambda r: r["open_time"])
        return rows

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


def record_manifest_at_runner_start(mem, store_base_dir: str, meta_path: str, symbols, intervals=("1m",),
                                    log=None) -> List[dict]:
    """Record manifest hash at runner start. log line (durable) + Memory.note. NO schema change; trades untouched;
    memory_db=':memory:' -> log line durable. `mem` optional Memory. Not order code."""
    log = log or (lambda msg, level="info": None)
    recorded = []
    for sym in symbols:
        for interval in intervals:
            try:
                m = write_manifest(store_base_dir, meta_path, sym, interval)
            except Exception as e:  # noqa: BLE001
                m = {"symbol": sym, "interval": interval, "error": str(e), "content_hash": None}
            h = m.get("content_hash")
            line = (f"dataset_manifest symbol={sym} interval={interval} dataset_version={m.get('dataset_version')} "
                    f"writer_version={m.get('writer_version')} manifest_hash={h} row_count={m.get('row_count')} "
                    f"filled_count={m.get('filled_count')} known_gaps={len(m.get('known_gaps', []) or [])} "
                    f"conflict_count={m.get('conflict_count')} first_open_time={m.get('first_open_time')} last_open_time={m.get('last_open_time')}")
            try:
                log(f"[runner] {line}", "info")
            except Exception:
                pass
            try:
                from fta.log import info as _info; _info(line)
            except Exception:
                pass
            if mem is not None and hasattr(mem, "note"):
                try:
                    mem.note(line, kind="dataset_manifest", title=f"manifest {sym}/{interval}")
                except Exception:
                    pass
            recorded.append(m)
    return recorded
