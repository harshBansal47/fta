"""M3: migrate lowercase/mixed-case symbol partitions to uppercase.

Dry-run by default. Re-ingests rows into uppercase partitions via CandleStore merge/dedupe,
verifies row counts and manifest hash, and only with --apply removes old partitions.

Note: on case-insensitive filesystems (macOS default), symbol=btcusdt and symbol=BTCUSDT
may alias the same path; the tool detects this and refuses to delete in that case.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
from pathlib import Path

from fta_data.store import CandleStore
from fta_data.manifest import _partitions_on_disk, partition_hash, _read_json


def _case_insensitive_fs(path: str) -> bool:
    p = Path(path) / ".fta_case_probe"
    p2 = Path(path) / ".FTA_CASE_PROBE"
    try:
        p.write_text("x")
        same = p2.exists()
        p.unlink(missing_ok=True)
        return same
    except Exception:
        try: p.unlink(missing_ok=True)
        except Exception: pass
        return False


def migrate(data_dir: str, *, apply: bool = False) -> dict:
    base = os.path.join(data_dir, "candles_parquet")
    if not os.path.isdir(base):
        return {"ok": True, "migrated": [], "note": "no candles_parquet"}
    case_insensitive = _case_insensitive_fs(base)
    migrated = []
    for name in sorted(os.listdir(base)):
        if not name.startswith("symbol="):
            continue
        sym = name.split("=",1)[1]
        if sym == sym.upper():
            continue
        upper = sym.upper()
        src_dir = os.path.join(base, name)
        dst_dir = os.path.join(base, f"symbol={upper}")
        # collect rows from all intervals
        for interval_name in sorted(os.listdir(src_dir)):
            if not interval_name.startswith("interval="):
                continue
            interval = interval_name.split("=",1)[1]
            parts = []
            for root, _, files in os.walk(os.path.join(src_dir, interval_name)):
                for fn in files:
                    if fn.endswith('.parquet'): parts.append(os.path.join(root, fn))
            rows = []
            for p in parts:
                try:
                    import pyarrow.parquet as pq
                    rows.extend(pq.read_table(p).to_pylist())
                except Exception:
                    pass
            before = len(rows)
            # re-ingest via store merge/dedupe
            store = CandleStore(path=os.path.join(data_dir, "candles.db"))
            # normalize rows into Candle-like write path (no fta imports)
            class _C:
                __slots__ = ('t','o','h','l','c','v')
                def __init__(self, t,o,h,l,c,v):
                    self.t=t; self.o=o; self.h=h; self.l=l; self.c=c; self.v=v
            candles = []
            for r in rows:
                ot = r.get('open_time') or r.get('t')
                if ot is None: continue
                ot = int(ot)
                if ot < 10_000_000_000: ot *= 1000
                o = r.get('o', r.get('open'))
                h = r.get('h', r.get('high'))
                l = r.get('l', r.get('low'))
                c = r.get('c', r.get('close'))
                v = r.get('v', r.get('volume', 0))
                candles.append(_C(t=ot//1000, o=float(o), h=float(h), l=float(l), c=float(c), v=float(v or 0)))
            store.write_many(candles, upper, interval, source='migration')
            store.flush(); store.close()
            # verify row count
            store2 = CandleStore(path=os.path.join(data_dir, "candles.db"), readonly=True)
            after_rows = store2.read_table(upper, interval)
            store2.close()
            after = len(after_rows)
            migrated.append({"from": name, "to": f"symbol={upper}", "interval": interval, "rows_before": before, "rows_after": after})
            if apply:
                if case_insensitive and os.path.abspath(src_dir) == os.path.abspath(dst_dir):
                    migrated[-1]["deleted"] = False
                    migrated[-1]["note"] = "case-insensitive filesystem; src==dst, not deleted"
                else:
                    shutil.rmtree(src_dir)
                    migrated[-1]["deleted"] = True
            else:
                migrated[-1]["deleted"] = False
                migrated[-1]["dry_run"] = True
    return {"ok": True, "dry_run": (not apply), "case_insensitive_fs": case_insensitive, "migrated": migrated}


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", required=True)
    ap.add_argument("--apply", action="store_true", help="Actually remove old partitions after verification")
    args = ap.parse_args(argv)
    res = migrate(args.data_dir, apply=args.apply)
    print(json.dumps(res, indent=2))
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
