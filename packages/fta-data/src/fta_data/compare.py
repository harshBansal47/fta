"""Compare two candle data directories (by open_time and values)."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from fta_data.store import CandleStore


def _open_store(dir_path: str) -> CandleStore:
    p = Path(dir_path)
    # recorder/engine standard layout: <dir>/candles.db (+ <dir>/candles_parquet)
    if (p / "candles.db").exists():
        return CandleStore(path=str(p / "candles.db"), readonly=True)
    # explicit db path passed directly
    if p.is_file() and p.suffix == ".db":
        return CandleStore(path=str(p), readonly=True)
    # legacy/alt layout
    base = str(p / "candles") if (p / "candles").exists() else str(p)
    meta = str(p / "candles_meta.sqlite") if (p / "candles_meta.sqlite").exists() else str(p / "meta.sqlite")
    return CandleStore(base_dir=base, meta_path=meta, readonly=True)


def compare_dirs(dir_a: str, dir_b: str, *, symbol: str = "BTCUSDT", interval: str = "1m") -> dict:
    a = _open_store(dir_a)
    b = _open_store(dir_b)
    try:
        rows_a = a.read_table(symbol, interval)
        rows_b = b.read_table(symbol, interval)
    finally:
        a.close(); b.close()
    map_a = {int(c.t): c for c in rows_a}
    map_b = {int(c.t): c for c in rows_b}
    keys_a = set(map_a); keys_b = set(map_b)
    common = sorted(keys_a & keys_b)
    only_a = sorted(keys_a - keys_b)
    only_b = sorted(keys_b - keys_a)
    diffs = []
    for t in common:
        ca, cb = map_a[t], map_b[t]
        va = (ca.o, ca.h, ca.l, ca.c, ca.v)
        vb = (cb.o, cb.h, cb.l, cb.c, cb.v)
        if va != vb:
            diffs.append({"open_time": t, "a": va, "b": vb})
            if len(diffs) >= 20:
                break
    # gaps
    def gaps(keys):
        ks = sorted(keys); out=[]
        for x,y in zip(ks, ks[1:]):
            if y-x > 60:
                out.append({"from": x, "to": y, "missing_minutes": (y-x)//60 - 1})
                if len(out) >= 20: break
        return out
    return {
        "symbol": symbol,
        "interval": interval,
        "a_count": len(rows_a),
        "b_count": len(rows_b),
        "common": len(common),
        "only_a": len(only_a),
        "only_b": len(only_b),
        "value_differences": len(diffs),
        "sample_differences": diffs[:10],
        "a_gaps_sample": gaps(keys_a),
        "b_gaps_sample": gaps(keys_b),
    }


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("dir_a")
    ap.add_argument("dir_b")
    ap.add_argument("--symbol", default="BTCUSDT")
    ap.add_argument("--interval", default="1m")
    args = ap.parse_args(argv)
    res = compare_dirs(args.dir_a, args.dir_b, symbol=args.symbol, interval=args.interval)
    print(json.dumps(res, indent=2))


if __name__ == "__main__":
    main()
