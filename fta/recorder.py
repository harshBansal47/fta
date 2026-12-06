"""Standalone raw-candle recorder (Phase 5/6).

Purpose: run the data writer (REST history ingest) as its own process.
No order code, no strategy, no execution. Acquires CandleStore OS writer lock.

Usage:
  python -m fta.recorder --config fta_config.json --symbols BTCUSDT ETHUSDT --days 2 --once
"""
from __future__ import annotations

import argparse
import time

from fta.config import Config
from fta_data.store import CandleStore
from fta_data.history_build import build_history_from_bulk_then_rest


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="FTA raw candle recorder (no orders/strategy)")
    ap.add_argument("--config", default="fta_config.json")
    ap.add_argument("--symbols", nargs="+", default=None)
    ap.add_argument("--data", default="candles.db")
    ap.add_argument("--days", type=int, default=2)
    ap.add_argument("--interval-s", type=int, default=300)
    ap.add_argument("--once", action="store_true")
    args = ap.parse_args(argv)

    cfg = Config.load(args.config) if args.config else Config()
    symbols = list(args.symbols or getattr(cfg, "symbols", []) or [])
    if not symbols:
        raise SystemExit("no symbols")

    # Market-data-only broker (no order placement). Paper/testnet context.
    from fta.binance import BinanceBroker
    broker = BinanceBroker(cfg)

    store = CandleStore(path=args.data)  # writer lock (single writer)
    try:
        while True:
            for sym in symbols:
                try:
                    res = build_history_from_bulk_then_rest(broker, store, sym, days=args.days)
                    print(f"[recorder] {sym} ok {res.get('status')} rows={res.get('row_count')}")
                except Exception as e:  # noqa: BLE001
                    print(f"[recorder] {sym} err {e}")
            if args.once:
                return 0
            time.sleep(max(5, args.interval_s))
    finally:
        store.close()


if __name__ == "__main__":
    raise SystemExit(main())
