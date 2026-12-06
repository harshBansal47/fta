"""Standalone raw-candle recorder (Phase 5/6 design + entrypoint).

Purpose: run the data writer (REST/WS ingest + canonical store) as its own process.
No order code, no strategy, no execution. Acquires CandleStore OS writer lock.

Design (minimal, honest):
- Process owns CandleStore writer lock (single writer).
- Uses existing build_history_from_bulk_then_rest / REST backfill / WS ingest paths.
- Engine/strategy can run as a separate read-only consumer later (not wired here).
- paper_trading/testnet only by default; no live order endpoints.

Operational entrypoint is intentionally thin: construct a Binance market-data broker
and invoke the existing history builder. Extend to WS ingest loop as needed.
"""
from __future__ import annotations

def main() -> int:
    # Design-first entrypoint: real wiring requires broker + config selection.
    # Kept as a safe stub (no orders, no strategy).
    print("fta.recorder: standalone data recorder stub (no orders/strategy). Use existing history builder with a configured broker.")
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
