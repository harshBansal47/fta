"""Capture REAL Binance USDⓈ-M TESTNET Algo Order responses into tests/fixtures/algo_real/.

Requirement 7. NOT run in tests; run manually with testnet keys in env. NOT verified in offline sandbox.
Hand-written fixtures live in tests/fixtures/algo/ (marked _meta source=hand-written); captured here separately.

Setup:
    export BINANCE_API_KEY=... BINANCE_API_SECRET=...   # TRADE-ONLY, no withdrawal, testnet; never printed
    python tests/capture_algo_fixtures.py --symbol BTCUSDT --notional 50

Safety: testnet default; scrubs keys; writes response JSON only; cleans up (cancels + flattens) in finally.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

OUT = os.path.join(os.path.dirname(__file__), "fixtures", "algo_real")

_SCRUB = re.compile(r"(api_key|api_secret|signature|X-MBX-APIKEY|secret)", re.I)


def scrub(obj):
    if isinstance(obj, dict):
        return {k: ("***" if _SCRUB.search(str(k)) else scrub(v)) for k, v in obj.items()}
    if isinstance(obj, list):
        return [scrub(x) for x in obj]
    return obj


def write(name, obj):
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, name + ".json"), "w") as f:
        json.dump(scrub(obj), f, indent=1)
    print("captured", name)


def capture(symbol="BTCUSDT", notional=50.0):
    from fta.binance import BinanceBroker
    from fta.config import Config

    cfg = Config(testnet=True)                              # testnet default; NOT live
    # SAFETY: assert testnet base URL; REFUSE to run otherwise (testnet != proof; results = strong evidence).
    from fta.binance import TESTNET_BASE
    assert cfg.testnet, "capture_algo_fixtures is TESTNET-ONLY; refusing to run"
    b0 = BinanceBroker(cfg)
    assert b0.base == TESTNET_BASE, f"refusing: not testnet base {b0.base!r} (expected {TESTNET_BASE!r})"
    if not os.environ.get(cfg.api_key_env) or not os.environ.get(cfg.api_secret_env):
        raise SystemExit(f"set {cfg.api_key_env}/{cfg.api_secret_env} (testnet, trade-only, no-withdrawal); keys never printed")
    b = b0

    try:
        b.set_position_mode_one_way(); b.set_isolated_leverage(symbol, 20)
        # open a tiny testnet position to place real conditional orders against
        info = b.symbol_info(symbol); step = info.lot_step if info else 0.001
        px = b.book_ticker(symbol)["ask"] or 0.0
        qty = max(step, round((notional / px) / step) * step) if px else step
        b.place_entry(symbol, "long", qty, "capture-entry")

        # capture raw signed responses where possible (use _signed via place_*); re-request for GETs
        stop_cid = "capture-stop"; tp_cid = "capture-tp"
        # place stop
        resp_stop = b._place_algo(symbol, "long", cfg.stop_order_type, px * 0.99, stop_cid, close_position=True)
        write("algo_stop_placed", resp_stop)
        write("algo_stop_query", b.query_algo_order(client_algo_id=stop_cid, symbol=symbol)["raw"])
        write("open_algo_orders", b.open_algo_orders(symbol))
        write("historical_algo_orders", b.historical_algo_orders(symbol))
        write("regular_open_orders", b.open_orders())
        write("positions", b.open_positions())
        # tighten: replace stop
        resp_new = b._place_algo(symbol, "long", cfg.stop_order_type, px * 0.985, "capture-stop2", close_position=True)
        write("algo_stop_tightened", resp_new)
        write("open_algo_orders_after_tighten", b.open_algo_orders(symbol))
        # take profit
        write("algo_tp_placed", b._place_algo(symbol, "long", cfg.take_profit_order_type, px * 1.01, tp_cid, close_position=True))
        # rejected example (deliberately bad price) -> capture error shape if any
        try:
            write("algo_order_rejected", b._place_algo(symbol, "long", cfg.stop_order_type, -1, "capture-bad", close_position=True))
        except Exception as e:
            write("algo_order_rejected", {"captured_error": str(e)})
        print("captured real testnet fixtures ->", OUT)
    finally:
        # cleanup; never leave testnet position/orders unprotected
        try:
            b.flatten(symbol)
        except Exception:
            pass
        try:
            b.cancel_all_algo_orders(symbol); b.cancel_all_orders(symbol)
        except Exception:
            pass


if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("--symbol", default="BTCUSDT"); ap.add_argument("--notional", type=float, default=50.0)
    a = ap.parse_args(); capture(a.symbol, a.notional)
