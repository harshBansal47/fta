
"""
Standalone test runner for build_history_from_bulk_then_rest.

Run from project root:
    python test_history_build.py

Optional:
    python test_history_build.py --symbol BTCUSDT --days 30
    python test_history_build.py --config fta_config.json --data candles.db
"""

import argparse
import logging
import traceback

from fta.config import Config
from fta_data.store import CandleStore
from fta_data.history_build import build_history_from_bulk_then_rest
from fta.binance import BinanceBroker


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="fta_config.json")
    parser.add_argument("--symbol", default="BTCUSDT")
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--data", default="candles.db")

    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    cfg = Config.load(args.config) if args.config else Config()

    print("\n========== CONFIG ==========")
    print("Symbol:", args.symbol)
    print("Days:", args.days)
    print("Database:", args.data)

    broker = BinanceBroker(cfg)
    store = CandleStore(path=args.data)

    try:
        print("\n========== STARTING HISTORY BUILD ==========\n")

        result = build_history_from_bulk_then_rest(
            broker=broker,
            store=store,
            symbol=args.symbol,
            days=args.days,
        )

        print("\n========== RESULT ==========")
        print("Status:", result.get("status"))
        print("Rows:", result.get("row_count"))
        print("Full result:", result)

        breakpoint()  # Inspect result and store here.

    except Exception:
        print("\n========== ERROR ==========")
        traceback.print_exc()
        breakpoint()

    finally:
        store.close()


if __name__ == "__main__":
    main()
