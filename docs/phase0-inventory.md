# Phase 0 — baseline inventory (no code changes)

- Commit at start: `c70ec65e095977ec632ed8bb80e245fbc5c71652`
- Baseline test count: **352 passed, 1 pre-existing Starlette warning** (`pytest tests -q`), Python 3.13, single `fta` package + `uv.lock`.
- `paper_trading=true`; no real orders; `PaperBroker`; no risk/strategy change.

## Every import in `fta/data/*.py` pointing outside `fta.data`
(From `grep -rnE "^\s*(from|import)\s+fta\." fta/data` filtering `fta.data.`; `__pycache__` excluded.)

### `fta.indicators`
- `fta/data/core.py`: `Candle`, `WARMUP`
- `fta/data/ws.py`: `Candle`
- `fta/data/store.py`: `Candle`, `compute_frame`, `WARMUP`
- `fta/data/bulk.py`: `Candle`
- `fta/data/__init__.py`: `Candle`
(`Candle` is *defined* in `fta/indicators.py`; `fta.data.core` re-exports it. `compute_frame`/`WARMUP` are feature code in `fta.indicators`.)

### `fta.log`
- `fta/data/connectivity.py`, `fta/data/history.py`, `fta/data/history_build.py`, `fta/data/ws.py`, `fta/data/store.py`, `fta/data/fetch.py`, `fta/data/bulk.py`, `fta/data/live.py` (`fta.log.{warn,log,exception,info,debug,log_every,error}`).

### `fta.async_utils`
- `fta/data/fetch.py`: `gather_blocking`.

### `fta.binance` (order-capable part)
- `fta/data/fetch.py`: `last_used_weight`  *(read-only weight accounting, NOT order submission; but module also defines order code)*
- `fta/data/live.py`: `parse_algo_update`, `ALGO_UPDATE_EVENT`, `normalize_algo_order`  *(ORDER/user-data normalization; boundary violation)*
- `fta/data/__init__.py` re-exports `fta.data.live.*`.

**Not imported by `fta.data`:** `fta.execution`, `fta.risk`, `fta.paper`, `fta.app`, `fta.runner`, `fta.memory`. (No direct import; but `fta.data.live.on_reconnect` *calls back into* `execution.reconcile + audit_protection` at runtime — see below. `fta.binance` is order-capable.)

## Every place `fta.data.live` ORDER / user-data functions are used
- `fta/data/live.py:20` `from fta.binance import parse_algo_update, ALGO_UPDATE_EVENT, normalize_algo_order`
- `fta/data/live.py:96-104` `on_user_data(event, on_algo_update)`: `ORDER_TRADE_UPDATE`-style + `ALGO_UPDATE`; `parse_algo_update`/`normalize_algo_order`; `on_algo_update(norm)`
- `fta/data/live.py` `LiveFeed(..., on_reconnect=...)`; `fta/data/live.py:148-149` `on_reconnect()` `# -> execution.reconcile + audit_protection`
- `fta/data/__init__.py` re-exports `fta.data.live.{BulkDownloader,LiveFeed,verify_checksum,ListenKeyKeepalive}`.
- **Separately** `fta.execution.handle_user_data` (`fta/execution.py`) imports `fta.binance.{parse_algo_update,normalize_algo_order,ALGO_UPDATE_EVENT}` (not from `fta.data`) — engine-side, fine.
- `fta.runner` `on_position_closed`, `on_user_stream_reconnect`, `handle_user_data`, `_apply_mode`... — engine-side; `fta.binance.UserDataWS` (`fta.binance`, not `fta.data`). (`fta.data.candles` `KlineWS` != `fta.binance.UserDataWS`.)

## Order-capable `fta.binance` symbols (engine-only; `fta.data` touches only the 3 noted above + `last_used_weight`)
`_ensure_prefix,_is_own_order,_order_type,_order_side,_is_stop,_algo_status,_is_protected,normalize_algo_order,parse_algo_update,_guarded,_order_side_for_reduce,_place_algo,place_stop,query_algo_order,open_algo_orders,historical_algo_orders,cancel_algo_order,cancel_own_orders,cancel_own_algo_orders,cancel_all_algo_orders,replace_stop,cancel_order,cancel_all_orders,flatten,_has_stop,_apply_mode,set_margin_mode_and_leverage,set_isolated_leverage,set_position_mode_one_way,setup_symbol,ensure_one_way,leverage_brackets,max_leverage_at_notional,maint_margin_rate_at_notional,_setup_error_detail,_algoOrder,_PROTECTED,_ORDER_TRADE_UPDATE,ORDER_TRADE_UPDATE,ALGO_UPDATE_EVENT,newOrderRespType,_retry,_guarded,_persist` + `BinanceBroker`, `UserDataWS`, `place_entry`, `_order`, `_algo`, `_orders`, `_id`, `_persist`, `_has_stop`, `_order`, `_persist`.

## Per-module classification (`fta/data/*.py`)
- **`fta/data/__init__.py`** — package exports; re-exports `Candle`, `fta.data.live.*`, `fta.data.candles.*`. *(compat shim; order-capable via `fta.data.live`)*
- **`fta/data/candles.py`** — "Compatibility: candle data operations"; `from fta.data.store import *` + `KlineWS`. *(raw/compat; transitively derived)*
- **`fta/data/core.py`** — pure data utilities + `Candle` re-export: `resample`,`all_timeframes`,`find_gaps`,`merge_backfill`,`warmup`,`closed_and_live`,`HistoricalLoader`,`ReconnectingStream`,`StreamHealth`,`load_csv_1m`,`TIMEFRAME_SECONDS`,`TIMEFRAMES`,`BASE_SECONDS`. `Candle` from `fta.indicators`. **DERIVED/FEATURE** (timeframe resampling + gap) + **raw load**; no order. *(Candle not owned; WARMUP feature)*
- **`fta/data/store.py`** — `CandleStore` (**raw storage**: Parquet `CANDLE_SCHEMA`, atomic, dedup, `META_SCHEMA`, gaps/conflicts/history_tasks/history_status, REST authoritative) **+ `CandleBook`** (live view + `_m1`,`_derive_strict`,`_derive_strict_cached`,`_m1_epoch`,`_tf_series_cache`,`_frame_cache`,`_history_frame_cache`,`_bucket_start_ms`,`_is_contiguous`,`has_blocking_gaps`, `compute_frame`). **RAW + DERIVED-FEATURE mixed.** imports `fta.indicators`. no order.
- **`fta/data/ws.py`** — `KlineWS` transport; `Candle`; gap/reconnect/backfill → `CandleStore`. **raw ingest transport.** no order. (≠ `fta.binance.UserDataWS`.)
- **`fta/data/live.py`** — `BulkDownloader`,`LiveFeed`,`ListenKeyKeepalive`,`verify_checksum`,`ReconnectingStream`,`StreamHealth`, bulk+checksum; **+ `on_user_data`,`on_algo_update`,`ALGO_UPDATE`,`ORDER_TRADE_UPDATE`,`parse_algo_update`,`normalize_algo_order`,`ALGO_UPDATE_EVENT`, `on_reconnect→execution.reconcile+audit_protection`. ORDER/USER-DATA boundary violation.** `fta.binance`. `ListenKeyKeepalive` = order-adjacent user-data listen-key.
- **`fta/data/fetch.py`** — REST kline fetch `_guarded`/`_retry`, `gather_blocking`, `last_used_weight`, history gap-fill → `CandleStore`. **raw ingest.** no order submission; `fta.binance.last_used_weight` read-only. 
- **`fta/data/rest.py`** — `sync_closed_1m`, `build_history_from_bulk_then_rest`, `CandleStore`. **raw sync.** no order.
- **`fta/data/bulk.py`** — `data.binance.vision` bulk zip download, checksum, `Candle`, → `CandleStore`. **raw ingest.** no order.
- **`fta/data/history.py`** — `HistoryManager`, retry/stop, `_m1`. **history orchestration.** no order.
- **`fta/data/history_build.py`** — history build pipeline `_build_history`,`history_status`,`_m1`. **history build.** no order.
- **`fta/data/connectivity.py`** — `default_connectivity`,`Connectivity`,`_m1`. **network health.** no order. `fta.log`.
- **`fta/data/rate_limit.py`** — `default_limiter`,`RateLimiter`,`_m1`. **rate limiting.** no order.
