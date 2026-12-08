# Data-split dual-run runbook

## Processes
A) Engine (embedded, current behaviour) on dir A
B) Recorder (sole writer) on dir B
C) Engine (read-only, recorder mode) on dir B

## Prereqs
- Python 3.13 venv activated (`.venv/bin/activate`)
- `paper_trading=true` (default). No real orders.

## Start order
1. Start recorder (B) first:
   ```bash
   .venv/bin/python -m fta_data.recorder --data-dir ./data-recorder --symbols BTCUSDT --history-days 30
   ```
   (or `fta-recorder ...` after install)
2. Wait until `data-recorder/recorder.status.json` shows recent `last_closed_open_time` per symbol.
3. Start engine C (read-only, uses recorder data):
   ```bash
   FTA_FRAME_DIGEST_LOG=./logs/frames-c.log .venv/bin/python -m fta gui --config fta_config.json
   ```
   with config containing:
   ```json
   {"data_source":"recorder","recorder_status_path":"./data-recorder/recorder.status.json","paper_trading":true}
   ```
4. (Optional comparison) Start engine A (embedded) on separate dir:
   ```bash
   FTA_FRAME_DIGEST_LOG=./logs/frames-a.log .venv/bin/python -m fta gui --config fta_config_embedded.json
   ```
   with `data_source` default/embedded and its own data dir (do not share dir B).

## recorder.status.json
Path: `<data_dir>/recorder.status.json` (atomic). Fields:
- `pid`, `started_at`, `data_dir` (absolute)
- `symbols.<SYM>.last_closed_open_time` (unix seconds, 1m close open_time)
- `symbols.<SYM>.ws_state`, `last_error`
- `manifest_hash`, `dataset_repaired`, `banned_until`, `budget_usage`

## Debug
- Recorder not advancing: check `last_error`, `banned_until`, WS state, network.
- Engine shows `recorder_down`/`data_stale`: check status file mtime, last_closed_open_time age, data_dir match.
- Data mismatch: run compare tool.

## Compare data dirs
```bash
.venv/bin/python -m fta_data.compare ./data-a ./data-recorder --symbol BTCUSDT
```

## Compare frame digests
```bash
.venv/bin/python tools/compare_frames.py logs/frames-a.log logs/frames-c.log
```

## Recovery (stale/repaired dataset)
- Stop engine C (keeps protection of existing positions local).
- Fix/restart recorder B. Confirm recorder.status.json fresh and manifest_hash stable.
- If dataset repaired, expect `dataset_repaired` flag; engine should re-read/warm-start.
- Restart engine C after recorder is healthy.

## Pass criteria
- Candles identical per open_time for compared window.
- Frame digests identical per minute, or every difference explained (timestamp/logging gap).
- Engine C makes no writes to data dir (readonly store).
- No new positions when recorder is stale/down.

## Notes
- This is not the 24h test. A 15-minute paper run is only a smoke check.
- Do not run two writers on the same data dir.

## Engine config (recorder mode)
- `data_source`: `"recorder"` (default). Use `"embedded"` only for explicit legacy comparison.
- `data_dir`: absolute/relative dir for engine-side recorder data read (also via `FTA_DATA_DIR` env). If set, engine reads `<data_dir>/candles.db` and `<data_dir>/recorder.status.json`.
- `recorder_status_path`: status file path (used when `data_dir` not set).
- `recorder_stale_s` (default 120): status/candle freshness limit.
- `recorder_wait_s` (default 10): bounded wait for next closed candle (once per tick, skipped when stale).
- `recorder_revalidate_min` (default 5): re-hash last 2 day partitions; on change/gap rehydrate.
- `rest_weight_budget_per_min` (default 300): engine REST budget (book/funding/depth/price refresh).

## rest_ban.json
Path: `<data_dir>/rest_ban.json` (shared). Written by recorder or engine on 418/429. Engine blocks entries while banned (`rest_banned`). Paper exit price refresh is skipped during ban (limitation).

## Symbol-case migration (M3)
Dry-run default:
```bash
.venv/bin/python -m fta_data.migrate_symbol_case --data-dir ./data-recorder
```
Apply (removes old partitions only after re-ingest verification; refuses delete on case-insensitive FS alias):
```bash
.venv/bin/python -m fta_data.migrate_symbol_case --data-dir ./data-recorder --apply
```
