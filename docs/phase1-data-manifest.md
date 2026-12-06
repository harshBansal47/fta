# Phase 1 / 1.1 / 1.2 — Data manifest (observation only)

Scope: raw 1m candles dataset manifest + verification. No trading/risk/strategy/execution changes.

- `dataset_version=fta-candle-1m-raw-v1`, `writer_version=fta/0.1.0`.
- Manifest per `symbol+interval` (`candles/symbol=.../interval=.../manifest.json`), atomic (tmp+fsync+os.replace, dir fsync). Written after data it describes.
- Hash: canonical fixed-width binary (int64/float64/bool, length-prefixed UTF-8), rows sorted by logical key; logical fields include `is_filled` and exclude `ingested_at`/`source`; never Parquet bytes / float strings. Per-partition sha256 cached; rolled `content_hash` = sha256 over sorted `(partition_relpath, partition_hash)`.
- Cheap write path: `update_partition_in_manifest` hashes only the changed partition and recomputes rollup from cached hashes (no walk/stat-all, no gaps/conflicts query).
- Read path: `ReadOnlyReader.read_table(start_ms,end_ms)` maps range to overlapping partitions BEFORE read/verify (uses manifest bounds), reads each partition once, hashes the in-memory table, returns the same table; global rollup verified only when the whole set is requested. `read()` is thin convenience. Retries once on `ManifestStale` or `ManifestMismatch` (re-reads manifest) then raises.
- Errors: `ManifestMismatch` = hash differs for same row range / missing manifest or partition / corruption (fail closed, no silent fallback). `ManifestStale` = data has more/newer rows than manifest (retryable; e.g. crash window).
- No silent re-bless: runner-start reconcile compares partitions vs existing manifest; on diff logs WARN (partition, old/new hash, row_count before/after), appends bounded `repair_log`, writes `Memory.note`, sets `dataset_repaired`. Gaps/conflicts refreshed at runner start / explicit `write_manifest()` only; `gaps_as_of_ms` records when gaps/conflicts were computed (start-of-run/explicit-refresh value; no periodic timer claimed/implemented).
- Validation: reject NULL in o/h/l/c/v; reject NaN/inf in any float; no NULL->0.0 coercion; normalize -0.0 to 0.0.
- `known_gaps` failure reported as `known_gaps_error` (never inside `known_gaps`).
- Provenance failure: ERROR log + `dataset_unpinned` runner status; never stops runner.
- Not done (later phases): OS-level single-writer lock / cross-process read-only enforcement on candles; separate 24/7 recorder process; data/order boundary cleanup; live/backtest feature consolidation.
