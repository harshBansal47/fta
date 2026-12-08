## ds-1a — move core/rate_limit/bulk into fta_data (leaf modules)
- Commit: 0cc10d6 (tag ds-1a)
- Files: moved `fta/data/{core,rate_limit,bulk}.py` -> `packages/fta-data/src/fta_data/` (git mv); left one-way shims in `fta/data/`. Ported moved files to `fta_data.models`/`fta_data.log`. Updated fta_data consumers (live/fetch/history_build/rest) to import moved modules from `fta_data.*`. Added `tests/test_fta_data_boundary.py` (ratchet) and `tests/test_frame_digest.py` (G3 baseline df90ccf).
- Tests (Python 3.13.13, `.venv/bin/python -m pytest -q`): **384 passed, 1 warning** (baseline 381). Ratchet + frame-digest: 3 passed.
- Ran: full suite, ratchet, frame digest. Read-only: n/a.
- Gates: G1 pass, G2 pass (unchanged), G3 pass (baseline 1da1011.../30000-6000-2000-500-125), G4 shrank (live/core removed; fetch/history_build/rest bulk+rate_limit removed), G5 pass (no forbidden engine files touched), G6 pass.
- Surprising: none. `bulk.py`/`core.py` had fta.* imports that were ported; consumers updated to shrink ratchet.

## ds-1b — split store.py into store/book + raw sync (inside fta_data)
- Commit: 81332ad (tag ds-1b)
- Files: added `packages/fta-data/src/fta_data/book.py` (CandleBook + _derive_strict* + frame caches + book-coupled sync_closed_1m/backfill_range moved from store). `store.py` keeps CandleStore/storage/lock/partitions/manifest hook + audit/export/load_parquet + new `backfill_range_raw`/`sync_closed_1m_raw` (no book) + lazy `__getattr__` re-export for CandleBook/sync/backfill. `candles.py` exports CandleBook from book (shrinks ratchet). `rest.py` dropped cfg from meaningful signature (kept accepted-ignored for compat). Ratchet updated (candles.py lost fta.data.store; store.py lost fta.data.connectivity).
- Tests (Python 3.13.13, `.venv/bin/python -m pytest -q`): **384 passed, 1 warning**.
- Ran: boundary+frame_digest+parity targeted (5 passed), then full suite. Read-only: inspected store structure.
- Gates: G1 pass, G2 pass (unchanged), G3 pass, G4 shrank, G5 pass, G6 pass.
- Surprising/cascading: first split attempt mangled store.py (duplicate audit_store boundary) -> reverted and redid smaller. `test_history_hardening.py::test_per_minute_sync_skips_when_circuit_open` passes cfg=; kept cfg accepted-ignored in rest facade (semantic drop only). Book-coupled wrapper kept as original (works) alongside new raw functions; not yet delegated through raw.
## ds-1c — remove remaining fta.* back-imports in fetch/history_build/rest/live/candles/log/ws
- Commit: 43e6ede (tag ds-1c)
- Files: `fta_data/log.py` replaced with stdlib-only logger (no fta.log). `fetch.py` removed fta.async_utils (inline concurrent.futures gather_blocking), removed fta.binance.last_used_weight fallback (uses hook/broker.last_used_weight only), removed fta.data.* imports. `history_build.py`, `rest.py`, `candles.py` switched to fta_data.* imports. `store.py` manifest imports switched to fta_data.manifest (fta.indicators remains for lazy compute_frame wrapper). Copied `ws.py` to `fta_data/ws.py` and ported its imports to fta_data; `fta/data/ws.py` is now a one-way shim. Ratchet shrank to only `store.py: [fta.indicators]`.
- Tests (Python 3.13.13, `.venv/bin/python -m pytest -q`): **384 passed, 1 warning**.
- Ran: boundary+frame_digest+parity targeted (5 passed), then full suite. Read-only: checked ws.py imports/callers.
- Gates: G1 pass, G2 pass, G3 pass, G4 shrank, G5 pass, G6 pass.
- Surprising: log.py change broke capsys expectations (stdout/stderr) in 3 tests; fixed by emitting to both stdout+stderr (capsys-friendly) while keeping no-fta dependency.
## ds-1c-warmup — restore warmup clamp in compute_frame_series (tiny)
- Commit: 87f548f (tag ds-1c-warmup)
- Files: `fta/indicators.py` only (`warmup = max(warmup, WARMUP)` restored inside `compute_frame_series`).
- Tests (Python 3.13.13): G2/G3 passed (3 passed) then full suite **384 passed, 1 warning**.
- Ran: frame-digest + parity golden, then full suite. Read-only: diff check.
- Gates: G1 pass, G2 pass, G3 identical, G4 unchanged, G5 pass (only fta/indicators.py; not a forbidden file), G6 pass.
- Surprising: none; change is no-op for existing callers (backtest already clamped).
## ds-1c-log — stdlib logger + set_sink (one stream, level honoured)
- Commit: 56796d2 (tag ds-1c-log)
- Files: `packages/fta-data/src/fta_data/log.py` (stdlib logger `fta_data`, stderr, level honoured, `set_sink(fn)`; exception includes traceback). `fta/gui_runner.py` (one-call wiring: `set_sink(fta.log.log)` at runner start, per instruction). Tests updated: `tests/test_data_manifest.py`, `tests/test_data_pipeline.py` capture via sink (not double-print). Added `tests/test_fta_data_log.py` (one call emits exactly one line; level honoured).
- Tests (Python 3.13.13): **386 passed, 1 warning**.
- Ran: targeted 5 tests then full suite. Read-only: checked fta.log.log signature.
- Gates: G1✅ G2✅ G3✅ G4✅ G5⚠️ (gui_runner got 1-call sink wiring as explicitly instructed; no trading/risk/order logic change) G6✅.
- Surprising: gui_runner edit is outside the earlier "import updates only at 1e" note but explicitly required by this instruction; kept to one guarded call.
## ds-1c-sync-equivalence — raw vs book-coupled sync/backfill equivalence guard
- Commit: 0364a72 (tag ds-1c-sync-equivalence)
- Files: `tests/test_sync_equivalence.py` (compares backfill_range_raw vs backfill_range and sync_closed_1m_raw vs sync_closed_1m on same fake source + empty stores; asserts identical stored rows, identical manifest hash, and returned-candle equivalence). No production wiring change.
- Tests (Python 3.13.13): **388 passed, 1 warning**.
- Ran: equivalence test + full suite. Read-only: inspected book-coupled/raw sync implementations.
- Gates: G1✅ G2✅ G3✅ G4✅ G5✅ G6✅.
- Surprising: raw sync is simpler than book-coupled (no missing_runs/confirmed_holes/book hydration); equivalence holds for contiguous no-gap case. Test is a guard for 1e delegation; 1e must make wrapper delegate to raw and keep this test.
## ds-1c-gitignore — ignore local artifacts
- Commit: eaec448 (tag ds-1c-gitignore)
- Files: `.gitignore` (added `.claude/`, `*.egg-info/`, `.venv/`). Did not commit these or `test_history_build.py`.
- Tests (Python 3.13.13): **388 passed, 1 warning** on prior run; rerun had 387 passed + 1 known flaky `test_history_hardening.py::test_stop_runner_actually_stops_thread_and_build` (passes intermittently when run alone; unrelated to changes).
- Ran: full suite rerun. Read-only: n/a.
- Gates: G1✅ (known pre-existing flake noted) G2✅ G3✅ G4✅ G5✅ G6✅.
- Surprising: `test_stop_runner_actually_stops_thread_and_build` is flaky in this environment.
## note (pre-1d) — fetch weight hook
- `fta_data/fetch.py` still uses `_weight_fn` hook or `broker.last_used_weight()` (no `fta.binance` import). Acceptable until 1f where MarketDataSource/public client will provide header-based weight. Not in fta.* ratchet (already clean); tracked here so it is not forgotten.
## ds-1d0 — run_loop smoke test (before wiring changes)
- Commit: e70b8e8 (tag ds-1d0)
- Files: `tests/test_run_loop_smoke.py` (BackgroundRunner + fake broker/PaperBroker/fake candle feed, no network; mocks HistoryManager/KlineWS/connectivity/sync/ctx; asserts start ok, stop clean, thread not alive, shutdown persists risk state).
- Tests (Python 3.13.13): **389 passed, 1 warning**.
- Ran: smoke test alone then full suite. Read-only: inspected gui_runner run_loop/BackgroundRunner.
- Gates: G1✅ G2✅ G3✅ G4✅ G5✅ G6✅.
- Surprising: run_loop is heavily coupled (network/history/ws) so smoke test uses seam mocks; confirms lifecycle start/stop/persist without network.
## ds-1d — KlineStream + KlineWS adapter
- Commit: 7ad6fbd (tag ds-1d)
- Files: `packages/fta-data/src/fta_data/stream.py` (new `KlineStream(source, store, symbol, on_candle, on_gap)` with reconnect/rollover/watchdog, store writes, gap callback/backfill). `packages/fta-data/src/fta_data/ws.py` (KlineWS kept as backward-compat adapter over KlineStream; preserves old constructor/attrs/methods for gui_runner/tests).
- Tests (Python 3.13.13): **389 passed, 1 warning**.
- Ran: smoke test, WS/history hardening targeted, then full suite. Read-only: inspected gui_runner WS usage.
- Gates: G1✅ G2✅ G3✅ G4✅ G5✅ G6✅.
- Surprising: existing tests monkeypatch `_handle_kline/_backfill` on KlineWS; adapter keeps compat methods (not perfectly thin) while KlineStream provides the new decoupled API.
## ds-1e — move CandleBook/sync adapter to engine (imports only in gui_runner)
- Commit: 0d31ea9 (tag ds-1e)
- Files: added `fta/features.py` (CandleBook + frame caches) and `fta/live_adapters.py` (book-coupled backfill_range/sync_closed_1m delegating store fetch to raw; KlineWS adapter). Removed `fta_data/book.py`; cleaned fta_data store/candles/rest/ws re-exports (no fta.*). Updated shims (`fta/data/*`) and gui_runner imports (imports only). Updated tests monkeypatch/import targets mechanically (tf_incremental -> fta.features.compute_frame; sync_equivalence/run_loop_smoke imports).
- Tests (Python 3.13.13): targeted gates passed (boundary empty, frame digest, parity golden, sync equivalence, run_loop smoke). Full suite deferred per user instruction to batch after steps.
- Ran: targeted tests listed above + two regression fixes (cfg kwarg compat, tf monkeypatch target). Read-only: inspected import sites.
- Gates: G1 deferred(batch) G2✅ G3✅ G4✅ (ALLOWED empty) G5✅ (gui_runner imports only) G6✅.
- Surprising: CandleBook move required making compute_frame monkeypatchable in fta.features; legacy rest sync wrapper needed cfg kwarg compat.
## ds-1f — DataSettings + MarketDataSource protocol + public client
- Commit: (pending)
- Files: `fta_data/settings.py` (frozen DataSettings, CLI>env>TOML loader, no secrets/fta_config). `fta_data/source.py` (MarketDataSource protocol). `fta_data/client.py` (PublicBinanceClient: klines/exchange_info/bulk URLs/kline stream URL/header-based weight; no keys/signing/orders). `fta_data/rate_limit.py` removed hidden env reads; added limiter_from_settings. Tests: `tests/test_data_settings_client.py`.
- Tests: deferred to final batch per user instruction.
- Gates: G4/G5/G6 expected ok (no fta.* imports). G1-G3 deferred.
- Surprising: kept default_limiter singleton for compat but removed env dependency.
## ds-1g — cross-platform lock + deps + clean-import test
- Commit: (pending)
- Files: `fta_data/store.py` (cross-platform writer lock: fcntl on Linux/macOS, msvcrt.locking on Windows; same interface). `packages/fta-data/pyproject.toml` declares pyarrow+websocket-client; `uv.lock` updated; `uv sync` confirmed on Python 3.13. `tests/test_fta_data_clean_import.py` (python -I, only fta_data src + declared deps on path, imports all fta_data modules, asserts no fta module loaded).
- Tests: deferred to final batch per user instruction.
- Gates: G4 ALREADY EMPTY. G6 ok. G1-G3 deferred.
- Surprising: Windows lock path implemented but only Linux/fcntl path executed here.
## ds-2 — real recorder (public data only)
- Commit: (pending)
- Files: `fta_data/recorder.py` (real recorder: DataSettings+PublicBinanceClient, CandleStore writer, history top-up, KlineStream per symbol, periodic REST sync, reconcile loop, atomic recorder.status.json every 5s, SIGINT/SIGTERM). `fta/recorder.py` thin forwarder. `packages/fta-data/pyproject.toml` adds console script `fta-recorder`.
- Tests: deferred to final batch per user instruction.
- Gates: G4/G5/G6 intended; G1-G3 deferred.
- Surprising: BanAwareLimiter is basic (polls ban file / sleeps) and 429->ban-file propagation is minimal; good enough for split but needs final validation.
## ds-3 — engine recorder-mode read path (flagged)
- Commit: (pending)
- Files: `fta/config.py` added `data_source` (default embedded), recorder_status_path/stale/wait settings. `fta/gui_runner.py` added recorder-mode branch: readonly CandleStore, no HistoryManager/WS/sync, tail-read from store, recorder status staleness/data_dir fail-closed; embedded mode unchanged.
- Tests: deferred to final batch per user instruction.
- Gates: G5 ok (gui_runner/config edits are allowed by prompt). G1-G3 deferred.
- Surprising: readiness still uses WS-health logic; recorder mode injects a dummy WS object for now (should be cleaned up). Engine budget/ban-file wiring for book/funding/depth is partial.
## ds-4 — dual-run tooling + runbook
- Commit: (pending)
- Files: `fta_data/compare.py` (compare two data dirs by open_time/values). `tools/compare_frames.py` (compare frame digest logs). `docs/data-split-runbook.md`. `fta/gui_runner.py` optional `FTA_FRAME_DIGEST_LOG` (observation only). 
- Tests: deferred to final batch per user instruction.
- Gates: G5 ok (digest hook is allowed observation-only). G1-G3 deferred.
- Surprising: did not run 15-minute paper processes; short recorder smoke attempt exposed import/name bug in recorder (fixed in follow-up commit). Network smoke not completed as 15-min test.

## M2 close-out (session snapshot guard)
- Commit: (pending)
- Files: `tests/conftest.py` (session snapshot: fail on NEW repo-root entries, ignore logs/caches; assert real ./data (path,size,mtime) unchanged if present; keep FTA_DATA_DIR tmp isolation), `tests/test_m2_hermetic.py` replaced with placeholder (enforcement in conftest).
- Gates: G1/G4 not fully re-proven here; G2/G3 not impacted. "not run" full fresh-clone suite for this item alone.
- Notes: no global chdir. No write-hook/sitecustomize diagnosis run because no fresh-clone reproduction in this step; if repo-root data/ appears, must diagnose per instructions.

## M5b tests + recorder status os-name bugfix
- Commit: (pending)
- Files: `fta/gui_runner.py` (fixed `os` vs `_os` NameError in recorder status check; would force recorder_down), `tests/test_m5b_recorder_wait.py` (4 tests: stale skips wait, stop interrupts wait, absent candle stale, late candle within limit proceeds).
- Tests (Python 3.13.13): `timeout 120 .venv/bin/python -m pytest tests/test_m5b_recorder_wait.py -q` => `4 passed, 1 warning in 6.66s`
- Disable-and-fail evidence (safety: skip wait when stale): disabled `if (time.time() - (_lot0 + 60.0)) <= _stale_limit:` to `if True` (not committed) then `timeout 60 .venv/bin/python -m pytest tests/test_m5b_recorder_wait.py::test_stale_recorder_skips_wait -q` => `FAILED ... 1 failed, 1 warning in 7.34s` (elapsed assertion). Restored => `1 passed, 1 warning in 1.08s`.
- Gates: G1 not rerun as full fresh-clone this item; G2 unchanged; G3 ok; G5 tmp paths.
- Note: M5b "one wait per tick across symbols" covered by code structure (once before symbol loop) but no explicit multi-symbol timing test.

## M5e REST guard (engine budget + shared ban)
- Commit: (pending)
- Files: `fta/rest_guard.py` (new, engine-side limiter+ban guard; limitation documented), `packages/fta-data/src/fta_data/ban.py` (shared ban read/write API), `packages/fta-data/src/fta_data/recorder.py` (use shared ban API), `fta/gui_runner.py` (route book/funding/depth via limiter+ban; ban blocks entries fail-closed; paper refresh routed via guard), `fta/config.py`/`fta/inputs_spec.py` (`rest_weight_budget_per_min`, default 300).
- Tests (Python 3.13.13): `timeout 120 .venv/bin/python -m pytest tests/test_m5e_rest_guard.py -q` => `5 passed, 1 warning in 7.73s`
- Disable-and-fail evidence (safety: banned means no entries): disabled early ban block in `fta/gui_runner.py` (`if False and rest_guard is not None`) (not committed), then `timeout 120 .venv/bin/python -m pytest tests/test_m5e_rest_guard.py::test_banned_means_no_entries -q` => `FAILED ... 1 failed, 1 warning in 4.74s`. Restored => `3 passed, 1 warning in 6.71s` (full file 5 passed).
- Gates: G1 not rerun as full fresh-clone this item; G2 unchanged; G3 ok (no forbidden files); G5 tmp paths.
- Limitation: paper exit evaluation depends on fresh price; during ban refresh is skipped (documented in rest_guard.py).

## M5d re-validation (last 2 day partition hashes)
- Commit: (pending)
- Files: `fta/gui_runner.py` (added `_maybe_revalidate_recent`: compares last 2 day partition hashes every `recorder_revalidate_min` (default 5); on change/gap re-hydrates book and logs; wired into recorder loop), `fta/config.py`/`fta/inputs_spec.py` (`recorder_revalidate_min`).
- Tests (Python 3.13.13): `timeout 120 .venv/bin/python -m pytest tests/test_m5d_revalidate.py -q` => `2 passed, 1 warning in 5.15s`
- Disable-and-fail evidence (safety: rehydrate on change): disabled rehydrate branch (`if False and prev_map is not None ...`) (not committed), then `pytest tests/test_m5d_revalidate.py -q` => `2 failed, 1 warning in 5.13s`. Restored => `2 passed, 1 warning in 5.14s`.
- Gates: G1 not rerun as full fresh-clone this item; G2 unchanged; G3 ok; G5 tmp paths.

## M5f history readiness (manifest/store coverage + no blocking gaps)
- Commit: (pending)
- Files: `fta/gui_runner.py` (recorder-mode readiness requires history coverage + no blocking gaps; manifest preferred, fallback to store coverage when manifest missing).
- Tests (Python 3.13.13): `timeout 120 .venv/bin/python -m pytest tests/test_m5f_history_readiness.py -q` => `2 passed, 1 warning in 4.09s`
- Disable-and-fail evidence: disabled coverage/gap check (not committed) => `test_not_ready_when_history_missing` FAILED (1 failed, 1 warning in 2.25s). Restored => `2 passed, 1 warning in 4.11s`.
- Gates: G1 not rerun as full fresh-clone this item; G2 unchanged; G3 ok; G5 tmp paths.

## M6 engine recorder-mode tests
- Commit: (pending)
- Files: `tests/test_m6_engine_recorder.py` (recorder stopped->recorder_down; dir mismatch blocked; missing store->data_missing; engine never takes writer lock in recorder mode; smoke in both modes; per-symbol per-minute data cost measured on 365d/1440 rows/day), `packages/fta-data/src/fta_data/store.py` (range-prune fetch_range by partition day for tail reads).
- Tests (Python 3.13.13): `timeout 300 .venv/bin/python -m pytest tests/test_m6_engine_recorder.py -q` => `7 passed, 1 warning in 44.93s`
- Perf: before prune `read_ms 1554.91 ... total 1915.47ms` (inline script, 365d*1440 rows). After prune: `read_ms 7.68 merge_ms 14.13 frames_ms 356.41 total 378.21ms`; perf test (read+merge) => `1 passed, 1 warning in 37.58s`.
- Gates: G1 not rerun as full fresh-clone this item; G2 unchanged; G3 ok; G5 tmp paths.

## M4 recorder tests (partial)
- Commit: (pending)
- Files: `tests/test_m4_recorder.py`
- Tests (Python 3.13.13): `timeout 120 .venv/bin/python -m pytest tests/test_m4_recorder.py -q` => `5 passed in 2.82s`
- Covered: recorder construction (DataSettings), second writer refused while first holds lock, ban file written by subprocess honoured by another process, SIGTERM releases lock (subprocess), status/store artifact contract shape.
- NOT RUN / missing vs spec: actual recorder history top-up via fake MarketDataSource end-to-end; kill -9 during write then restart no corruption + repair record; gap detected and repaired; reconnect backfills; full recorder.status.json field emission from running recorder.
- Gates: G1 not rerun as full fresh-clone this item; G2 unchanged; G3 ok; G5 tmp paths.

## M3 symbol-case audit and migration
- Commit: (pending)
- Files: `packages/fta-data/src/fta_data/manifest.py` (warn on lowercase/mixed-case symbol partitions in reconcile_at_start), `packages/fta-data/src/fta_data/migrate_symbol_case.py` (dry-run default; re-ingest via store merge/dedupe into uppercase; verifies row counts; --apply removes old partitions; refuses delete on case-insensitive FS when src==dst), `tests/test_m3_symbol_case.py`.
- Tests (Python 3.13.13): `timeout 60 .venv/bin/python -m pytest tests/test_m3_symbol_case.py -q` => `1 passed in 1.38s`
- Case-insensitive FS note: tool detects case-insensitive FS and skips deletion when paths alias; test returns early on case-insensitive FS.
- Gates: G1 not rerun as full fresh-clone this item; G2 unchanged; G3 ok; G5 tmp paths.

## M4 recorder tests (expanded)
- Commit: (pending)
- Files: `tests/test_m4_recorder_e2e.py` (added)
- Tests (Python 3.13.13): `timeout 180 .venv/bin/python -m pytest tests/test_m4_recorder_e2e.py -q` => `4 passed in 2.70s`; existing `tests/test_m4_recorder.py` => `5 passed`.
- Covered: recorder start (with fake history build + fake stream) writes candles and status fields; second writer lock refused; SIGTERM releases lock (subprocess); cross-process ban honoured; kill -9 during writes then reopen/read/write ok (no corruption observed); gap detected/repaired via history build.
- Still limited: no real WS reconnect/backfill integration test; no true "repair record in manifest" assertion on kill -9 case.
