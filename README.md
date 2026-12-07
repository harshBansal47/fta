# fta – Futures Trading Agent (core)

Implements the safety-critical core of **Futures Trading Agent Design Document v2**
(Binance USDⓈ-M perpetual futures only, **human-set leverage 5x-100x, isolated/cross margin, one-way**, market:
Binance USDⓈ-M; stoploss = max tolerated loss, exchange-side mark-price stop with
every entry, agent can only tighten; agent cannot bypass risk; risk + execution
are fixed human-written tested code; agent-written code sandboxed, never
order/sizing/risk; hard daily API budget vs realized PnL; etc.).

**Not financial advice.** This is engineering/risk scaffolding. Read §13 open
questions before any live trading.

Run tests:
```
pip install pytest PyYAML && pytest -q
```
(or use `uv`). **283 tests.**

## What this package provides (maps to design doc)

| Module | Design-doc |
| --- | --- |
| `fta.config` | ONE versioned config file; `Config`, `SymbolInfo`; `TIMEFRAMES`; JSON `from_file/save`; fee/maintenance/leverage-bracket/filter defaults (**verify live**); UI semantics (§3); testnet toggle; agent/risk/cost knobs; kill switch. |
| `fta.indicators` | `Candle`; `compute_frame`; **EMA20/50, MACD(12,26,9) line+signal+hist, RSI14, ADX14, ATR14, rel-volume vs 20-bar, session VWAP**; warmup ~100; **closed-candle** values for signals; (§4). |
| `fta.data` | Data service: `resample` all **1w,1d,4h,1h,30m,15m,5m,1m** from 1m base; **higher-TF final only after close**; **closed vs live**; **gap detect + backfill**; merge; warmup; historical loader (bulk `data.binance.vision` + REST gap, rate-limit note); **WS auto-reconnect + gap backfill + entries-blocked** skeleton; ~1yr 1m (~525k rows/coin) note (§4). |
| `fta.rules` | Cheap deterministic engine on **every closed 1m candle** (§5): execution loop; **hard gates** (fresh data/no gaps/WS, spread<max, **book depth**, funding-before vs side, symbol cooldown, risk-state, **volatility sanity**); **regime** (4h+1h EMA20/50, **ADX(1h)≥~22**, short mirror, **1d/1w context lowers score not blocks**); **Setup A trend pullback** (15m **or** 5m pullback toward EMA20/50, RSI14 pullback + turn, 1m close>prev-high/<prev-low, **MACD hist turned-positive-or-rising**, **relvol≥1.2**, short mirror); **cost & edge filter** (round-trip = entry+exit fee + spread + slippage + expected funding; **expected move ≥ ~3×**; **RR ≥ ~1.5 after costs**); **variable stop ~1.5×ATR(5m)** beyond swing, **reject not widen**; **score + threshold**; **rules-only mode**; all thresholds in config. |
| `fta.risk` | FIXED risk manager, **final veto on every decision from rule engine AND agent** (§7): **risk/trade 0.5–1%**; **max stop = min(UI, 40% liquidation) reject not clamp**; **configured leverage/margin mode**; **liquidation estimate**; **exchange filters + leverage-bracket + min-notional + lot/tick**; **conservative tick rounding**; **margin ≤ UI cap, total margin buffer, never exceed total capital**; **max concurrent 2–3**; **same-direction correlated = one bet**; **daily loss 2–3% → kill switch**; **consecutive-loss cooldown**; **max total margin**; **confirmed stop required**; **unique idempotent client ids**; **API-key safety notes**; **`RiskManager`**; **`recheck_stop`** after agent. |
| `fta.decision` | Agent response schema (§5.11): `action∈{enter,skip,hold,tighten_stop,exit}`; `side,confidence,reason,stop_price,target_price,notes_for_log`; **JSON only; anything outside schema rejected, never clamped**; enter only **inside proposal**; **stop only tighter**; **no size/leverage override**; **no target change**. |
| `fta.monitor` | Position monitoring rules WITHOUT LLM (§5.8): exchange stop safety net; **breakeven+fees after +1R**; **ATR trailing, only tightening**; **time stop N min**; **invalidation: 5m closed-candle break through EMA50 against trade WITH momentum**; **emergency exits** (stale data, WS down, daily loss, kill switch; not agent); only ambiguous escalated. |
| `fta.execution` | Execution service (§8): **no entry complete until exchange stop confirmed**; **stop-market MARK_PRICE reduce-only/close-position**; **take-profit confirm**; **if stop can't be placed, close at once + log**; **partial-fill** cancel-rest + protect actual; **limit/marketable-limit preferred, market only if spread passed**; **retry SAME client id**; **backoff on 429**; **reject stale data**; **`update_stop` tighten**; **flatten**; **startup reconciliation** (positions+orders+balances; rebuild; **orphaned→stop**; **mismatch→halt+alert**); **configured margin mode/leverage verify**; **one-way**; **crash safety**; **orphan handling**. |
| `fta.agent` | Agent layer (§5.9,5.10,6,10): called ONLY on events (candidate / open-position event / heartbeat every few min / daily review); **never fixed per-minute**; **never when no candidate & no position**; **compact packet** (symbol,side,ts,last-closed-1m,current, per-TF EMA20/50 MACD RSI ADX ATR relvol VWAP + prev 2–3, regime, gates, proposed entry/stop/target/size/RR/cost, funding+time, spread, depth, open positions, today PnL, skill version+notes); **stateless; reproducible; logged** (ts, packet-hash, output, skill version); **tiered models**; **schema validation**; **`BudgetGuard`** (hard daily API budget separate from profits; per-day cap; **rules-only or pause**; track token cost; **cost-vs-realized-PnL**; **profit-linked** fraction w/ floor+ceiling; **starter budget**; **negative→floor+cheaper+rules-only**; **minimum-capital** note); **advisory mode**; **API down→no new entry; positions rely on exchange stop + rule exits**. |
| `fta.memory` | Memory & logs (§9): **timestamped Markdown notes**; **SQLite** (every trade incl entry/exit/fees/funding/slippage/reason/skill-version/stop-path; every LLM call tokens+cost; every risk veto); perf from SQLite not notes. |
| `fta.sandbox` | Agent-written code sandbox (§9): analysis/helpers only; **no order/sizing/risk**; **no API keys**; **unit tests + dry run**; **human approval**; scrubbed env; no live wiring. |
| `fta.backtest` | Backtester + walk-forward (§5.12,§12): realistic **fees+spread+slippage+funding**; **mark-price stops**; **configured-leverage liquidation**; **win rate, avg win/loss, expectancy after costs, max drawdown, longest losing streak, candidates/day**; **walk-forward unseen**; **gate positive after-cost expectancy**; same engine as live. |
| `fta.binance` | **Binance USDⓈ-M adapter** implementing `Broker` (§4,§8): **keys from env (never hardcoded/agent)**; **trade-only, no withdrawals, IP-whitelist note**; **testnet default**; **exchangeInfo filters + leverageBracket + maintenance + funding + bookTicker + depth + klines REST**; **validate symbol + configured leverage at size**; **margin mode + leverage + one-way verify**; **conditional orders via ALGO ORDER service** `POST /fapi/v1/algoOrder algoType=CONDITIONAL` (old `/fapi/v1/order` rejects -4120); **MARK_PRICE STOP_MARKET reduce-only close-position**; **TP**; stop **confirmed by querying algo order** (`GET /fapi/v1/algoOrder`, not regular); **`GET /fapi/v1/openAlgoOrders` + `/fapi/v1/allAlgoOrders`**; **`DELETE /fapi/v1/algoOrder` + **`DELETE /fapi/v1/algoOpenOrders`** (cancel-all-algo; **symbol required**; not `/allOpenAlgoOrders`)**; **replace-stop new-before-cancel no gap**; **`ALGO_UPDATE` user-data + field-rename normalization**; **cancel**; **flatten**; **reconciliation data**; **429/backoff handled by execution**; injectable transport. |
| `fta.app` | Wiring + startup safety (§4,§10,§11,§12): one-way data flow; startup reconcile; verify configured margin mode/leverage; validate symbols; **minimum-capital** (min notional at stop size + survivable daily-loss + agent cost vs edge → **rules-only if agent too expensive**); key safety; kill switch; **daily-loss action** (block vs flatten); advisory. |
| `fta.ui` | UI inputs/interpretation (§3): coins validated; total capital never exceeded; **amount per trade = margin; notional=margin×leverage shown**; **stoploss = max tolerated loss price%; margin-loss = %×leverage shown**; internal stop variable inside cap, agent only tightens; extras (max positions, daily loss, daily API budget, testnet/live); **kill switch**; **cost-vs-PnL panel**; **safe defaults**. |
| `fta.gui` | HTTP/UI receptor for the online GUI: FastAPI app factory + focused endpoint groups (`runner`, `inputs`, `secrets`, `display`, `manage`); delegates background execution to `fta.gui_runner.BackgroundRunner`; offline returns read-only API; HTML pages served from `dashboard.html`/`inputs.html`. |

## Architecture invariants (must not be violated)

1. Data flows one way: data → rule engine → agent → risk manager → execution. Risk + execution never take instructions except via validated schema. Risk has final veto.
2. Risk + execution + sizing are **fixed, human-written, tested**; agent cannot modify; agent output cannot enlarge size / widen stop / change leverage / change target; anything outside schema rejected.
3. **No entry is complete until exchange-side mark-price reduce-only stop confirmed; a position without a confirmed stop is closed immediately.**
4. Leverage is human-set 5x-100x and margin mode isolated/cross (one-way remains fixed). **Max stop = min(UI stoploss, 40% to liquidation); reject not clamp.** Size = risk% / stop-frac; margin ≤ UI cap; notional satisfies exchange min + leverage brackets; **refuse coins that can't do the configured leverage at planned size**. Cross margin risks the whole wallet; the liquidation estimate stays conservative.
5. Daily loss limit + kill switch mandatory. Daily loss → disable entries (and flatten/protect per setting).
6. **LLM called only on events; per-day cap; rules-only/pause fallback; advisory mode; API down → no new entry; agent can never leave a position unmanaged.**
7. **No fabricated exchange numbers.** Fees/maintenance/brackets/filters read live; defaults are placeholders to VERIFY.
8. **API keys trade-only, no withdrawals, IP-whitelist, env-only, never reach agent, never in logs.**

## Build order (design doc §12) — never skip a gate

1. **Data pipeline + backtester** (`fta.data`, `fta.backtest`) — fees, slippage, funding, mark-price stops, configured-leverage liquidation.
2. **Cheap engine** backtested + tuned walk-forward; **gate: positive after-cost expectancy on unseen data.**
3. **Execution + risk on TESTNET**, rule-engine only; **gate: weeks with no order-protection failures + clean reconciliation after forced restarts.**
4. **Agent in ADVISORY mode** (logs, doesn't trade; compared on same candidates); **gate: improves expectancy after its own API cost or stays off.**
5. **Tiny live capital**, tightest limits; increase gradually only after sustained results.

A robust rules-only bot beats an untested agent bot.

## Binance keys (provided later)

Set **trade-only** (no withdrawal) keys, IP-whitelisted, via environment — never in code/config/notes/logs, never exposed to agent-written code:
```
export BINANCE_API_KEY=...      # trade permission ONLY
export BINANCE_API_SECRET=...
```
`Config.testnet=True` (default) targets `testnet.binancefuture.com`. Switch to **LIVE** via the single
dashboard/Inputs environment toggle (`POST /api/environment` → `sync_app` swaps REST/WS endpoints + credentials);
no go-live gate machinery remains. Use `BinanceBroker`, call `set_position_mode_one_way()` + `set_isolated_leverage`, `validate_symbol(...)`, read `symbol_info`/`leverage_brackets`, and `ExecutionService.reconcile(...)` BEFORE any action.

## Verify exchange numbers before building/live (design doc intro + §7)

This build could not reach Binance docs in-sandbox and no live keys exist here. The
**following are placeholders to VERIFY against Binance's CURRENT docs** (fees
page + `exchangeInfo` + `/fapi/v1/leverageBracket` + funding info) and via
**testnet**, per symbol and current bracket; do not trust these numbers:

- **Fees:** `taker_fee=0.0005`, `maker_fee=0.0002` (VIP0 USDT-M; your tier may differ).
- **Maintenance margin:** `maint_margin_rate=0.005` (real per-symbol per-tier; tier-1 majors ~0.4%).
- **Leverage brackets:** per symbol; configured leverage may not be supported / notional caps per tier; refuse if unsupported at size.
- **Filters:** `min_notional=5`, `lot_step=0.001`, `tick_size=0.01` (real per symbol via exchangeInfo).
- **Funding:** interval per symbol (default 8h); `funding_block_*`.
- **Liquidation** formula here is a conservative approximation; real Binance uses per-tier maintenance + fees.

## Known design-doc tension (faithful, tune by backtest)

§5.5 uses **1.5×ATR stop**; §5.6 target ~**1.5–2×ATR**; §5.6/5.7 require **RR ≥ ~1.5 after costs**.
2.0/1.5 ≈ 1.33 < 1.5, so on tight, low-cost data many candidates are **rejected (`rr_too_low`)** unless the
stop is tighter (swing) or target wider or costs lower. This is **faithful rejection**, not a bug; §5.5 says
"starting point, to be tuned by backtest". Use `fta.backtest.walk_forward` to tune `atr_stop_mult` /
`atr_target_mult` / `min_rr` / `cost_multiple` on unseen data before applying; **the agent cannot edit live config**.

## NOT included (scaffolded, honestly)

- No **desktop UI**; `fta.ui` provides pure input/preview/validation helpers + contracts.
- No **live LLM calls**; `fta.agent` takes an injected `agent.review(packet)->dict`; budget/schema/logging/fallback are implemented; provide LLM key separately.
- **Live WebSocket transport** implemented (`fta.data` `KlineWS` + `ReconnectingStream`); on reconnect the runner **reconciles / backfills gaps** before merging newly closed candles (REST authoritative for closed candles). `fta.binance` exposes REST klines and the WS stream.
- Binance adapter **not verified against live Binance** (no network/keys here); transport injectable for tests.
- No `data.binance.vision` network download; `HistoricalLoader` reads local bulk + injected REST.
- **Skills** versioning/rollback + guardrails implemented; actual LLM skill-file generation in daily review is a hook, not auto-applied (numeric changes need backtest; human approval).
- Still **not financial advice**; verify everything; testnet first; tiny capital; never skip risk checks.


## Appended requirement: Skills are the core + safety envelope

This system is **not** a conventional fixed-rule bot. Its core is a set of **versioned, written, refinable
Playbooks called SKILLS**. The agent reads the situation, **picks which skill applies**, and operates inside
it; it cannot force a trade past risk. **Non-negotiable fixed layer** (human-written, tested, agent can never
modify/import/bypass): risk limits, sizing, stop-widening ban, leverage/margin, execution, kill switch,
budgets, config. **Anything outside a schema is rejected.** `reduce_size_factor` can only reduce size (0..1);
final size always computed by risk manager.

**Item 1 — reward-to-risk consistency.** Defaults now consistent: `stop_atr_mult=1.2`, `target_atr_mult=2.5`,
`min_rr=1.5`, `cost_move_atr_mult=2.0`. `Config.validate_consistency()` **refuses to start** if
`target_atr_mult < min_rr*stop_atr_mult` or `< cost_move_atr_mult`, etc. Original inconsistent
(1.5/2.0/1.5) rejected at load. A test proves default produces ≥1 passing candidate on synthetic trending;
a deliberately inconsistent config is rejected with a clear error. (Note original design-doc v2 said 1.5×ATR
stop; appended item 1 explicitly asks to change it.) **Costs still eat reward:risk**; this removes the pure
math contradiction, not real-world profitability — validate by `fta.backtest.walk_forward`.

### `fta.skills` package
- `schema.py` strict `Skill`: `id, version(int monotonic), parent_version, status(candidate|shadow|active|retired),
  created_at, author(human|agent), applies_when, playbook, parameters, guidance(capped data-only), metrics(code-filled),
  changelog, timeframe, content_hash`. **Closed DSL** `applies_when` ops `{==,!=,>,>=,<,<=,in,not_in,between,is_true,is_false}`;
  **no free-form code, no eval**. **Closed action set** `{propose_entry,skip,require_higher_score,reduce_size_factor(0..1),
  prefer_limit_entry,tighten_trail,exit_early}`. `parameters` bounded by `Config.skill_bounds` (agent can't edit bounds);
  **no fixed-layer fields**. `SkillPatch` strict JSON; unknown keys rejected; no code.
- `dsl.py` evaluator (data only).
- `registry.py` `SkillRegistry`: validate at startup, **refuse invalid active**; **immutable versions**; **content-hash**;
  **one active per id**; `candidate/shadow/active/retired`; **one-call rollback** (restores exact hash); per-version stats;
  seed starters `trend_pullback`, `trend_breakout`(disabled), `stand_aside`; `skills/<id>/vN.md`. 
- `selector.py` `shortlist` (matching active), `select_skill` (agent picks FROM shortlist; **unknown rejected**;
  **no match → no agent call + no trade**; `stand_aside` fallback); `apply_skill_params` (bounded, fixed untouched,
  **re-validate consistency**); `skill_size_factor` (reduce-only).
- `review.py` **daily review only**: compact input; strict `SkillPatch`; **gates**: ≥30 samples (agent can't lower);
  bounds; **walk-forward backtest on unseen w/ live engine** after-cost expectancy ≥ current + positive; drawdown/streak
  no worse; changelog; **shadow** (advisory, no orders); **promote** human-confirm OR `automatic_skill_promotion`;
  **1 promotion/skill/day**; **auto-rollback** (last-N expectancy < floor or loss-streak); budget; injection hygiene.
- `fta.situation` `Situation` vector + deterministic tags; `fta.decision` `skill_id` (shortlist) + fixed-layer reject.

### `fta.llm`, `fta.data_live`, `fta.runner`, `fta.alerts`, `fta.ui_server`, `fta.sandbox`
- `fta.llm.LLMClient` Anthropic adapter (JSON-only, strict, timeout→no-new-entry, retry+backoff, **prompt caching**,
  token+cost→SQLite, model from config cheap-routine + strong-daily, **API key env only**, injectable, **not verified live**).
- `fta.data_live` WS klines+mark-price **auto-reconnect**, gap detect, **REST backfill**, entries-blocked-until-consistent;
  **data.binance.vision bulk downloader + CHECKSUM**; REST gap; rate-limit note.
- `fta.runner.Runner` event loop; modes **backtest/rules_only/advisory/agent** (agent participation only; environment is separate);
  **risk + exchange-side stop never skipped**; **rule-driven monitoring**; agent only ambiguous; **hold/tighten_stop/exit**;
  stops only tighten; budget + rules-only; `GoLiveGates`; **human enables each stage; code never advances**;
  skill id+version recorded.
- `fta.alerts` reconciliation mismatch, stop-placement failure, daily-loss, kill switch, data gap, skill auto-rollback.
- `fta.ui_server` FastAPI scaffold (setup, positions/PnL, cost-vs-PnL, skill panel, decision log, kill switch; **not verified**).
- `fta.sandbox` agent-written code (scrubbed env/no keys, no risk/execution/binance, no live wiring, human approval).

## Go-live gates (appended req 9) — never skip; human enables each; code never advances itself
1. tests green + **positive after-cost expectancy on unseen** for starter skills (`walk_forward`).
2. several weeks **testnet rules-only**, incl **forced restarts**, no unprotected positions, clean reconciliation.
3. **agent advisory**: improves after-cost expectancy over rules-only baseline after counting own API cost, else agent OFF.
4. **tiny live** + tightest limits; increase only after sustained results. `fta.runner.GoLiveGates`.

## GUI runner data readiness
The online GUI runner first builds a rolling 365-day closed 1m history. It downloads completed monthly (and recent
daily) bulk files from Binance Vision, checks available checksums, and fills residual or missing ranges with chunked
REST requests of at most 1,000 candles. It reconciles the latest candles against REST before relying on the 1m
kline WebSocket; the WebSocket ignores the still-forming candle and backfills gaps before merging later closed
candles. The runner does not call `Runner.tick` until the full-year history has no missing or forward-filled
candles, the current contiguous window is healthy and fresh, 1m/5m/15m/1h/4h/1w frames are available, and the
WebSocket is connected with a recent message. A failed bulk file triggers REST repair for the entire missing run,
not just small gaps. If REST cannot supply a missing candle, status remains blocked and the gap is reported.

### One trading path for testnet and live
The TESTNET/LIVE switch on the dashboard is the single environment switch. It changes the REST/WS endpoints and selects
the matching saved credentials (`BINANCE_TESTNET_API_KEY`/`_SECRET` vs `BINANCE_LIVE_API_KEY`/`_SECRET`,
stored in the local gitignored `fta_secrets.json`; the legacy `BINANCE_API_KEY`/`_SECRET` pair remains a
fallback for either mode). The Inputs page shows only TWO write-only credential inputs: they are testnet
key/secret when testnet is ON and live key/secret when it is OFF, and saving the form writes them to that
same local secrets file — never to `fta_config.json`, responses, or logs. Market data uses **one shared store** (`candles.db`) for both environments, since
testnet and live prices are assumed equivalent. Runner mode and advisory/agent behaviour are identical in
both environments (`agent_enabled` / `agent_advisory_mode` in Inputs decide how the agent participates), so
only endpoint, credentials, and fake-vs-real money differ.

**Paper trading (dashboard toggle, available in LIVE):** `paper_trading` swaps the broker for
`fta.paper.PaperBroker`. It still uses the same public live market data (klines, book ticker, funding,
depth) and the full rules/risk/skills/agent path, but entries, stops, targets and closes are simulated in
memory and **no signed order is ever sent to Binance**. Simulated stop/target hits are closed through the
normal `Runner._close` path, so results land in the same SQLite trade log for later analysis. This lets you
validate the system without funded/depositable live credentials; it is not exchange-verified execution.

The 100-candle 4h warmup still needs 25,440 recent 1m candles (about 17.7 days). The runner keeps that bounded
window in memory and derives 5m/15m/30m/1h/4h frames from it; 1d/1w bars are built from the persisted year of 1m
history, so a year of minute candles is not retained in memory. Weekly frames require 50 complete weekly bars
(45-bar frame warmup plus the 5-bar indicator margin, enough to define EMA50); one year of complete data supplies
at least that many. Higher-timeframe OHLCV and indicator `Frame` values are computed on demand and are not
persisted. `/api/runner/status` and the Dashboard show history target/coverage, current 1m count, available frames,
REST repair counts, the latest candle age, and WS readiness. Live Binance verification still requires valid account
permissions and IP configuration; do not treat mocked tests or a green history status as exchange verification.

## Commands
```
pytest -q                                  # 283 tests
python -m fta.backtest ...                 # see tests; fta.backtest.run_backtest / walk_forward
# modes via fta.runner.Runner(mode=...)    # backtest | rules_only | advisory | agent
# skills: fta.skills.SkillRegistry(root).load()/seed_starters(); daily_review...
```


## Binance USDⓈ-M Algo Order service corrections (appended)
1. **Cancel-all algo orders = `DELETE /fapi/v1/algoOpenOrders` (symbol REQUIRED)**, not `/allOpenAlgoOrders`. `cancel_all_algo_orders(symbol)`.
2. **flatten closes the position FIRST (market reduce-only) even if cancels fail; cancels leftovers AFTER; then cancels all algo.**
3. **`workingType=MARK_PRICE` always sent explicitly** (Binance default `CONTRACT_PRICE`); test fails if missing. stop + TP.
4. **After ANY position closes (stop, TP, flatten, manual) `cancel_all_orders` + `cancel_all_algo_orders`** (`ExecutionService.on_position_closed`; `BinanceBroker.on_position_closed`); no stale close-position order survives.
5. **`openAlgoOrders` queried PER SYMBOL** (not without symbol; weight-40); `reconciliation_snapshot` queries per symbol; open + historical (`/fapi/v1/openAlgoOrders`, `/fapi/v1/allAlgoOrders`).
6. **Explicit `algoStatus` mapping**; `TRIGGERED`/`FINISHED`/`CANCELED`/`REJECTED`/`EXPIRED`/`FILLED`… NOT protected; protected = stop-type + working status (`NEW`/`WORKING`/`PENDING`/…). `_is_protected`. 
7. **Fixtures marked:** `tests/fixtures/algo/_meta.json` = **hand-written**; captured real testnet responses separate in **`tests/fixtures/algo_real/`**; **`tests/capture_algo_fixtures.py`** script captures real testnet responses (keys env-only scrubbed; testnet; cleans up; NOT run offline).

`STOP_MARKET`/`TAKE_PROFIT_MARKET`/`STOP`/`TAKE_PROFIT`/`TRAILING_STOP_MARKET` conditional via `/fapi/v1/algoOrder algoType=CONDITIONAL`; `closePosition=true`; `positionSide=BOTH`; `clientAlgoId`; stop confirmed by `GET /fapi/v1/algoOrder`. `update_stop` tighten-only new-before-cancel no gap. 
**Could not verify offline** (no network + no keys): exact endpoint/field names (`algoOpenOrders`, `clientAlgoId`, `algoStatus` values, `triggerPrice` vs `stopPrice`, cancel-all name) — implemented per your checklist; **`capture_algo_fixtures.py` produces `algo_real/` from testnet to confirm**. testnet default. 


## Correction: `on_position_closed` NOT on successful `update_stop`; exchange-triggered close wired; sweep; fail-closed status
- **`on_position_closed` runs ONLY on a *close*** (stop/TP/flatten/manual/exchange-triggered) **or on `update_stop` FAILURE→flatten**, **NEVER on a successful stop tighten**. A successful `update_stop` leaves **exactly one live stop**; it does **not** cancel-all-algo (which would kill the just-placed new stop). `update_stop` fallback cancels **only the old order**. test `test_update_stop_success_keeps_exactly_one_live_stop`. *(Corrects earlier report wording; code was already correct; now verified.)*
- **Exchange-triggered close (the biggest gap) — now wired.** `ExecutionService.handle_user_data` + `Runner.handle_user_data`:
  - **`ALGO_UPDATE`** (conditional/algo order; `TRIGGERED`/`FINISHED`, `closePosition`) **and position-update events** (`ACCOUNT_UPDATE.a.P`, `POSITION_UPDATE`, `ORDER_TRADE_UPDATE`, … qty→0; field renames tolerated; `_positions_from_event`; `_exchange_closed_symbols`) → **`on_position_closed(symbol)`** cancels leftover regular + algo (so a leftover take-profit can't survive an exchange-fired stop). 
  - `fta.data_live` `ALGO_UPDATE`. 
- **Periodic sweep `sweep_orphan_algo_orders(symbols, grace_period_s=5.0)`** (`Runner.sweep_orphan_algo_orders`): cancels algo orders on any symbol with **no open position**; **short grace period** (`_last_stop_placed`) so it **doesn't cancel stops placed just before a fill shows up**; `openAlgoOrders` **per symbol**. 
- **Fail closed on `algoStatus`.** `_is_protected` + `_order_is_stop`: **any status not explicitly in `ALGO_STATUS_PROTECTED`/`_PROTECTED_ALGO_STATUS` → unprotected**; `TRIGGERED`,`FINISHED`,`CANCELED`,`CANCELLED`,`REJECTED`,`EXPIRED`,`FILLED`,unknown,empty → not protected. (Docs examples showed `NEW`/`CANCELED`, history mentions triggered/finished; **full `algoStatus` list not independently confirmed**.)
- **`closePosition` cannot be sent with `quantity` or `reduceOnly`.** `_place_algo`: `closePosition=true` ⇒ no `quantity`, no `reduceOnly`; `positionSide=BOTH`; test `test_close_position_cannot_be_sent_with_quantity_or_reduce_only`. (reduce-only path used only when NOT closePosition.)
- **`tests/capture_algo_fixtures.py` testnet-only.** `cfg.testnet=True`, **assert `b.base == TESTNET_BASE`, refuse otherwise**; keys env-only scrubbed; **testnet = strong evidence, not proof**.

**Confirmed names** (you checked docs): `/fapi/v1/algoOrder`, `/fapi/v1/algoOpenOrders`, `/fapi/v1/openAlgoOrders`, `/fapi/v1/allAlgoOrders`, `algoType=CONDITIONAL`, `clientAlgoId`, `algoId`, `triggerPrice`, `workingType=MARK_PRICE`, `closePosition`-not-with-`quantity`/`reduceOnly`. **Still unverified offline:** `ALGO_UPDATE` payload fields + full `algoStatus` list (+ position-update exact names). 

## Next steps (in order)
1. `pytest -q`. 
2. set testnet keys env (trade-only no-withdrawal IP-whitelisted) → `python tests/capture_algo_fixtures.py`. Check output has no keys; share captured `tests/fixtures/algo_real/*.json`. 
3. ~1yr 1m BTCUSDT+ETHUSDT (no sandbox network). `walk_forward`; **random-walk control: after-cost expectancy must NOT be positive**. 
4. `rules_only` several weeks + forced restarts. 5. advisory only if it improves after-cost vs rules-only baseline net of API cost.)


## Three additions before multi-week testnet run
1. **Periodic protection audit.** `ExecutionService.audit_protection(symbols, stop_price_for, now)` + `Runner.audit_protection`. Runs **every N seconds** (`protection_audit_interval_s=5`) while running (not just startup reconciliation + sweep): verifies **each open position still has a protected stop** (stop-type + working status on exchange, regular or ALGO; **fail closed**; rescans, not just `has_stop` flag); **re-places protective stop** if cancelled/expired/missing; **FLATTENS if re-place fails**. 
2. **Full reconcile after any stream reconnect.** `Runner.on_user_stream_reconnect` + `on_kline_stream_reconnect` → **full `reconcile`** (positions + regular + algo + mismatch→halt) + protection audit, because **events may have been missed**. **Listen-key keepalive**: `BinanceBroker.create_listen_key`/`keepalive_listen_key` (**PUT /fapi/v1/listenKey**)/`close_listen_key` (**POST/DELETE /fapi/v1/listenKey**); `fta.data_live.ListenKeyKeepalive` periodic keepalive (`interval_s`≈30min, key ~60min), **reconnect re-creates listen key + full reconcile**, `on_disconnect`. (listen key never logged.) 
3. **Only manage bot's own orders.** **`BOT_ORDER_PREFIX="fta_"`**; **every `clientAlgoId` bot creates is prefixed** (`_ensure_prefix`); `_is_own_order`. **`sweep_orphan_algo_orders` cancels ONLY bot-owned orders** (`cancel_own_algo_orders`, filter prefixed); never a manual conditional order. `cancel_all_algo_orders` exists but own-only preferred. **Recommended better: run bot on its OWN DEDICATED SUB-ACCOUNT with trade-only keys.** 


## Make `on_position_closed` own-only; `cancel_all_*` only kill-switch/flatten-everything + loud; startup halt on foreign
1. **`on_position_closed(symbol)` own-only.** Cancels **bot-owned orders only** (`clientOrderId`/`clientAlgoId` prefixed `BOT_ORDER_PREFIX="fta_"`), **regular AND algo**, **queried per symbol** (`ExecutionService.cancel_own_orders`; `BinanceBroker.cancel_own_orders`; `cancel_own_algo_orders`; `_is_own_order`). **No `cancel_all_orders`/`cancel_all_algo_orders`.** **No stale `fta_` order survives; a manual (non-prefixed) conditional order is untouched.** 
2. **`cancel_all_*` reserved** for **explicit kill-switch / flatten-EVERYTHING** (`ExecutionService.kill_switch`, `emergency_flatten_all`, `apply_daily_loss_action`, `Runner.kill_switch`, `Application.kill_switch`) **and logs LOUDLY** when it runs (`cancel_all_orders` + `cancel_all_algo_orders` + flatten all; `!!!`). `cancel_all_algo_orders` = `DELETE /fapi/v1/algoOpenOrders`. 
3. **Startup reconciliation HALTS + alerts on foreign open orders or positions** instead of touching them: any order not `fta_`-prefixed, any position whose symbol isn't a known `fta_`/`known_symbols` position → `foreign_order`/`foreign_position`, `on_mismatch`→halt, **no cancel, no orphan-stop on foreign**. Orphaned **known** position without a stop still gets a stop. 
4. **Tests.** `test_manual_order_survives_own_only_leftover_fta_tp_cancelled`: a **manual non-prefixed conditional order survives `on_position_closed`, the `sweep`, AND the `audit`**; a **leftover `fta_` TP is cancelled**. `test_startup_halts_on_foreign_order_or_position_not_touching`. 

**Note:** latest req (own-only `on_position_closed`) reconciles with earlier 'cancel all algo for symbol after close' + 'only manage own': **no stale `fta_` order** + **manual untouched** + `cancel_all_*` only kill-switch/flatten-everything-loud. **Recommended dedicated sub-account + trade-only keys.** 


## Restart-safe ownership; halt blocks new entries only; kill switch
1. **Restart with open bot position.** `known` (own) is **not** rebuilt from volatile memory. `ExecutionService.reconcile` computes `known = known_symbols + _known_own_symbols`: **persistent SQLite trade log** (`Memory.open_own_symbols()`, open `trades` rows across restart) **+ `fta_`-prefixed orders on the exchange** (`_is_own_order`) **+ `known_symbols`**. `known_symbols` should come from persistent state / `fta_`. **`known` is NOT reset.** 
   - **Forced-restart test `test_restart_open_own_position_reconciled`:** crash with open own position (**only its `fta_` stop + `fta_` TP open**, **open trade row in SQLite**) → **restart → reconcile recognises it as OWN** (DB + `fta_` prefix), **not `foreign_*` halt**, **still protected**, **no orphan-stop**, not touched. `Application(memory=…)`/`Runner(memory=…)` thread persistent memory into `execution`. 
2. **Halt != stop protecting.** Foreign `halted` **blocks NEW ENTRIES only** (`risk.can_open`→`halted_mismatch`, `hard_gates`). **`monitor` no longer force-exits own on `halted`.** `audit_protection`, `sweep`, `on_position_closed`, stop management, `update_stop`, **protecting/`_order_is_stop`, flatten-if-unprotected** all **continue while halted**. `halted` separate from `kill_switch`. test `test_foreign_halt_blocks_entries_only_keeps_protecting_own`. (A stray manual order can't leave your own position unchecked.) 
3. **Kill switch.** `ExecutionService.kill_switch` → `emergency_flatten_all`: **cancel_all_orders + cancel_all_algo_orders + flatten EVERYTHING, LOUD `!!!`.** On a **shared account it would also cancel manual orders**; acceptable only as explicit flatten-everything + loud, **but recommended DEDICATED SUB-ACCOUNT + trade-only keys.** test `test_kill_switch_cancel_all_loud_shared_account_note`. 

### Historical collection reliability
History builds are background workers (bounded concurrency) and never block FastAPI, WebSockets or trading. Bulk
archives are primary; REST is used only for persisted missing ranges and is guarded by a shared preflight/circuit
breaker (`fta.data.connectivity`) — an unreachable `fapi.binance.com` produces one 3s preflight, a cooldown, and a
clear report instead of minutes of retries. Incomplete ranges are stored as `history_tasks` in SQLite and resumed
only after connectivity returns; already-covered months/days are never downloaded twice. `history_status` persists
progress %, expected/collected candles, exact missing ranges, source, REST connectivity, retries, last error,
rate/ETA and last success. Verification (duplicates, OHLC sanity, missing and filled counts) gates `history_ready`.
The code is split into `data.bulk` (archive import), `data.fetch` (paged REST) and `data.history_build`
(orchestration/verification); `data.rest` is a thin compatibility facade.
All REST workers share one weighted limiter (`fta.data.rate_limit`, 1200 weight/min, 250ms gap) fed by
`X-MBX-USED-WEIGHT-1M`; 418/429 pause every worker. Console logging is queue-based with a bounded queue and a
circuit breaker; the rotating file log (`logs/fta.log`) is independent and logging shutdown is bounded. Uvicorn
access logging is disabled.

## Data source (ds-switch branch)
- Default `data_source` is `recorder` on this branch (read-only engine; recorder is sole writer).
- Set `data_source` to `"embedded"` to use the legacy embedded mode for one release.
- See `docs/data-split-runbook.md`.
