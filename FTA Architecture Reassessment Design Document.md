# FTA Architecture Reassessment: Design Document

**Repository:** harshBansal47/fta (your brief calls it FTB) · **Commit reviewed:** 0e38956, 6 Dec 2026 · **Status:** draft for decision

**What I did and did not do.** I cloned the repo, read the runtime path end to end, ran the test suite (319 passed on Python 3.12.3; the project declares 3.13 or later), and ran throwaway probes from /tmp against the real modules. I did not modify the repository, send any order, or touch schemas or config. The sandbox cannot reach Binance, so nothing below was checked against the live API or your candle data.

Evidence tags used throughout: **\[V\]** verified by executing code · **\[R\]** verified by reading code or grep · **\[U\]** hypothesis that needs an external check.

## 0. Decision summary

**Verdict.** Keep the data layer, the indicator and sizing maths, and the hard-won exchange-quirk knowledge. Replace the runtime. The problem is not one bug. The system has no single source of truth, most of its safety machinery is not connected to the loop that actually runs, and its paper mode cannot exercise the code paths that matter. The repo is four days old (57 commits, 3–6 Dec 2026) and has no persisted paper history, so a runtime rewrite is cheapest now.

**Recommended direction.** A modular monolith in one Python process: an append-only event journal in SQLite as the only source of truth; a deterministic core (strategy, risk gateway, OMS, ledger) that never reads the clock or the network; a small venue port whose only registered implementation in this deployment is a paper venue; and a replay driver that runs the same core on recorded market events. No PostgreSQL, no Redis, no message broker.

**The six findings that drive this design**

1. **Safety code exists but is not wired in.** The production loop calls exactly two Runner methods, tick and \_close. Position monitoring (breakeven, trailing, time stop, invalidation), protection audit, orphan sweep, the user-data stream, reconnect reconciliation, daily review, the agent, the daily reset and PaperBroker persistence have no production callers \[R\]. No test runs the loop \[R\].
2. **State lives in five places** (RiskState, Runner/Position, ExecutionService, PaperBroker, SQLite Memory) with no event log. RiskState and paper state are never persisted, and the default memory database is :memory: \[R\].
3. **Risk logic has verified defects.** The loss-streak cooldown never takes effect \[V\]. The daily loss limit never resets and is forgotten on restart \[V\]. An opposite-side entry on a symbol that already has a position passes risk, and PaperBroker overwrites the old position \[V\].
4. **Backtest and runtime are different systems.** Backtest uses constants for spread, funding and book depth; runtime has a hidden skill gate and no position monitor; two indicator pipelines have no parity test \[R\].
5. **The single candidate in 45 days is explained by the arithmetic of the current parameters, not by missing data.** With the shipped defaults the full 1.2×ATR stop path can never produce a candidate at any volatility, and the swing-stop path needs 5-minute ATR of roughly 0.28–0.50% of price \[V\]. Nothing has to be loosened to see this; the design adds tooling so it is visible in minutes (section 7).
6. **“paper\_trading stays mandatory” is a mutable preference, not a guarantee.** It defaults to False and can be flipped, together with testnet/live, by an unauthenticated HTTP POST \[R\].

The decisions I need from you are at the end of section 10.

## 1. Current architecture assessment

### 1.1 What actually runs

The only way to run the trading loop is fta gui with the online flag. It starts FastAPI; pressing start launches a daemon thread running BackgroundRunner.run\_loop, a nested loop of about 230 lines inside the GUI module \[R\]. For each symbol, roughly once a minute:

```
history poll -> ensure kline WebSocket -> REST sync of closed 1m candles
 -> build frames (1m..1w) -> readiness checks -> 3 REST reads (book, funding, depth)
 -> paper only: refresh price from bookTicker mid -> check_exits() -> funding hook
 -> Runner.tick:
      build_situation -> select_skill(agent_choice=None) -> evaluate (rules)
      -> [agent skipped: agent=None is hard-wired] -> RiskManager.check_open
      -> ExecutionService.open_trade -> RiskManager.on_fill_open
 sleep until next minute + 3 s
```

Two consequences. Evaluation is not keyed to a closed candle: it runs when the loop wakes, so a slow iteration can skip a minute or evaluate the same candle twice, and nothing makes evaluation exactly-once \[R\]. And everything is polling and blocking I/O on one thread (urllib, websocket-client); asyncio appears only in the HTTP endpoints and one fetch helper \[R\].

### 1.2 What exists but does not run

| Capability | Code | Called by the live loop? |
| --- | --- | --- |
| Breakeven, ATR trail, time stop, invalidation exits | Runner.monitor\_position, monitor.py | No. Backtest calls monitor; runtime never does |
| Periodic protection audit, orphan-order sweep | ExecutionService.audit\_protection, sweep\_orphan\_algo\_orders | No |
| User-data stream (fills, ALGO\_UPDATE, exchange-triggered close) | UserDataWS, Runner.handle\_user\_data | No. UserDataWS is never instantiated outside tests |
| Reconcile after a WebSocket reconnect | ReconnectingStream.on\_reconnect | No. KlineWS is built without it |
| Agent and skill choice | Agent, run\_agent, skill parameters | No. agent=None and agent\_choice=None |
| Daily reset of loss limit, kill switch, streaks | RiskManager.new\_day | No. Only one test calls it |
| Paper account persistence and fail-closed restore | PaperBroker.\_persist, restore | No. persist\_path is never set; restore is called only in tests |
| Startup reconcile | Application.startup\_checks | Only via GUI endpoints; in paper mode it reconciles PaperBroker against its own state |

### 1.3 Verified findings

| # | Finding | Evidence | Tag |
| --- | --- | --- | --- |
| 1 | The trading engine is a GUI worker thread. There is no headless entry point and run\_loop has no test. | cli.py has no run command; no test references run\_loop or BackgroundRunner | R |
| 2 | The loss-streak cooldown never takes effect. Runner.\_close calls risk.on\_close without now, so cooldown\_until becomes 1800, a 1970 timestamp. | Probe: after 3 losses can\_open returns None; with now supplied it returns loss\_streak\_cooldown | V |
| 3 | The daily loss limit is cumulative, and its kill switch is permanent until restart, which then erases it. new\_day has no production caller. RiskState is never persisted or rebuilt from broker positions, so after a restart max\_positions and margin caps ignore restored exposure. | Probe: kill switch still set a day later; grep for callers | V, R |
| 4 | Same-symbol conflicts are not checked. An opposite-side entry passes can\_open; PaperBroker.place\_entry overwrites the position, drops the old position’s accounting and charges both opening fees. A real one-way account would net or flip instead, so paper and live diverge. | Probe: can\_open returned None; fees went 0.050 to 0.150 with one position left | V |
| 5 | The restart-safety work is unreachable. | persist\_path assigned only in tests; restore() called only in tests; default memory database is :memory: | R |
| 6 | Paper cannot exercise execution. Fills are instant, full, at mid plus fixed slippage; place\_stop always returns True; there are no partial fills, rejects, latency or unknown status. Stops and targets are checked once per loop against bookTicker mid, not mark price, so intrabar wicks are missed and paper PnL leans optimistic. | paper.py place\_entry, place\_stop, check\_exits | R |
| 7 | Paper funding probably never accrues. The loop applies funding only when now is at or past nextFundingTime, but Binance returns the next funding time, which is always in the future. | gui\_runner funding hook; binance.funding reads nextFundingTime | R, U |
| 8 | Entry fill truth comes from the REST response. place\_entry reads executedQty from the order response; newOrderRespType is never set; there is no order query by client id; ORDER\_TRADE\_UPDATE is never consumed. If USDⓈ-M returns ACK by default (executedQty 0), a filled entry is recorded as no trade and sits unprotected. A timeout retry re-sends the same client id without first querying status. | binance.place\_entry; execution.\_retry | R, U |
| 9 | Retry backoff is a no-op. Every production site builds ExecutionService(broker, cfg), and the default sleep does nothing. | grep of constructors | R |
| 10 | open\_trade places the stop computed at signal time and never re-checks risk against the actual fill; the result of a failed flatten is ignored. | execution.open\_trade | R |
| 11 | Backtest is not the runtime. Backtest feeds constant spread (0.02%), constant funding (0.01%), infinite book depth and a healthy feed. Indicators come from two pipelines (compute\_frame versus precomputed series) with no parity test. \_backtest\_multi runs symbols one after another although its docstring says time order, and an open position at the end of one symbol’s run stays in the shared risk state. | backtest.py | R |
| 12 | Strategy logic exists in three places. Pullback is defined in rules.setup\_a (15m/5m RSI), in situation.\_rsi\_state (1m RSI below 45 or above 55) and in the skill files. With no agent, selection returns agent\_not\_called, no skill parameter is ever applied, and the skill layer only adds a hidden no\_skill\_matches gate that backtest lacks. | rules.py, situation.py, selector.py | R |
| 13 | paper\_trading is not a guarantee. It defaults to False; POST /api/paper\_trading and /api/environment change it and the endpoint set; rebuild\_broker swaps the broker under a running loop; there is no authentication (default bind is 127.0.0.1). | gui.py | R |
| 14 | Determinism is impossible on the live path: floats for money, 66 direct time.time or sleep calls, 144 broad except Exception blocks, no clock port. | grep | R |
| 15 | The 45-day scan is not reproducible. Its figures live in a commit message and no scan code is in the repo. The funnel records only the first failing reason, and 463 of 64,459 samples (0.7%) have no reported reason. | commit 0e38956 | R |

### 1.4 Structural assessment against your questions

**Overlap and tight coupling.**

- rules.evaluate is called a cheap rule engine but does five jobs: operational gating (feed freshness, WebSocket health, book depth), regime, setup, cost and edge filtering, and risk (it calls size\_position and can\_open). The Candidate it returns carries sizing. A strategy that calls the risk module cannot be evaluated, replayed or diagnosed independently of it.
- Position state is copied across RiskState.positions (a list of dicts), Runner/Position, PaperBroker.\_positions, the broker’s own account and the SQLite open-trade scan used by reconcile. Nothing says which copy wins.
- Three exit mechanisms with different semantics coexist: strategy exits (monitor), exchange-side protection, and the PaperBroker’s own exit simulation.
- Binance’s shapes leak everywhere. PaperBroker imitates algoStatus and closePosition dicts, and execution inspects brokers with getattr, hasattr and inspect.signature because the Broker Protocol mixes required and optional methods.

**Hard to test:** run\_loop; ExecutionService against a duck-typed broker; anything that reads the wall clock. **Hard to replace:** the Broker Protocol and the Candidate type. **Hard to replay:** no clock port, no event log, state in memory. **Hard to recover:** state is smeared, and where persistence exists it rewrites a whole JSON snapshot with no fsync and no history; the closed-trade record is written separately from the account update, so a crash between the two would leave them disagreeing.

**Unnecessary or wrongly designed abstractions.**

1. The skills subsystem (about 950 lines: DSL, registry, selector, review, situation) runs in a system with no agent. It duplicates strategy logic and is inert apart from the hidden gate. Keep the idea as documentation and as an optional advisory plugin; delete the machinery.
2. A Broker Protocol with optional methods.
3. Candidate as signal plus sizing.
4. Position serving at once as paper state, monitor input and persistence record.
5. About 2,000 lines of GUI and control code (gui, gui\_runner, inputs\_spec, ui\_server, ui) against about 930 lines of strategy, risk, monitor and runner.
6. Regex-based architecture tests. They check imports in a handful of files, but not Runner, which imports everything.

**Debt and assumptions that constrain development.** Blocking I/O; one-way mode and a single global leverage and margin mode wired in; a frozen Config with roughly a hundred knobs plus a skill-to-config map; a README that acts as the spec and carries stale facts (283 tests versus 319); Python 3.13 declared though nothing requires it; pure-Python list-based indicators, fine for live and slow for research at scale.

### 1.5 What is worth keeping

- **data/store.py:** Parquet partitions, atomic writes, dedup, a REST-authoritative conflict rule, and gap bookkeeping in SQLite metadata. This is already the layout I would choose, and it matches your preference to use Python-native storage.
- The rate limiter, ban guard and connectivity circuit (a 418 stops all requests until Retry-After).
- tests/fixtures/algo and the algo-order normalization in binance.py: real exchange-quirk knowledge (conditional orders moved to the algo service; stops confirmed by querying the algo order).
- accounting.compute\_close as the single close formula, and the fail-closed attitude: reject rather than clamp stops, and never fabricate exchange numbers.
- Config.validate\_consistency as an idea. It only needs to be stronger (section 7).

### 1.6 What I did not verify

- Binance behaviour behind findings 7 and 8 (funding-time semantics, default order response type). Check the API documentation; no order is needed, and I have not proposed sending testnet orders because you said no Binance orders.
- Typical ATR on your data, and the 45-day scan itself. The candle store is not in the repo and the sandbox cannot reach Binance. The feasibility result in section 7 uses synthetic frames with every other predicate forced to pass.
- The live Binance adapter, which was never exercised.
- I read the runtime path closely but only skimmed agent.py, llm.py, review.py, inputs\_spec.py, ui\_server.py, the HTML pages and the history-build and WebSocket internals. Problems there may be missed.
- The 319 passing tests show the parts work in isolation. They say little about whether the parts are wired together.
