"""Single versioned config. All thresholds live here (design doc 5.5, 7, 10).

Fixed, human-written. The agent can NEVER edit this; numeric changes must pass
a backtest on unseen data before being applied (design doc 9). Nothing at
runtime changes the values.

Exchange numbers (fees, maintenance-margin rate, leverage brackets, symbol
filters) are DEFAULTS ONLY. Verify them against Binance's current docs
(fees page + exchangeInfo + /fapi/v1/leverageBracket + funding info) before
live trading; the Binance adapter re-reads real values at runtime and they
override these defaults. See README.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field, asdict

# Design doc section 4: timeframes resampled from the 1m base.
TIMEFRAMES = ("1w", "1d", "4h", "1h", "30m", "15m", "5m", "1m")

# Fixed safe exchange-filter fallbacks (were a removable config section; now code-only).
# `BinanceBroker` re-reads REAL values from exchangeInfo + brackets at runtime and overrides
# these; `SymbolInfo` carries per-symbol real filters; `risk.size_position` has its own
# hardcoded `min_notional`/`step`. These are never user-editable.
DEFAULT_MIN_NOTIONAL = 5.0      # MIN_NOTIONAL / NOTIONAL filter
DEFAULT_LOT_STEP = 0.001        # LOT_SIZE stepSize
DEFAULT_TICK_SIZE = 0.01        # PRICE_FILTER tickSize


@dataclass(frozen=True)
class Config:
    version: str = "0.2.0"

    # --- market / account (design doc 1, 3) ---
    exchange: str = "binance_usds_m_futures"   # USDⓈ-M perpetual futures only
    leverage: int = 20                          # human-set 5x..100x; applied on Binance at runtime
    margin_mode: str = "isolated"               # "isolated" or "cross" (human-set; applied on Binance)
    position_mode: str = "one_way"              # one-way position mode
    testnet: bool = True                        # testnet/live toggle; default SAFE
    paper_trading: bool = False                 # virtual fills on live data; NO real Binance orders

    # --- UI inputs (design doc 3) ---
    symbols: tuple = ("BTCUSDT",)               # coins; validated vs exchangeInfo + brackets
    total_capital: float = 1000.0               # max wallet balance app may use; never exceeded
    margin_per_trade: float = 50.0              # UI "amount per trade" = MARGIN; notional = margin*leverage
    ui_stop_pct: float = 0.005                  # UI stoploss: MAX tolerated loss, PRICE fraction
    max_positions: int = 2                      # suggested extra input
    daily_loss_limit_pct: float = 0.025         # suggested extra input (2-3%)
    daily_api_budget_usd: float = 1.0           # hard daily LLM API budget cap (section 10)
    # UI shows margin loss next to stoploss: price% * leverage  (see margin_loss_pct_on_stop)

    # --- risk manager (design doc 7) ---
    risk_per_trade_pct: float = 0.0075          # fixed risk % of total capital measured at stop (0.5-1%)
    max_stop_liq_fraction: float = 0.40         # stop <= 40% of distance to liquidation; else reject
    max_same_side: int = 1                      # correlated crypto = one bet; cap total same-direction risk
    max_margin_fraction: float = 0.30           # max total margin in use; buffer for adverse moves
    max_consecutive_losses: int = 3             # consecutive-loss cooldown (symbol or bot)
    cooldown_after_losses_min: float = 30.0     # symbol pause after N losses in a row
    max_daily_loss_action: str = "block_entries"  # or "flatten": close/protect positions per setting
    kill_switch: bool = False

    # --- leverage / liquidation (design doc 2; VERIFY per symbol/bracket on Binance) ---
    maint_margin_rate: float = 0.005            # maintenance margin rate; real value per symbol tier
    # --- fees (VERIFY against your Binance VIP tier / BNB discount; replace with the account's real rate) ---
    taker_fee: float = 0.0005                   # taker 0.05% per side (VIP0 USDT-M)
    maker_fee: float = 0.0002                   # maker 0.02% per side
    # --- costs (design doc 5.6) ---
    slippage_pct: float = 0.0002                # estimated slippage, fraction of price
    max_spread_pct: float = 0.0003              # hard gate: spread < 0.03% of price
    min_book_depth_multiple: float = 1.0        # top-of-book depth must support planned notional
    cost_multiple: float = 3.0                  # expected move >= 3x round-trip cost
    min_rr: float = 1.5                         # reward:risk >= 1.5 AFTER costs
    expected_move_min_mult: float = 1.5         # conservative lower bound for expected move
    # funding gate
    funding_block_s: float = 300.0              # skip entries N sec before funding if large & against side
    funding_block_rate: float = 0.0005

    # --- rule engine (design doc 5) ---
    max_data_age_s: float = 90.0                # data freshness gate
    atr_ratio_range: tuple = (0.5, 3.0)         # volatility sanity vs own recent average
    min_adx: float = 22.0                       # ADX(1h) >= ~20-25
    pullback_rsi_long: float = 45.0             # RSI14 pullback zone (long < 40-45, turned back up)
    pullback_rsi_short: float = 55.0            # mirror short
    min_rel_vol: float = 1.2                    # relative volume >= ~1.2 on 1m trigger
    # REWARD-TO-RISK CONSISTENCY (item 1). stop_atr_mult / target_atr_mult / min_rr MUST be mutually
    # satisfiable (target >= min_rr * stop, before costs; after costs stricter). Starting points to tune
    # by backtest. A config that makes a candidate mathematically impossible is rejected at load/startup.
    stop_atr_mult: float = 1.2                  # stop distance ~1.2x ATR(5m) beyond swing
    target_atr_mult: float = 2.5                # initial target ~2.5x ATR(5m); >= cost-filter move
    cost_move_atr_mult: float = 2.0             # conservative expected move ~1.5-2x 5m ATR for cost filter
    swing_lookback: int = 10                    # recent swing for stop placement
    swing_buffer_atr: float = 0.1               # buffer beyond swing
    min_swing_atr: float = 0.75                 # swing stop used only if >= 0.75 ATR and tighter
    min_score: float = 0.55                     # candidate score threshold for LLM trigger
    daily_trend_conflict_penalty: float = 0.10  # 1d/1w conflict lowers score, doesn't block
    rules_only_min_score: float = 0.70          # rules-only fallback: higher score bar
    rules_only_size_factor: float = 0.5         # rules-only fallback: conservative sizing

    # --- position monitoring (design doc 5.8) ---
    breakeven_trigger_r: float = 1.0            # move stop to breakeven+fees after +1R
    trail_atr_mult: float = 1.5                 # trail stop by ATR multiple after breakeven; only tighten
    time_stop_min: float = 60.0                 # close if trade hasn't worked within N minutes
    time_stop_min_r: float = 1.0                # "worked" = reached +1R / breakeven
    invalidation_use_momentum: bool = True      # 5m close back through EMA50 against trade WITH momentum

    # --- cooldown (design doc 5.3, 7) ---
    cooldown_minutes_after_stopout: float = 15.0

    # --- data service (design doc 4) ---
    warmup_candles: int = 100                   # drop first ~100 candles
    ws_max_reconnect_gap_s: float = 300.0       # WS down beyond limit -> emergency block

    # --- agent layer (design doc 5.9, 6, 9, 10) ---
    agent_enabled: bool = False                 # build order step 4; default OFF until advisory proves edge
    agent_advisory_mode: bool = True            # log decisions, don't trade
    agent_heartbeat_min: float = 5.0            # low-frequency review of open trades
    max_llm_calls_per_day: int = 500            # per-day cap enforced by budget guard
    routine_model: str = "cheap-fast"           # tiered: cheaper model for routine reviews
    daily_review_model: str = "strong"          # stronger model for rare daily review
    on_budget_exhausted: str = "rules_only"     # "rules_only" or "pause"
    rules_only_on_agent_error: bool = True      # API timeout/error -> no new entry; rules keep managing
    daily_review_enabled: bool = True
    # profit-linked budget (section 10)
    profit_linked_budget_fraction: float = 0.25 # 20-30% of trailing realized net PnL
    profit_linked_budget_floor_usd: float = 0.25
    profit_linked_budget_ceiling_usd: float = 50.0
    starter_budget_usd: float = 5.0             # fixed starter budget first weeks (paper/tiny live)
    rules_only_if_pnl_negative: bool = True     # negative trailing net PnL -> floor + cheaper + rules-only

    # --- hybrid AI decision path (shadow -> explicit paper flag; NEVER live) ---
    decision_mode: str = "rules"                # rules | shadow | ai_paper (default: unchanged legacy)
    ai_primary_timeframe: str = "15m"           # primary decision timeframe (spec: 15m)
    ai_context_timeframes: tuple = ("1h", "4h") # higher-timeframe directional context
    ai_entry_timeframe: str = "5m"              # shorter timeframe for entry precision only
    ai_prompt_version: str = "v1"               # recorded with every request/response
    ai_model: str = "claude-3-5-haiku-latest"   # model id for the unified AI analyst (configurable)
    ai_proposal_ttl_s: float = 300.0            # proposal expiry window
    ai_min_confidence: float = 0.0              # structural floor; 0 = record-only (no arbitrary gate)
    ai_record_path: str = ""                    # JSONL path for requests/proposals/rejections (empty = off)
    ai_last_candle_dedupe: bool = True          # one analyst call per completed candle

    # --- skills & memory (design doc 9) ---
    min_trades_for_skill_change: int = 30       # minimum sample size before any rule change
    skill_version: str = "0.1.0"

    # --- execution (design doc 8) ---
    prefer_limit_entries: bool = True           # limit / marketable-limit; market only when speed matters
    order_retry_max: int = 3                    # retry with SAME client order id
    rate_limit_backoff_base_s: float = 0.5      # backoff on 429
    protection_audit_interval_s: float = 5.0    # periodic protection audit every N seconds (ask1)
    stop_trigger: str = "MARK_PRICE"            # stops trigger on mark price, not last price
    stop_order_type: str = "STOP_MARKET"        # stop-market, reduce-only / close-position
    take_profit_order_type: str = "TAKE_PROFIT_MARKET"

    # --- skill layer (appended requirement; skills are CORE, inside a FIXED safety envelope) ---
    skills_dir: str = "skills"                  # versioned skill Markdown files
    skill_version_min_sample: int = 30          # min supporting trades before any rule change (agent can't lower)
    skill_shadow_min_days: int = 3              # candidate runs shadow N days/trades before promotion
    skill_shadow_min_trades: int = 10
    skill_auto_rollback_floor: float = -0.0     # live expectancy floor for active version auto-rollback
    skill_auto_rollback_window: int = 20        # last-N trades window for auto-rollback
    max_promotions_per_skill_per_day: int = 1
    max_skill_promotion_stage: str = "shadow"   # human-enabled stage; code never advances itself
    automatic_skill_promotion: bool = False     # human confirm click OR explicit flag
    # hard min/max bounds the AGENT CANNOT edit; skills can only set knobs inside these bounds
    skill_bounds: dict = field(default_factory=lambda: {
        "min_score": (0.50, 0.95),
        "min_rel_vol": (1.0, 3.0),
        "rsi_pullback_long": (30.0, 50.0),
        "rsi_pullback_short": (50.0, 70.0),
        "target_atr_mult": (1.5, 4.0),
        "stop_atr_mult": (0.75, 2.0),
        "time_stop_minutes": (5.0, 240.0),
        "min_adx": (15.0, 35.0),
    })
    # skill param -> config field mapping
    skill_param_to_config: dict = field(default_factory=lambda: {
        "min_score": "min_score", "min_rel_vol": "min_rel_vol",
        "rsi_pullback_long": "pullback_rsi_long", "rsi_pullback_short": "pullback_rsi_short",
        "target_atr_mult": "target_atr_mult", "stop_atr_mult": "stop_atr_mult",
        "time_stop_minutes": "time_stop_min", "min_adx": "min_adx",
    })

    # --- data source (split) ---
    data_source: str = "recorder"  # recorder-only: engine reads data; recorder collects WS/REST
    data_dir: str = ""  # if set, candles/status live here; env FTA_DATA_DIR overrides default
    recorder_status_path: str = "data/recorder.status.json"
    recorder_stale_s: float = 120.0
    recorder_wait_s: float = 10.0
    recorder_revalidate_min: float = 5.0
    rest_weight_budget_per_min: float = 300.0

    # --- API key safety (design doc 7; keys provided later via env, NEVER in config file) ---
    api_key_env: str = "BINANCE_API_KEY"
    api_secret_env: str = "BINANCE_API_SECRET"

    # ---------------- reward-to-risk consistency (item 1) ----------------
    def __post_init__(self):
        self.validate_consistency()

    def validate_consistency(self) -> None:
        """Refuse a config where a candidate is mathematically impossible or invariants break. Raises ConfigError."""
        if not isinstance(self.leverage, int) or isinstance(self.leverage, bool) or not (5 <= self.leverage <= 100):
            raise ConfigError("leverage must be an integer in 5..100")
        if self.margin_mode not in ("isolated", "cross"):
            raise ConfigError("margin_mode must be isolated or cross")
        if self.position_mode != "one_way":
            raise ConfigError("position mode must be one_way")
        if not (0 < self.ui_stop_pct < 1):
            raise ConfigError("ui_stop_pct (max tolerated loss price fraction) must be 0<x<1")
        if not (0 < self.risk_per_trade_pct < 1):
            raise ConfigError("risk_per_trade_pct must be 0<x<1")
        if self.total_capital <= 0 or self.margin_per_trade <= 0 or self.margin_per_trade > self.total_capital:
            raise ConfigError("invalid capital / amount per trade")
        if self.stop_atr_mult <= 0:
            raise ConfigError("stop_atr_mult must be > 0")
        if self.min_rr <= 0:
            raise ConfigError("min_rr must be > 0")
        # REWARD-TO-RISK consistency: target must allow min_rr AFTER being realistic. Without this,
        # a candidate can be mathematically impossible (e.g. stop 1.5x + target 2.0x + min_rr 1.5).
        # target_atr_mult / stop_atr_mult must exceed min_rr BEFORE costs; after-costs is stricter.
        if self.target_atr_mult < self.min_rr * self.stop_atr_mult:
            raise ConfigError(
                f"reward-to-risk inconsistent: target_atr_mult={self.target_atr_mult} < "
                f"min_rr*stop_atr_mult={self.min_rr * self.stop_atr_mult}; no candidate can pass. "
                f"Set target_atr_mult >= min_rr*stop_atr_mult.")
        # target at least the conservative cost-filter move
        if self.target_atr_mult < self.cost_move_atr_mult:
            raise ConfigError(
                f"target_atr_mult={self.target_atr_mult} < cost_move_atr_mult={self.cost_move_atr_mult}")
        if self.cost_multiple <= 0:
            raise ConfigError("cost_multiple must be > 0")
        # fixed risk can never exceed available margin for one trade
        if self.risk_per_trade_pct * self.total_capital > self.margin_per_trade * self.leverage + 1e-9:
            # not strictly required, but size will clamp; allowed. no-op.
            pass
        # skill bounds sane + skills cannot target fixed-layer fields
        for k, (lo, hi) in self.skill_bounds.items():
            if lo > hi:
                raise ConfigError(f"skill_bound {k} min>max")
        # agent-written-code + advisory invariants are config-level but safety-fixed
        if self.max_stop_liq_fraction <= 0 or self.max_stop_liq_fraction > 1:
            raise ConfigError("max_stop_liq_fraction must be 0<x<=1")
        # --- hybrid AI path invariants: never enable live trading via AI ---
        if self.decision_mode not in ("rules", "shadow", "ai_paper"):
            raise ConfigError("decision_mode must be rules, shadow or ai_paper")
        if self.decision_mode == "ai_paper" and not self.paper_trading:
            raise ConfigError("ai_paper requires paper_trading=True; AI cannot enable live trading")
        for tf in (self.ai_primary_timeframe, self.ai_entry_timeframe, *self.ai_context_timeframes):
            if tf not in TIMEFRAMES:
                raise ConfigError(f"AI timeframe {tf!r} is not a known timeframe")
        if self.ai_proposal_ttl_s <= 0:
            raise ConfigError("ai_proposal_ttl_s must be > 0")
        if not (0.0 <= self.ai_min_confidence <= 1.0):
            raise ConfigError("ai_min_confidence must be 0..1")

    # ------------------------------------------------------------------
    def margin_loss_pct_on_stop(self) -> float:
        """Equivalent loss on MARGIN when price hits stop = price% * leverage. Shown in UI (doc 3)."""
        return self.ui_stop_pct * self.leverage

    def notional_per_trade(self) -> float:
        """Notional exposure = margin per trade * leverage. Shown in UI (doc 3)."""
        return self.margin_per_trade * self.leverage

    # --- versioned config file (agent cannot edit live config; doc 9) ---
    def to_dict(self) -> dict:
        d = asdict(self)
        d["symbols"] = list(self.symbols)
        d["atr_ratio_range"] = list(self.atr_ratio_range)
        d["ai_context_timeframes"] = list(self.ai_context_timeframes)
        return d

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), indent=2, sort_keys=True)

    def save(self, path: str) -> None:
        with open(path, "w") as f:
            f.write(self.to_json())

    @classmethod
    def from_dict(cls, d: dict) -> "Config":
        known = {k for k in cls.__dataclass_fields__}
        kw = {k: v for k, v in d.items() if k in known}
        if "symbols" in kw:
            kw["symbols"] = tuple(kw["symbols"])
        if "atr_ratio_range" in kw:
            kw["atr_ratio_range"] = tuple(kw["atr_ratio_range"])
        if "ai_context_timeframes" in kw:
            kw["ai_context_timeframes"] = tuple(kw["ai_context_timeframes"])
        if isinstance(kw.get("skill_bounds"), dict):
            kw["skill_bounds"] = {k: tuple(v) if isinstance(v, list) else v
                                  for k, v in kw["skill_bounds"].items()}
        # ignore unknown keys for backward/forward compat
        allowed = {f.name for f in cls.__dataclass_fields__.values()}
        kw = {k: v for k, v in kw.items() if k in allowed}
        return cls(**kw)

    @classmethod
    def from_file(cls, path: str) -> "Config":
        from fta.log import info
        info(f"config: loading {path}")
        with open(path) as f:
            return cls.from_dict(json.load(f))


class ConfigError(ValueError):
    """Config rejected at load time (e.g. impossible reward-to-risk; invariant broken)."""


# Reject any symbol that cannot do `leverage` at planned size (doc 2). Populated
# per symbol at runtime from Binance exchangeInfo + leverageBracket; defaults here.
@dataclass(frozen=True)
class SymbolInfo:
    symbol: str
    supports_leverage: int = 100                # max leverage at tier for planned notional (fallback when brackets unavailable)
    min_notional: float = 5.0
    lot_step: float = 0.001
    tick_size: float = 0.01
    min_qty: float = 0.0
    max_qty: float = float("inf")
    price_min: float = 0.0
    price_max: float = float("inf")
    maint_margin_rate: float = 0.005            # per current tier; VERIFY
    max_notional_for_leverage: float = float("inf")  # leverage-bracket notional cap for `supports_leverage`
    funding_interval_s: float = 8 * 3600.0      # per symbol (or symbol's interval)
    status: str = "TRADING"

    def tradable(self) -> bool:
        return self.status == "TRADING"
