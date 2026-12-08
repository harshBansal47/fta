"""Schema + application logic for the standalone **Inputs** page (fta.gui `GET /inputs`).

Every editable entry maps 1:1 to a `fta.config.Config` field. Defaults are read from the
current config (which itself defaults to `Config()`); nothing here invents new knobs.

Applying a form rebuilds a **NEW frozen `Config`** (`dataclasses.replace` + full
`validate_consistency()` + `validate_inputs()`); nothing is applied unless every check
passes. The agent can NEVER edit config; this is the human-operator channel, used to set
configuration BEFORE starting the agent. Fixed-safety fields are shown read-only and are
rejected if submitted:

  version / exchange / position_mode=one_way / kill_switch

Leverage (5x-100x) and margin mode (isolated/cross) are human-editable here and are applied on Binance at runtime.

`kill_switch` has its own loud endpoint (`POST /api/kill_switch`). API keys are NOT config
fields; only the *names* of env vars (`api_key_env` / `api_secret_env`) are editable.
"""
from __future__ import annotations

import dataclasses
import json
import math
from typing import Any

from fta.config import Config, ConfigError
from fta.secrets import MODE_SECRETS

# ---------- fixed safety: rendered read-only, never editable from this page ----------
READ_ONLY_FIELDS = frozenset({
    "version",          # config schema version
    "exchange",         # Binance USD-M perpetuals only
    "position_mode",    # FIXED one_way
    "kill_switch",      # runtime kill switch; use POST /api/kill_switch
})

# suggested values for constrained string fields (validation still applies)
CHOICES = {
    "margin_mode": ["isolated", "cross"],
    "max_daily_loss_action": ["block_entries", "flatten"],
    "on_budget_exhausted": ["rules_only", "pause"],
    "stop_trigger": ["MARK_PRICE", "LAST_PRICE", "INDEX_PRICE"],
    "stop_order_type": ["STOP_MARKET", "STOP"],
    "take_profit_order_type": ["TAKE_PROFIT_MARKET", "TAKE_PROFIT"],
    "data_source": ["recorder"],
    "decision_mode": ["rules", "shadow", "ai_paper"],
}

# Write-only pseudo fields: credentials go to the LOCAL gitignored secrets JSON, never to Config.
# Only two are shown; they follow the environment set on the dashboard (testnet keys when ON, live keys when OFF).
CREDENTIAL_FIELDS = {
    "binance_api_key": ("api_key", "API key"),
    "binance_api_secret": ("api_secret", "API secret"),
}

# ---------- sections: (id, title, description, [config field names]) ----------
_FULL_SECTIONS = [
    ("market_account", "Market & account",
     "What is traded, on which exchange, with how much capital. Fixed safety is read-only.",
     ["exchange", "symbols", "total_capital", "position_mode", "version"]),
    ("leverage_liquidation", "Leverage & liquidation",
     "Leverage (5x-100x) and margin mode are applied on Binance. Higher leverage tightens the stop-to-liquidation gate.",
     ["leverage", "margin_mode", "maint_margin_rate"]),
    ("position_sizing", "Position sizing",
     "Margin per trade, stoploss cap, fixed-risk sizing, concurrency.",
     ["margin_per_trade", "ui_stop_pct", "risk_per_trade_pct",
      "max_positions", "max_margin_fraction", "max_same_side"]),
    ("risk_limits", "Risk limits",
     "Daily loss, loss streaks, cooldowns, stop-to-liquidation safety, kill switch state.",
     ["daily_loss_limit_pct", "max_daily_loss_action",
      "max_consecutive_losses", "cooldown_after_losses_min", "cooldown_minutes_after_stopout",
      "max_stop_liq_fraction", "kill_switch"]),
    ("fees_costs", "Fees & costs",
     "Fees, slippage, spread/depth gates, reward-to-risk, funding.",
     ["taker_fee", "maker_fee", "slippage_pct", "max_spread_pct", "min_book_depth_multiple",
      "cost_multiple", "min_rr", "expected_move_min_mult", "funding_block_s", "funding_block_rate"]),
    ("rule_engine", "Rule engine",
     "Entry filters, volatility sanity, ATR stop/target construction, scoring.",
     ["max_data_age_s", "atr_ratio_range", "min_adx",
      "pullback_rsi_long", "pullback_rsi_short", "min_rel_vol",
      "stop_atr_mult", "target_atr_mult", "cost_move_atr_mult",
      "swing_lookback", "swing_buffer_atr", "min_swing_atr",
      "min_score", "daily_trend_conflict_penalty",
      "rules_only_min_score", "rules_only_size_factor"]),
    ("position_monitoring", "Position monitoring",
     "Breakeven, trailing, time stop, invalidation. Stops only ever tighten.",
     ["breakeven_trigger_r", "trail_atr_mult", "time_stop_min", "time_stop_min_r",
      "invalidation_use_momentum"]),
    ("data_service", "Data service",
     "Warmup and reconnect safety.",
     ["warmup_candles", "ws_max_reconnect_gap_s", "data_source", "data_dir", "recorder_status_path", "recorder_stale_s", "recorder_wait_s", "recorder_revalidate_min", "rest_weight_budget_per_min"]),
    ("agent_layer", "Agent layer",
     "Agent on/off, advisory, cadence, LLM budgets, profit-linked budget.",
     ["agent_enabled", "agent_advisory_mode", "agent_heartbeat_min",
      "max_llm_calls_per_day", "daily_api_budget_usd",
      "routine_model", "daily_review_model", "daily_review_enabled",
      "on_budget_exhausted", "rules_only_on_agent_error",
      "profit_linked_budget_fraction", "profit_linked_budget_floor_usd",
      "profit_linked_budget_ceiling_usd", "starter_budget_usd", "rules_only_if_pnl_negative"]),
    ("skills_memory", "Skills & memory",
     "Versioned skills, shadow/promotion gates, rollback. Humans enable stages; code never advances itself.",
     ["skills_dir", "skill_version",
      "min_trades_for_skill_change", "skill_version_min_sample",
      "skill_shadow_min_days", "skill_shadow_min_trades",
      "skill_auto_rollback_floor", "skill_auto_rollback_window",
      "max_promotions_per_skill_per_day", "max_skill_promotion_stage", "automatic_skill_promotion",
      "skill_bounds", "skill_param_to_config"]),
    ("ai_decision", "AI decision path",
     "rules (legacy) / shadow (record AI, execute rules) / ai_paper (AI proposals, PAPER ONLY). "
     "Risk engine always has final veto; live trading is never enabled by this path.",
     ["decision_mode", "ai_primary_timeframe", "ai_context_timeframes", "ai_entry_timeframe",
      "ai_prompt_version", "ai_model", "ai_proposal_ttl_s", "ai_min_confidence",
      "ai_record_path", "ai_last_candle_dedupe"]),
    ("execution", "Execution",
     "Order type, retries, rate-limit backoff, protection audit, stop/TP order types.",
     ["prefer_limit_entries", "order_retry_max", "rate_limit_backoff_base_s",
      "protection_audit_interval_s", "stop_trigger", "stop_order_type", "take_profit_order_type"]),
    ("api_keys", "API credentials (write-only)",
     "These two inputs follow the environment set on the dashboard: testnet keys when TESTNET, live keys when LIVE. "
     "Saved only to the local gitignored secrets JSON, never to config; leave empty to keep what is stored.",
     ["binance_api_key", "binance_api_secret"]),
]

# ---------- simple view: the few inputs an operator actually needs, grouped by purpose ----------
# Everything else stays reachable under "Advanced" (collapsed in the page) with safe defaults.
BASIC_SECTIONS = [
    ("basic_market", "What to trade",
     "Which coins are traded. The testnet/live switch is on the dashboard.",
     ["symbols"]),
    ("basic_money", "Money",
     "How much the bot may ever use, and how much margin each trade gets.",
     ["total_capital", "margin_per_trade"]),
    ("basic_risk", "Risk limits",
     "The numbers that cap your losses.",
     ["ui_stop_pct", "max_positions", "daily_loss_limit_pct", "max_daily_loss_action"]),
    ("basic_account", "Leverage & margin mode",
     "Applied on Binance at startup and before every entry. Cross margin risks the whole wallet.",
     ["leverage", "margin_mode"]),
    ("basic_agent", "Agent (optional)",
     "Leave off until the rules-only bot shows an edge after costs.",
     ["agent_enabled", "daily_api_budget_usd"]),
    ("basic_fixed", "Fixed safety (read-only)",
     "Always on. These cannot be changed here.",
     ["position_mode"]),
]
BASIC_SECTION_IDS = frozenset(s[0] for s in BASIC_SECTIONS)
_BASIC_NAMES = {n for s in BASIC_SECTIONS for n in s[3]}

# friendly label / unit for basic fields. `scale`: shown value = config value * scale (percent <-> fraction).
BASIC_META = {
    "symbols": {"label": "Coins (comma-separated)"},
    "total_capital": {"label": "Total capital", "unit": "$"},
    "margin_per_trade": {"label": "Amount per trade (margin)", "unit": "$"},
    "ui_stop_pct": {"label": "Stoploss: max price move per trade", "unit": "% price", "scale": 100},
    "max_positions": {"label": "Max open trades"},
    "daily_loss_limit_pct": {"label": "Daily loss limit", "unit": "% of capital", "scale": 100},
    "max_daily_loss_action": {"label": "When the limit is hit"},
    "agent_enabled": {"label": "Use LLM agent"},
    "daily_api_budget_usd": {"label": "Daily API budget", "unit": "$"},
    "leverage": {"label": "Leverage (5-100x)", "unit": "x"},
    "margin_mode": {"label": "Margin mode (cross risks whole wallet)"},
}

# advanced = the original sections minus the fields moved above (empty sections dropped)
ADVANCED_SECTIONS = [(i, t, d, [n for n in names if n not in _BASIC_NAMES])
                     for i, t, d, names in _FULL_SECTIONS]
ADVANCED_SECTIONS = [x for x in ADVANCED_SECTIONS if x[3]]
SECTIONS = BASIC_SECTIONS + ADVANCED_SECTIONS

# every Config field must appear in exactly one section; fixed ones are read-only
_ALL_FIELDS = {f.name for f in dataclasses.fields(Config)}
_SECTION_FIELDS = [name for _, _, _, names in SECTIONS for name in names]


# ---------- human help for notable fields ----------
FIELD_HELP = {
    "symbols": "Comma-separated, e.g. BTCUSDT,ETHUSDT. Validated vs exchangeInfo + leverage brackets before start.",
    "total_capital": "Max wallet balance the app may use; never exceeded.",
    "margin_per_trade": "UI 'amount per trade' = MARGIN; notional = margin * leverage.",
    "ui_stop_pct": "Max tolerated loss per trade, PRICE fraction (0<x<1). UI shows margin loss = price% * leverage. "
                   "Internal stop is tighter/ATR-based; agent can only tighten.",
    "risk_per_trade_pct": "Fixed risk % of total capital measured at stop.",
    "max_positions": "Max concurrent open positions.",
    "max_margin_fraction": "Max total margin in use as fraction of capital (buffer for adverse moves).",
    "max_same_side": "Cap total same-direction risk (correlated crypto = one bet).",
    "daily_loss_limit_pct": "Daily loss limit as fraction of capital; on hit, max_daily_loss_action + block entries.",
    "max_daily_loss_action": "On daily loss limit: block new entries, or flatten.",
    "max_consecutive_losses": "Consecutive-loss cooldown.",
    "kill_switch": "Runtime kill switch state. Read-only here; use POST /api/kill_switch.",
    "leverage": "Integer 5..100. Sent to Binance before entries; must be supported by the symbol's leverage bracket at planned size.",
    "margin_mode": "isolated (risk capped to position margin) or cross (whole wallet backs positions; much riskier). Sent to Binance.",
    "position_mode": "FIXED one_way.",
    "exchange": "Binance USD-M perpetual futures only.",
    "maint_margin_rate": "Maintenance margin rate; real value per symbol tier.",
    "taker_fee": "Taker fee per side.", "maker_fee": "Maker fee per side.",
    "slippage_pct": "Estimated slippage, fraction of price.",
    "max_spread_pct": "Hard gate: spread < this fraction of price.",
    "min_rr": "Reward:risk >= this AFTER costs.",
    "cost_multiple": "Expected move >= this multiple of round-trip cost.",
    "stop_atr_mult": "Stop distance ~x * ATR(5m) beyond swing.",
    "target_atr_mult": "Initial target ~x * ATR(5m). Must satisfy target >= min_rr*stop and >= cost_move_atr_mult.",
    "cost_move_atr_mult": "Conservative expected move ~x * 5m ATR for cost filter.",
    "min_score": "Candidate score threshold for agent trigger.",
    "rules_only_min_score": "Rules-only fallback: higher score bar.",
    "agent_enabled": "Master switch; default OFF until advisory proves edge. Agent can never edit this.",
    "agent_advisory_mode": "Log decisions, don't trade.",
    "daily_api_budget_usd": "Hard daily LLM API budget cap.",
    "on_budget_exhausted": "Budget exhausted -> rules-only fallback or pause.",
    "automatic_skill_promotion": "Default off; human confirm click OR explicit flag. Code never advances itself.",
    "max_skill_promotion_stage": "Highest stage a human may enable; code never advances itself.",
    "skill_bounds": "Hard min/max bounds agent cannot edit; skills can only set knobs inside.",
    "api_key_env": "Name of env var holding API key (not the key itself).",
    "api_secret_env": "Name of env var holding API secret (not the secret itself).",
    "atr_ratio_range": "Volatility sanity vs own recent average, as two numbers: lo,hi.",
    "decision_mode": "rules = legacy deterministic path. shadow = record AI proposals but execute rules. "
                     "ai_paper = AI proposals execute in PAPER mode only (config rejects it unless paper_trading=true).",
    "ai_primary_timeframe": "Primary decision timeframe used by the analyst (default 15m).",
    "ai_context_timeframes": "Higher-timeframe directional context only (default 1h,4h).",
    "ai_entry_timeframe": "Short timeframe for entry precision; not a separate signal source.",
    "ai_prompt_version": "Recorded with every AI request/response for reproducibility.",
    "ai_model": "Model id used by the unified AI analyst provider.",
    "ai_proposal_ttl_s": "Maximum age of an AI proposal before it is rejected.",
    "ai_min_confidence": "Structural confidence floor (0 = record only; no arbitrary gate).",
    "ai_record_path": "JSONL file for requests, responses, proposals and rejections (empty = off).",
    "ai_last_candle_dedupe": "Analyse once per completed candle, not every loop tick.",
}

_FIELDS_BY_NAME = {f.name: f for f in dataclasses.fields(Config)}


def _kind(f: dataclasses.Field) -> str:
    t = f.type if isinstance(f.type, str) else getattr(f.type, "__name__", str(f.type))
    t = t.strip()
    if t == "bool":
        return "boolean"
    if t == "int":
        return "integer"
    if t == "float":
        return "number"
    if t == "str":
        return "text"
    if t == "dict":
        return "json"
    if t == "tuple":
        return {"symbols": "list", "atr_ratio_range": "pair"}.get(f.name, "list")
    return "text"


def _jsonable(o: Any):
    """dataclass->dict; convert inf/nan floats to None (JSON-safe)."""
    if isinstance(o, float) and (math.isinf(o) or math.isnan(o)):
        return None
    if isinstance(o, dict):
        return {k: _jsonable(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [_jsonable(v) for v in o]
    return o


def _default_of(f: dataclasses.Field):
    if f.default is not dataclasses.MISSING:
        return _jsonable(f.default)
    if f.default_factory is not dataclasses.MISSING:  # type: ignore[misc]
        return _jsonable(f.default_factory())         # type: ignore[misc]
    return None


def _label(name: str) -> str:
    return name.replace("_", " ").strip().title()


def inputs_schema(cfg: Config) -> list[dict]:
    """Sections + fields; `value` = current config value, `default` = Config() default; JSON-safe."""
    out = []
    for sec_id, title, description, names in SECTIONS:
        fields = []
        for name in names:
            if name in CREDENTIAL_FIELDS:
                mode = "testnet" if cfg.testnet else "live"
                which, suffix = CREDENTIAL_FIELDS[name]
                fields.append({
                    "name": name, "label": f"{mode.title()} {suffix}", "kind": "text",
                    "value": "", "default": None, "read_only": False, "secret": True,
                    "write_only": True,
                    "help": "Write-only: stored in the local secrets file, never shown again, never in config. "
                            "Leave empty to keep the currently saved key.",
                })
                continue
            f = _FIELDS_BY_NAME[name]
            kind = _kind(f)
            value = _jsonable(getattr(cfg, name))
            if kind == "list" and isinstance(value, (list, tuple)):
                value = ",".join(str(x) for x in value)
            elif kind == "pair" and isinstance(value, (list, tuple)):
                value = ",".join(str(x) for x in value)
            entry = {
                "name": name,
                "label": _label(name),
                "kind": kind,
                "value": value,
                "default": _default_of(f),
                "read_only": name in READ_ONLY_FIELDS,
                "help": FIELD_HELP.get(name, ""),
            }
            if name in CHOICES:
                entry["choices"] = CHOICES[name]
            entry.update(BASIC_META.get(name, {}))
            fields.append(entry)
        out.append({"id": sec_id, "title": title, "description": description, "fields": fields,
                    "level": "basic" if sec_id in BASIC_SECTION_IDS else "advanced"})
    return out


# ---------- applying submitted values ----------
class _Skip:
    pass


SKIP = _Skip()


def _coerce(f: dataclasses.Field, raw: Any) -> Any:
    """Coerce a raw JSON value to the field type; SKIP = leave unchanged; raises ValueError."""
    kind = _kind(f)
    if raw is None:
        return SKIP
    if isinstance(raw, str):
        s = raw.strip()
        if s == "":
            return SKIP
    else:
        s = raw

    if kind == "boolean":
        return _coerce_bool(f, s)

    if kind == "integer":
        return _coerce_int(f, s)

    if kind == "number":
        return _coerce_number(f, s)

    if kind == "list":
        return _coerce_list(f, s)

    if kind == "pair":
        return _coerce_pair(f, s)

    if kind == "json":
        return _coerce_json(f, s)

    # text
    if not isinstance(s, str):
        s = str(s)
    return s


def _coerce_bool(f: dataclasses.Field, s: Any) -> Any:
    if isinstance(s, bool):
        return s
    if isinstance(s, (int, float)):
        return bool(s)
    if isinstance(s, str) and s.lower() in ("true", "1", "yes", "on"):
        return True
    if isinstance(s, str) and s.lower() in ("false", "0", "no", "off"):
        return False
    raise ValueError(f"{f.name}: not a boolean: {s!r}")


def _coerce_int(f: dataclasses.Field, s: Any) -> Any:
    if isinstance(s, bool):
        raise ValueError(f"{f.name}: not an integer: {s!r}")
    try:
        v = float(s)
    except (TypeError, ValueError):
        raise ValueError(f"{f.name}: not an integer: {s!r}") from None
    if v != int(v):
        raise ValueError(f"{f.name}: not an integer: {s!r}")
    return int(v)


def _coerce_number(f: dataclasses.Field, s: Any) -> Any:
    if isinstance(s, bool):
        raise ValueError(f"{f.name}: not a number: {s!r}")
    try:
        v = float(s)
    except (TypeError, ValueError):
        raise ValueError(f"{f.name}: not a number: {s!r}") from None
    if math.isnan(v):
        raise ValueError(f"{f.name}: NaN not allowed")
    # 'inf'/'null' handling: explicit inf string allowed for unbounded fields; null -> SKIP above
    return v


def _coerce_list(f: dataclasses.Field, s: Any) -> Any:
    if isinstance(s, str):
        parts = [p.strip() for p in s.replace(";", ",").split(",") if p.strip()]
    elif isinstance(s, (list, tuple)):
        parts = [str(p).strip() for p in s if str(p).strip()]
    else:
        raise ValueError(f"{f.name}: expected comma-separated list")
    return tuple(parts)


def _coerce_pair(f: dataclasses.Field, s: Any) -> Any:
    if isinstance(s, str):
        parts = [p.strip() for p in s.replace(";", ",").split(",") if p.strip()]
    elif isinstance(s, (list, tuple)):
        parts = list(s)
    else:
        raise ValueError(f"{f.name}: expected two numbers lo,hi")
    if len(parts) != 2:
        raise ValueError(f"{f.name}: expected exactly two numbers lo,hi")
    try:
        return (float(parts[0]), float(parts[1]))
    except (TypeError, ValueError):
        raise ValueError(f"{f.name}: expected two numbers lo,hi") from None


def _coerce_json(f: dataclasses.Field, s: Any) -> Any:
    if isinstance(s, str):
        try:
            return json.loads(s)
        except json.JSONDecodeError as e:
            raise ValueError(f"{f.name}: invalid JSON: {e}") from None
    if isinstance(s, (dict, list)):
        return s
    raise ValueError(f"{f.name}: expected JSON object/array")


def extract_credentials(cfg: Config, values: dict) -> dict:
    """Pull write-only credential fields from a submitted form into canonical secrets names.

    The mode comes from the current config (set on the dashboard), so credentials are always stored
    under the active environment.
    """
    raw_testnet = values.get("testnet", cfg.testnet)
    if isinstance(raw_testnet, str):
        raw_testnet = raw_testnet.strip().lower() in ("true", "1", "yes", "on")
    mode = "testnet" if bool(raw_testnet) else "live"
    canon_key, canon_secret = MODE_SECRETS[mode]
    out = {}
    for name, (which, _label) in CREDENTIAL_FIELDS.items():
        v = values.get(name)
        if isinstance(v, str) and v.strip():
            out[canon_key if which == "api_key" else canon_secret] = v.strip()
    return out


def apply_overrides(cfg: Config, values: dict) -> tuple[Config | None, list[str]]:
    """Build a NEW validated Config from `cfg` + submitted `values`. NOTHING applied on any problem."""
    problems: list[str] = []
    if not isinstance(values, dict):
        return None, ["values must be a JSON object mapping config field -> value"]

    kwargs: dict[str, Any] = {}
    for key, raw in values.items():
        if key in CREDENTIAL_FIELDS:
            continue                              # handled by extract_credentials (write-only)
        if key not in _FIELDS_BY_NAME:
            problems.append(f"unknown config field: {key}")
            continue
        if key in READ_ONLY_FIELDS:
            problems.append(f"{key} is read-only / fixed safety and cannot be changed from this page")
            continue
        try:
            v = _coerce(_FIELDS_BY_NAME[key], raw)
        except ValueError as e:
            problems.append(str(e))
            continue
        if v is SKIP:
            continue
        kwargs[key] = v

    if problems:
        return None, problems

    try:
        new_cfg = dataclasses.replace(cfg, **kwargs)        # __post_init__ -> validate_consistency()
    except (ConfigError, TypeError, ValueError) as e:
        return None, problems + [str(e)]

    # belt & braces: re-validate the fully merged config
    try:
        new_cfg.validate_consistency()
    except ConfigError as e:
        return None, problems + [str(e)]

    from fta.ui import validate_inputs
    problems += validate_inputs(new_cfg)
    if problems:
        return None, problems
    return new_cfg, problems


def sync_app(app, new_cfg: Config) -> None:
    """Point a live `Application` (and risk/execution/broker/budget) at the new config object."""
    if app is None:
        return
    app.cfg = new_cfg
    risk = getattr(app, "risk", None)
    if risk is not None and hasattr(risk, "cfg"):
        risk.cfg = new_cfg
    ex = getattr(app, "execution", None)
    if ex is not None:
        if hasattr(ex, "cfg"):
            ex.cfg = new_cfg
        broker = getattr(ex, "b", None) or getattr(ex, "broker", None)
        if broker is not None and hasattr(broker, "cfg"):
            broker.cfg = new_cfg
            # keep the endpoint aligned with testnet; live still requires keys + explicit
            # non-testnet + startup checks + go-live gates (never silently weakened here)
            try:
                from fta.binance import TESTNET_BASE, LIVE_BASE, WS_TESTNET, WS_LIVE
                if hasattr(broker, "base"):
                    broker.base = TESTNET_BASE if new_cfg.testnet else LIVE_BASE
                if hasattr(broker, "ws_base"):
                    broker.ws_base = WS_TESTNET if new_cfg.testnet else WS_LIVE
                # switch credentials with the endpoint (testnet and live keys are separate)
                refresher = getattr(broker, "refresh_credentials", None)
                if callable(refresher):
                    refresher()
            except Exception:                     # noqa: BLE001
                from fta.log import exception
                exception("could not switch broker endpoint/credentials")
            # Apply the human-set leverage/margin mode on the exchange right away. Best-effort:
            # `execution.setup_symbol` is also called before every entry and at startup, so a
            # rejected change (e.g. position open) is enforced again there.
            try:
                setup = getattr(ex, "setup_symbol", None)
                if callable(setup):
                    for sym in (getattr(new_cfg, "symbols", ()) or ()):
                        setup(sym)
            except Exception:                     # noqa: BLE001
                from fta.log import exception
                exception("could not apply leverage/margin mode on exchange (will retry at startup/entry)")
    budget = getattr(app, "budget", None)
    if budget is not None:
        for attr, field_name in (
            ("daily_cap_usd", "daily_api_budget_usd"),
            ("max_calls_per_day", "max_llm_calls_per_day"),
            ("on_exhausted", "on_budget_exhausted"),
            ("starter_budget_usd", "starter_budget_usd"),
            ("profit_linked_fraction", "profit_linked_budget_fraction"),
            ("floor_usd", "profit_linked_budget_floor_usd"),
            ("ceiling_usd", "profit_linked_budget_ceiling_usd"),
        ):
            if hasattr(budget, attr):
                setattr(budget, attr, getattr(new_cfg, field_name))


def public_view(cfg: Config) -> dict:
    """JSON-safe full config (inf/nan -> None)."""
    return _jsonable(dataclasses.asdict(cfg))
