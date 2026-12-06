"""Fixed, human-written risk code (design doc 7). The agent cannot import or modify this.

Risk manager validates EVERY decision from BOTH the rule engine and the agent,
and has final veto. No order placement/sizing lives in agent-writable code.
"""
from __future__ import annotations

import math
import threading
from dataclasses import dataclass, field
from typing import Optional

from fta.config import Config, SymbolInfo


@dataclass
class Sizing:
    qty: float; notional: float; margin: float; risk_usd: float


@dataclass
class RiskState:
    realized_pnl_today: float = 0.0
    consecutive_losses: int = 0
    kill_switch: bool = False
    api_budget_exhausted: bool = False
    positions: list = field(default_factory=list)   # [{"side","margin","symbol","risk_usd"...}]
    symbols_in_cooldown: dict = field(default_factory=dict)  # symbol -> until_ts
    cooldown_until: float = 0.0                       # bot-wide loss-streak cooldown; resumable after; req3
    day_start_capital: Optional[float] = None
    halted: bool = False                            # unexpected mismatch -> halt entries + alert


# ---------------- tick rounding ----------------
def round_tick(price: float, tick: float, mode: str = "nearest") -> float:
    if not tick or tick <= 0:
        return price
    q = price / tick
    if mode == "down":
        n = math.floor(q + 1e-9)
    elif mode == "up":
        n = math.ceil(q - 1e-9)
    else:
        n = round(q)
    return round(n * tick, 12)


def round_stop(price: float, side: str, tick: float) -> float:
    """Round a stop CONSERVATIVELY (never reduce distance to price): long->down, short->up."""
    return round_tick(price, tick, "down" if side == "long" else "up")


def round_qty(qty: float, step: float) -> float:
    if not step or step <= 0:
        return qty
    return math.floor(qty / step + 1e-9) * step


# ---------------- liquidation ----------------
def liquidation_price(entry: float, side: str, cfg: Config, maint_margin_rate: Optional[float] = None) -> float:
    """Estimated liquidation price, isolated margin (design doc 2). Conservative approx;
    ignores fees/funding; real per-symbol bracket maintenance rate overrides at runtime."""
    mmr = cfg.maint_margin_rate if maint_margin_rate is None else maint_margin_rate
    d = 1 / cfg.leverage - mmr                 # underestimates distance -> safe
    return entry * (1 - d) if side == "long" else entry * (1 + d)


def liquidation_distance(entry: float, side: str, cfg: Config, maint_margin_rate: Optional[float] = None) -> float:
    return abs(entry - liquidation_price(entry, side, cfg, maint_margin_rate))


# ---------------- sizing (design doc 5.7, 7) ----------------
def size_position(entry: float, stop: float, side: str, cfg: Config,
                  min_notional: float = 5.0, step: float = 0.001,
                  tick: Optional[float] = None, filters: Optional[SymbolInfo] = None,
                  risk_factor: float = 1.0, capital: Optional[float] = None,
                  margin_cap: Optional[float] = None) -> "Sizing | str":
    """Position size = risk per trade / stop-distance fraction. Never chosen freely; never widens a stop.

    Returns Sizing or a rejection-reason string. `filters` (per-symbol exchange
    info incl. leverage bracket) overrides hardcoded min_notional/step/tick.
    """
    if entry <= 0:
        return "bad_entry"
    if side not in ("long", "short"):
        return "bad_side"
    if filters is not None:
        min_notional = filters.min_notional
        step = filters.lot_step
        tick = filters.tick_size if tick is None else tick
        if not filters.tradable():
            return "symbol_not_tradable"
        if filters.supports_leverage < cfg.leverage:
            return "leverage_bracket_unsupported"
    mmr = filters.maint_margin_rate if filters is not None else cfg.maint_margin_rate

    # round stop conservatively to tick, then VALIDATE (reject, never widen)
    if tick:
        stop = round_stop(stop, side, tick)

    if (side == "long" and stop >= entry) or (side == "short" and stop <= entry):
        return "stop_wrong_side"
    dist = abs(entry - stop)
    frac = dist / entry
    if frac <= 0:
        return "stop_wrong_side"
    # max stop distance = min(UI stoploss, 40% of distance to liquidation); reject not clamp (doc 2/5.7)
    if frac > cfg.ui_stop_pct + 1e-12:
        return "stop_exceeds_ui_cap"
    if dist > cfg.max_stop_liq_fraction * liquidation_distance(entry, side, cfg, mmr) + 1e-12:
        return "stop_too_close_to_liquidation"

    capital = cfg.total_capital if capital is None else capital
    risk_usd_target = capital * cfg.risk_per_trade_pct * risk_factor
    notional = risk_usd_target / frac                                  # risk per trade / stop frac
    margin_limit = (cfg.margin_per_trade if margin_cap is None else margin_cap) * cfg.leverage
    notional = min(notional, margin_limit, capital)                    # margin <= UI cap; never exceed total capital

    qty = round_qty(notional / entry, step)
    if qty <= 0:
        return "below_min_notional"
    actual_notional = qty * entry
    if actual_notional < min_notional - 1e-12:
        return "below_min_notional"
    # leverage bracket: refuse coins that cannot do `leverage` at planned size (doc 2)
    if filters is not None:
        if actual_notional > filters.max_notional_for_leverage + 1e-9:
            return "leverage_bracket_notional_cap"
        if actual_notional / cfg.leverage > (cfg.margin_per_trade if margin_cap is None else margin_cap) + 1e-9:
            return "margin_cap"
    n = qty * entry
    risk_usd = qty * dist
    return Sizing(qty=qty, notional=n, margin=n / cfg.leverage, risk_usd=risk_usd)


def recheck_stop(entry: float, new_stop: float, side: str, cfg: Config,
                 maint_margin_rate: Optional[float] = None, price: Optional[float] = None,
                 management: bool = False) -> Optional[str]:
    """Re-validate a (tighter) stop after agent input / trailing. Tightening only reduces risk.
    req8: for MANAGEMENT, compare against CURRENT PRICE, not entry; breakeven-plus stops are ACCEPTED.
    - wrong-side rejection: for `enter`, stop must be on losing side of ENTRY; for management, stop must
      not cross current PRICE; breakeven+ (long stop >= entry, short stop <= entry) is valid.
    - UI-cap + liquidation checks apply only to the LOSING side of entry."""
    if price is not None:
        # management: reject only if stop would cross current price
        if (side == "long" and new_stop >= price) or (side == "short" and new_stop <= price):
            return "stop_wrong_side"
    elif not management:
        # entry validation: stop on losing side of entry
        if (side == "long" and new_stop >= entry) or (side == "short" and new_stop <= entry):
            return "stop_wrong_side"
    # else (management without price): breakeven-plus accepted; no entry-side rejection
    dist = abs(entry - new_stop)
    losing_side = (side == "long" and new_stop < entry) or (side == "short" and new_stop > entry)
    if dist / entry > cfg.ui_stop_pct + 1e-12 and losing_side:
        return "stop_exceeds_ui_cap"
    # stop must still sit inside liquidation (max 40% of distance); only relevant while on losing side
    if losing_side and dist > cfg.max_stop_liq_fraction * liquidation_distance(entry, side, cfg, maint_margin_rate) + 1e-12:
        return "stop_too_close_to_liquidation"
    return None


# ---------------- open-position checks (design doc 7) ----------------
def _day_key(now=None):
    import time as _t
    return _t.strftime("%Y-%m-%d", _t.gmtime((now if now is not None else _t.time())))


def can_open(state: RiskState, side: str, margin: float, cfg: Config, symbol: Optional[str] = None,
             now: Optional[float] = None) -> Optional[str]:
    """Returns None if allowed, else a reason. Risk manager can always veto."""
    if state.kill_switch or cfg.kill_switch:
        return "kill_switch"
    if state.halted:
        return "halted_mismatch"
    if state.api_budget_exhausted:
        return "api_budget_exhausted"
    if state.realized_pnl_today <= -cfg.daily_loss_limit_pct * cfg.total_capital:
        return "daily_loss_limit"
    if state.consecutive_losses >= cfg.max_consecutive_losses:
        # cooldown is TIME-LIMITED; bot/symbol can resume after `cooldown_until` (req3), not sticky
        if now is None or now < state.cooldown_until:
            return "loss_streak_cooldown"
    if symbol is not None:
        until = state.symbols_in_cooldown.get(symbol)
        if until is not None and (now is None or now < until):
            return "symbol_cooldown"
        # same-symbol conflict: already have an open position on this symbol -> reject (one-way; no silent overwrite/netting)
        if any(p.get("symbol") == symbol for p in state.positions):
            return "symbol_already_open"
    if len(state.positions) >= cfg.max_positions:
        return "max_positions"
    same_side_margin = sum(p["margin"] for p in state.positions if p["side"] == side)
    if sum(p["side"] == side for p in state.positions) >= cfg.max_same_side:
        return "max_same_side"
    # same-direction exposure: correlated crypto = one bet; cap total same-direction risk (doc 7)
    if same_side_margin + margin > cfg.max_margin_fraction * cfg.total_capital + 1e-9:
        return "max_same_direction_exposure"
    total_margin = sum(p["margin"] for p in state.positions) + margin
    if total_margin > cfg.max_margin_fraction * cfg.total_capital + 1e-9:
        return "max_margin_in_use"
    if total_margin > cfg.total_capital + 1e-9:                 # never exceed total capital
        return "total_capital_exceeded"
    return None


class RiskManager:
    """Fixed risk manager. Checks every decision from rule engine AND agent; final veto."""

    def __init__(self, cfg: Config, state: Optional[RiskState] = None, persist_path: Optional[str] = None):
        self.cfg = cfg
        self.state = state or RiskState(day_start_capital=cfg.total_capital)
        # persistence + restart recovery (fail-safe; never silently reset safety; no strategy/risk param change)
        self.persist_path: Optional[str] = persist_path
        self._persist_lock = threading.Lock()
        self.persist_failed = False            # last persist attempt failed; NOT silently interpreted as success
        self.restored = False                  # True after a successful restore() of an existing critical state file
        self._restoring = False                # suppress auto-persist while applying a restored snapshot

    # entries
    def check_open(self, symbol: str, side: str, sizing, now: Optional[float] = None) -> Optional[str]:
        margin = sizing.margin if isinstance(sizing, Sizing) else float(sizing)
        return can_open(self.state, side, margin, self.cfg, symbol=symbol, now=now)

    def check_agent_decision(self, decision: dict, proposal, sizing: Optional[Sizing] = None,
                             now: Optional[float] = None) -> Optional[str]:
        """Re-validate an agent 'enter' against current state; agent can't bypass risk."""
        if decision.get("action") != "enter":
            return None
        side = decision.get("side", proposal.side)
        sizing = sizing or proposal.sizing
        # re-check stop after agent tightening
        sp = decision.get("stop_price", proposal.stop)
        if (err := recheck_stop(proposal.entry, sp, side, self.cfg)):
            return err
        return self.check_open(proposal.symbol, side, sizing, now=now)

    # state updates
    def on_fill_open(self, symbol: str, side: str, margin: float, risk_usd: float = 0.0):
        self.state.positions.append({"symbol": symbol, "side": side, "margin": margin, "risk_usd": risk_usd})
        self._auto_persist()

    def on_close(self, pnl_usd: float, symbol: Optional[str] = None, now: Optional[float] = None):
        self.state.realized_pnl_today += pnl_usd
        # remove one matching open position
        for i, p in enumerate(self.state.positions):
            if symbol is None or p.get("symbol") == symbol:
                self.state.positions.pop(i); break
        if pnl_usd < 0:
            self.state.consecutive_losses += 1
            until = (now or 0) + self.cfg.cooldown_after_losses_min * 60
            if symbol is not None and self.state.consecutive_losses >= self.cfg.max_consecutive_losses:
                self.state.symbols_in_cooldown[symbol] = until
            if self.state.consecutive_losses >= self.cfg.max_consecutive_losses:
                self.state.cooldown_until = until           # bot-wide streak cooldown; resumable (req3)
        else:
            self.state.consecutive_losses = 0
        # daily loss limit -> kill switch for the day (doc 7, 11)
        if self.state.realized_pnl_today <= -self.cfg.daily_loss_limit_pct * self.cfg.total_capital:
            self.state.kill_switch = True
        self._auto_persist()                                  # persist after every relevant state transition

    def kill(self):
        self.state.kill_switch = True
        self._auto_persist()

    def set_api_budget_exhausted(self, exhausted: bool):
        """Persist API-budget exhaustion so it survives restart; blocks new entries while set (can_open)."""
        self.state.api_budget_exhausted = bool(exhausted)
        self._auto_persist()

    # ---------------- persistence + restart recovery (fail-safe; never silently reset safety) ----------------
    def persist(self, path: Optional[str] = None) -> bool:
        """Atomically persist risk-control state. Returns True ONLY on verified success; a persistence failure is
        NOT silently interpreted as successful persistence (persist_failed=True + halted + kill + log).
        `positions` NOT persisted here (PaperBroker + execution.reconcile + rebuild_positions own exposure).
        No `RiskState` reset here; atomic tmp+os.replace; concurrency-safe via lock; no DB migration."""
        import json, os
        target = path or self.persist_path
        if not target:
            return False                                  # nothing to persist to; caller did not request persistence
        data = {"realized_pnl_today": self.state.realized_pnl_today, "consecutive_losses": self.state.consecutive_losses,
                "kill_switch": self.state.kill_switch, "halted": self.state.halted, "api_budget_exhausted": self.state.api_budget_exhausted,
                "cooldown_until": self.state.cooldown_until, "symbols_in_cooldown": dict(self.state.symbols_in_cooldown),
                "day_start_capital": self.state.day_start_capital, "day": _day_key()}
        with self._persist_lock:
            try:
                os.makedirs(os.path.dirname(os.path.abspath(target)) or ".", exist_ok=True)
                tmp = target + ".tmp"
                with open(tmp, "w", encoding="utf-8") as f:
                    json.dump(data, f); f.flush(); os.fsync(f.fileno())
                os.replace(tmp, target)                   # atomic rename; never partial
                self.persist_failed = False
                return True
            except Exception as e:  # noqa: BLE001
                self.persist_failed = True
                self.state.halted = True; self.state.kill_switch = True   # fail closed; not silently successful
                try:
                    from fta.log import error; error(f"risk persist failed; halt + NOT reported successful: {e}")
                except Exception: pass
                # best-effort remove partial temp; never leave a half-written file as authoritative
                try:
                    if os.path.exists(target + ".tmp"): os.remove(target + ".tmp")
                except Exception: pass
                return False

    def safe_persist(self, path: Optional[str] = None) -> bool:
        """Alias; never raises. Returns whether persistence is verified."""
        try:
            return self.persist(path)
        except Exception:  # noqa: BLE001
            self.persist_failed = True; self.state.halted = True; self.state.kill_switch = True; return False

    def _auto_persist(self) -> None:
        if self.persist_path and not self._restoring:
            self.safe_persist()

    def restore(self, path: str, *, now: Optional[float] = None) -> bool:
        """Restore risk-control state BEFORE any trading decision. On restart restores daily-loss/kill/streak/cooldown/
        api_budget/halted (not silently reset). Same-day only; a new UTC day -> existing `new_day` semantics ONCE
        (not applied twice). Positions NOT restored here (PaperBroker + reconcile + rebuild_positions own exposure).
        ABSENT file -> safe first-time init (False, not halted, nothing reset). CORRUPTED/unreadable/invalid ->
        fail closed (halted + kill_switch). `persist_failed` not relevant on read. `restored` set on success."""
        import json
        self._restoring = True
        try:
            try:
                with open(path, encoding="utf-8") as f:
                    data = json.load(f)
            except FileNotFoundError:
                # explicit + safe first-time initialization; not a silent reset; not a halt; nothing else cleared
                self.restored = False
                return False
            if not isinstance(data, dict):
                raise ValueError("not a dict")
            saved_day = data.get("day"); today = _day_key(now)
            if saved_day != today:
                # day rollover: apply EXISTING `new_day` semantics exactly once; do NOT then apply stale saved fields
                self.new_day()
                # `new_day` clears daily-loss/kill/streak/cooldowns but NOT api-budget; restore api-budget exhaustion
                self.state.api_budget_exhausted = bool(data.get("api_budget_exhausted", False))
                if data.get("day_start_capital") is not None:
                    self.state.day_start_capital = float(data["day_start_capital"])
                self.restored = True
                return True
            self.state.realized_pnl_today = float(data.get("realized_pnl_today", 0.0))
            self.state.consecutive_losses = int(data.get("consecutive_losses", 0))
            self.state.kill_switch = bool(data.get("kill_switch", False))         # restored kill cannot silently reset
            self.state.halted = bool(data.get("halted", False))                   # restored halt cannot silently reset
            self.state.api_budget_exhausted = bool(data.get("api_budget_exhausted", False))
            self.state.cooldown_until = float(data.get("cooldown_until", 0.0))
            sc = data.get("symbols_in_cooldown", {}) or {}
            if not isinstance(sc, dict): raise ValueError("symbols_in_cooldown not a mapping")
            self.state.symbols_in_cooldown = {str(k): float(v) for k, v in sc.items()}
            if data.get("day_start_capital") is not None:
                self.state.day_start_capital = float(data["day_start_capital"])
            # never weaken daily-loss protection on restore
            if self.state.realized_pnl_today <= -self.cfg.daily_loss_limit_pct * self.cfg.total_capital:
                self.state.kill_switch = True
            self.restored = True
            return True
        except Exception as e:  # noqa: BLE001
            # corrupted / unreadable / invalid CRITICAL risk state -> fail closed; NOT silently reset to safe-looking defaults
            self.state.halted = True; self.state.kill_switch = True
            self.restored = False
            try:
                from fta.log import error; error(f"risk restore failed; halt + kill; NOT silently reset: {e}")
            except Exception: pass
            return False
        finally:
            self._restoring = False

    def rebuild_positions(self, positions: list) -> int:
        """Rebuild RiskState exposure from the AUTHORITATIVE broker open-position list (after restart + reconcile).
        Never understates exposure; dedupes; does NOT touch kill_switch/halted/daily loss/streak/cooldowns;
        closed positions not resurrected; no duplicate positions; repeated rebuilds idempotent."""
        out = []; seen = set()
        for p in (positions or []):
            if not isinstance(p, dict): continue
            sym = p.get("symbol")
            if sym in seen: continue                          # no duplicate positions
            seen.add(sym)
            margin = p.get("margin", 0.0)
            try: margin = float(margin)
            except Exception: margin = 0.0
            if margin < 0 or not math.isfinite(margin): margin = 0.0
            side = p.get("side"); side = side if side in ("long","short") else "long"
            out.append({"symbol": sym, "side": side, "margin": margin, "risk_usd": float(p.get("risk_usd", 0.0) or 0.0),
                        "has_stop": bool(p.get("has_stop", False))})
        self.state.positions = out                            # replace; not merge -> cannot duplicate or understate
        self._auto_persist()
        return len(out)

    def new_day(self, day_start_capital: Optional[float] = None):
        """DAILY RESET (req3): clear kill switch + daily loss + streak + cooldowns so bot/symbol can resume next day."""
        self.state.kill_switch = False
        self.state.realized_pnl_today = 0.0
        self.state.consecutive_losses = 0
        self.state.cooldown_until = 0.0
        self.state.symbols_in_cooldown = {}
        self.state.halted = False
        if day_start_capital is not None:
            self.state.day_start_capital = day_start_capital
        self._auto_persist()                                  # persist rollover; existing new_day semantics preserved

    reset_daily = new_day

    def halt(self):
        """Unexpected position/balance mismatch: halt entries, alert user (doc 11)."""
        self.state.halted = True
        self._auto_persist()
