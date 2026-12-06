"""Application wiring + startup safety (design doc 4, 7, 8, 10, 11, 12).

Build order (doc 12): (1) data + backtester, (2) cheap engine on testnet,
(3) execution + risk on testnet rule-engine-only, (4) agent in ADVISORY mode
(logs, doesn't trade; must improve expectancy after its own API cost or stays
off), (5) tiny live capital with tightest limits, then increase gradually.
Never skip a gate. A rules-only robust bot beats an untested agent bot.

This module does NOT require Binance keys to import; live trading requires keys
(provided later) + explicit non-testnet confirmation + passed startup checks.
"""
from __future__ import annotations

from typing import Optional

from fta.config import Config, SymbolInfo, DEFAULT_MIN_NOTIONAL
from fta.risk import RiskManager
from fta.execution import ExecutionService
from fta.agent import BudgetGuard
from fta.ui import validate_inputs, stoploss_preview


def minimum_capital_required(cfg: Config, symbol_info: Optional[SymbolInfo], daily_agent_cost_usd: float,
                             realistic_daily_edge_frac: float = 0.001) -> dict:
    """Minimum capital from NUMBERS, not a guess (doc 10). Required capital must support:
    (a) exchange minimum notional at the stop-based position size,
    (b) a daily loss limit large enough to be meaningful but still survivable,
    (c) measured daily cost of running the agent. If daily agent cost is large vs
        realistic daily edge on the capital, capital is too small -> run rules-only.
    """
    min_notional = symbol_info.min_notional if symbol_info else DEFAULT_MIN_NOTIONAL
    # (a) stop-based size: notional = risk / stop_frac; need notional>=min_notional AND margin=notional/L
    #     with notional ~ margin_per_trade*L; smallest margin to place min notional:
    min_margin_for_notional = min_notional / cfg.leverage
    # plus margin per trade actually used, and total margin buffer
    need_margin = max(cfg.margin_per_trade, min_margin_for_notional)
    min_capital_notional = need_margin / max(cfg.max_margin_fraction, 1e-9)
    # (b) daily loss limit meaningful but survivable: limit*capital >= a few min-notional round trips
    daily_loss_capital = (3 * min_notional * cfg.taker_fee * 2) / max(cfg.daily_loss_limit_pct, 1e-9)
    # (c) agent cost vs realistic edge
    capital_for_agent = daily_agent_cost_usd / realistic_daily_edge_frac if realistic_daily_edge_frac > 0 else float("inf")
    required = max(min_capital_notional, daily_loss_capital)
    rules_only_recommended = daily_agent_cost_usd >= capital_for_agent * realistic_daily_edge_frac * 0.5 or \
        daily_agent_cost_usd > max(required * realistic_daily_edge_frac, 0.0)
    return {
        "required_capital_usd": round(required, 2),
        "have_capital_usd": cfg.total_capital,
        "sufficient_capital": cfg.total_capital >= required,
        "rules_only_recommended": rules_only_recommended,     # agent cost too large vs edge -> rules-only (doc 10)
        "components": {"min_notional_at_stop_size": round(min_capital_notional, 2),
                       "daily_loss_survivable": round(daily_loss_capital, 2),
                       "agent_cost_vs_edge": round(capital_for_agent, 2)},
    }


def api_key_safety(cfg: Config) -> list:
    """API key safety (doc 7): trade permission only, no withdrawals, IP whitelist; keys never reach agent."""
    notes = []
    # keys are read from env by the broker adapter; never stored in Config; agent code has no access.
    # optional local gitignored fta_secrets.json only populates env (fta.secrets); env vars take precedence.
    notes.append("trade permission ONLY; disable withdrawals on the Binance API key")
    notes.append("IP-whitelist the key to this host")
    notes.append("keys read from env; never in trading config (fta_config.json / Config) / notes / logs / agent sandbox")
    notes.append("optional LOCAL gitignored fta_secrets.json (chmod 600, fta.secrets) only populates env; "
                 "never returned/logged/sent to agent; existing env vars take precedence; env-only still works")
    if getattr(cfg, "paper_trading", False):
        notes.append("PAPER MODE: no real orders are sent; trades are simulated on live market data "
                     "and recorded internally (results are not exchange fills)")
    elif not cfg.testnet:
        notes.append("LIVE MODE: real money; confirm startup checks and that LIVE keys are saved "
                     "(testnet toggle in GUI switches endpoint + credentials together)")
    return notes


class Application:
    """Wires data -> rule engine -> agent -> risk -> execution. One-way data flow; risk has final veto."""

    def __init__(self, cfg: Config, execution: ExecutionService, risk: Optional[RiskManager] = None,
                 budget: Optional[BudgetGuard] = None, symbol_info: Optional[dict] = None, memory=None,
                 risk_state_path: Optional[str] = None):
        self.cfg = cfg
        self.execution = execution
        self.memory = memory
        if memory is not None and getattr(self.execution, "memory", None) is None:
            self.execution.memory = memory          # persistent SQLite -> known own across restart (req1)
        self.risk = risk or RiskManager(cfg)
        # RiskManager persistence in the REAL lifecycle; separate persisted source from PaperBroker + memory.
        # risk_state_path=None -> no risk persistence (unchanged behaviour); production paper app passes a path.
        import os as _os
        self.risk_state_path = risk_state_path or _os.environ.get("FTA_RISK_STATE_PATH") or None
        if self.risk_state_path:
            self.risk.persist_path = self.risk_state_path
        self.budget = budget or BudgetGuard(daily_cap_usd=cfg.daily_api_budget_usd,
                                            max_calls_per_day=cfg.max_llm_calls_per_day,
                                            on_exhausted=cfg.on_budget_exhausted,
                                            starter_budget_usd=cfg.starter_budget_usd,
                                            profit_linked_fraction=cfg.profit_linked_budget_fraction,
                                            floor_usd=cfg.profit_linked_budget_floor_usd,
                                            ceiling_usd=cfg.profit_linked_budget_ceiling_usd)
        self.symbol_info = symbol_info or {}
        self._started = False

    def startup_checks(self, daily_agent_cost_usd: float = 0.0) -> dict:
        """Reconcile BEFORE any action; verify configured margin mode + leverage + one-way; validate symbols.

        RECOVERY ORDERING: (1) PaperBroker already restored at construction; verify not halted ->
        (2) restore RiskManager (kill/daily/streak/cooldown/api_budget/halted; corrupted -> halt; absent -> first-time;
        never silently reset; NOT applying new_day twice) -> (3) execution.reconcile (cannot overwrite kill/daily;
        mismatch/foreign/orphan-unprotectable -> halt; exception -> halt) -> (4) rebuild RiskState exposure from
        authoritative broker open positions (cannot understate; no dup; closed not resurrected) -> (5) verify +
        persist -> only then _started. No new entry before ALL required recovery steps succeed (can_open blocks on
        kill_switch/halted/api_budget + _started). Reconciliation NEVER clears restored kill/daily."""
        recovery = {"broker_restored": None, "risk_restored": None, "reconciled": None,
                    "exposure_rebuilt": None, "persist_ok": None}
        # (1) broker restoration status (PaperBroker restores at build; corrupted -> halted/restore_failed)
        broker = getattr(self.execution, "b", None)
        broker_ok = not (bool(getattr(broker, "halted", False)) or bool(getattr(broker, "restore_failed", False))
                         or bool(getattr(broker, "_persist_failed", False)))
        recovery["broker_restored"] = bool(broker_ok)
        if not broker_ok:
            self.risk.halt()                                 # broker restoration/persistence failed -> safe halt; not silently successful
        # (2) restore RiskManager BEFORE reconciliation + any trading decision
        if self.risk_state_path:
            try:
                recovery["risk_restored"] = bool(self.risk.restore(self.risk_state_path))
            except Exception as e:  # noqa: BLE001
                self.risk.halt(); recovery["risk_restored"] = False
                from fta.log import warn; warn(f"risk restoration failed; halt: {e}")
        # preserve restored safety across reconciliation; reconciliation cannot silently clear kill/daily
        saved_kill = self.risk.state.kill_switch; saved_halt = self.risk.state.halted
        saved_pnl = self.risk.state.realized_pnl_today; saved_api = self.risk.state.api_budget_exhausted
        saved_streak = self.risk.state.consecutive_losses
        # item 1: refuse to start on a config where a candidate is mathematically impossible
        self.cfg.validate_consistency()
        problems = validate_inputs(self.cfg, symbols_validator=lambda s: self._symbol_ok(s))
        # one-way mode + per-symbol configured margin mode/leverage, verify exchange confirms (doc 8)
        paper = bool(getattr(self.cfg, "paper_trading", False))
        one_way_ok = True if paper else self.execution.ensure_one_way()
        broker = getattr(self.execution, "b", None)
        setup_detail = getattr(broker, "last_setup_error", "") if broker is not None else ""
        if not one_way_ok:
            problems.append("could not confirm one-way position mode")
            if setup_detail:
                problems.append(setup_detail)
        syms = list(self.cfg.symbols)
        if paper or len(syms) <= 1:
            setup_results = [(sym, True if paper else self.execution.setup_symbol(sym)) for sym in syms]
        else:
            # independent exchange calls per symbol -> run concurrently (bounded)
            from fta.async_utils import run_concurrently
            setup_results = list(zip(syms, run_concurrently(
                [(self.execution.setup_symbol, (sym,), {}) for sym in syms], max_concurrency=3)))
        for sym, setup_ok in setup_results:
            if not setup_ok:
                problems.append(f"could not confirm {self.cfg.margin_mode} {self.cfg.leverage}x for {sym}")
                broker = getattr(self.execution, "b", None)
                setup_detail = getattr(broker, "last_setup_error", "") if broker is not None else ""
                if setup_detail:
                    problems.append(setup_detail)
        # (3) startup reconciliation (doc 8): rebuild state, orphan stops, mismatch -> halt + alert; never clears safety
        try:
            issues = self.execution.reconcile(known_symbols=list(self.cfg.symbols),
                                              stop_price_for=lambda p: self._protective_stop(p),
                                              on_mismatch=self._on_mismatch)
            recovery["reconciled"] = True
        except Exception as e:  # noqa: BLE001
            issues = [f"reconciliation_error:{e}"]
            self.risk.halt()                                 # reconciliation failure cannot make system appear safe
            recovery["reconciled"] = False
            from fta.log import warn; warn(f"reconciliation failed; halt: {e}")
        # (4) rebuild RiskState exposure from authoritative broker; reconciliation did NOT overwrite kill/daily
        try:
            open_positions = broker.open_positions() if broker is not None and hasattr(broker, "open_positions") else []
            self.risk.rebuild_positions(open_positions)
            recovery["exposure_rebuilt"] = True
        except Exception as e:  # noqa: BLE001
            recovery["exposure_rebuilt"] = False
            self.risk.halt(); from fta.log import warn; warn(f"exposure rebuild failed; halt: {e}")
        # restored safety cannot be silently reset by reconciliation
        if saved_kill or saved_halt or saved_api or saved_pnl <= -self.cfg.daily_loss_limit_pct * self.cfg.total_capital:
            self.risk.state.kill_switch = self.risk.state.kill_switch or saved_kill
            self.risk.state.halted = self.risk.state.halted or saved_halt
            self.risk.state.api_budget_exhausted = self.risk.state.api_budget_exhausted or saved_api
            self.risk.state.realized_pnl_today = saved_pnl if saved_pnl < self.risk.state.realized_pnl_today else self.risk.state.realized_pnl_today
        if saved_streak > self.risk.state.consecutive_losses:
            self.risk.state.consecutive_losses = saved_streak
        # (5) persist recovered state; persistence failure cannot be silently interpreted as successful
        if self.risk_state_path:
            recovery["persist_ok"] = self.risk.safe_persist()
        self._recovery = recovery
        # minimum capital check (doc 10)
        cap = minimum_capital_required(self.cfg, self._first_symbol_info(), daily_agent_cost_usd)
        if not cap["sufficient_capital"]:
            problems.append("insufficient minimum capital (doc 10)")
        ok = (not problems and not issues and not self.risk.state.halted and not self.risk.state.kill_switch
              and broker_ok and not self.risk.persist_failed and recovery["reconciled"] is not False
              and recovery["exposure_rebuilt"] is not False)
        self._started = ok
        from fta.log import info, warn
        (info if ok else warn)(f"startup checks {'passed' if ok else 'FAILED'}: "
                               f"problems={len(problems)} reconciliation={len(issues)} "
                               f"halted={self.risk.state.halted}")
        for p in problems:
            warn(f"startup problem: {p}")
        for i in issues:
            warn(f"reconciliation issue: {i}")
        return {"ok": ok,
                "problems": problems, "reconciliation_issues": issues, "recovery": recovery,
                "minimum_capital": cap, "key_safety": api_key_safety(self.cfg),
                "stoploss_preview": stoploss_preview(self.cfg).__dict__,
                "agent": {"enabled": self.cfg.agent_enabled, "advisory": self.cfg.agent_advisory_mode,
                          "mode": self.budget.mode(self.cfg)}}

    def _symbol_ok(self, symbol: str) -> bool:
        info = self.symbol_info.get(symbol)
        if info is None:
            return True            # adapter will verify vs exchangeInfo at start when keys provided
        return info.tradable() and info.supports_leverage >= self.cfg.leverage

    def _first_symbol_info(self) -> Optional[SymbolInfo]:
        return self.symbol_info.get(self.cfg.symbols[0]) if self.cfg.symbols else None

    def _protective_stop(self, p: dict) -> float:
        """Conservative protective stop for an orphaned position (inside liquidation)."""
        entry = p.get("entry", p.get("mark_price", 0.0)) or 0.0
        sgn = 1 if p["side"] == "long" else -1
        return entry * (1 - sgn * min(self.cfg.ui_stop_pct, 0.01))

    def _on_mismatch(self, issue: str):
        self.risk.halt()           # halt entries + alert user (doc 11)

    def kill_switch(self):
        self.risk.kill()           # mandatory kill switch (doc 2, UI)
        self.execution.kill_switch()  # cancel_all_* + flatten everything, loud (req2)

    def shutdown(self) -> None:
        """Application shutdown: persist risk + (paper) broker state before exit so restart restores correctly.
        Persistence failure is NOT silently interpreted as successful (RiskManager.persist_failed + halted)."""
        if self.risk_state_path:
            self.risk.safe_persist()
        broker = getattr(self.execution, "b", None)
        _persist = getattr(broker, "_persist", None)
        if callable(_persist):
            try:
                _persist()                               # PaperBroker; no-op if no persist_path; not silently successful
            except Exception:
                self.risk.halt()

    def apply_daily_loss_action(self):
        """Daily loss limit hit: close/protect per setting, disable entries until next day (doc 11)."""
        if self.risk.state.kill_switch:
            if self.cfg.max_daily_loss_action == "flatten":
                self.execution.emergency_flatten_all()
