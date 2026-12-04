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
                 budget: Optional[BudgetGuard] = None, symbol_info: Optional[dict] = None, memory=None):
        self.cfg = cfg
        self.execution = execution
        self.memory = memory
        if memory is not None and getattr(self.execution, "memory", None) is None:
            self.execution.memory = memory          # persistent SQLite -> known own across restart (req1)
        self.risk = risk or RiskManager(cfg)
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
        """Reconcile BEFORE any action; verify configured margin mode + leverage + one-way; validate symbols."""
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
        # startup reconciliation (doc 8): rebuild state, orphan stops, mismatch -> halt + alert
        issues = self.execution.reconcile(known_symbols=list(self.cfg.symbols),
                                          stop_price_for=lambda p: self._protective_stop(p),
                                          on_mismatch=self._on_mismatch)
        # minimum capital check (doc 10)
        cap = minimum_capital_required(self.cfg, self._first_symbol_info(), daily_agent_cost_usd)
        if not cap["sufficient_capital"]:
            problems.append("insufficient minimum capital (doc 10)")
        ok = not problems and not issues and not self.risk.state.halted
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
                "problems": problems, "reconciliation_issues": issues,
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

    def apply_daily_loss_action(self):
        """Daily loss limit hit: close/protect per setting, disable entries until next day (doc 11)."""
        if self.risk.state.kill_switch:
            if self.cfg.max_daily_loss_action == "flatten":
                self.execution.emergency_flatten_all()
