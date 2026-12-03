"""Orchestrator (appended requirement 7.3).

One event loop: data -> situation -> skill selection -> rule engine -> agent (when allowed
by event rules + budget) -> RISK MANAGER (final veto) -> execution -> monitor.
Modes: backtest, testnet_rules_only, testnet_advisory, testnet_agent, live_tiny.
A mode can NEVER skip the risk manager or exchange-side stop. 
POSITION MANAGEMENT stays rule-driven; agent only called for ambiguous cases; allowed agent
actions stay hold/tighten_stop/exit; stops only tighten.
BUDGET GUARD; rules-only fallback. GO-LIVE GATES; human enables each stage; code never advances itself.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from fta.config import Config
from fta.risk import RiskManager
from fta.execution import ExecutionService
from fta.agent import BudgetGuard, Trigger, should_call_agent, run_agent
from fta.rules import evaluate, MarketCtx, Candidate
from fta.monitor import Position, monitor
from fta.situation import build_situation
from fta.skills.registry import SkillRegistry
from fta.skills.selector import select_skill, apply_skill_params, skill_size_factor
from fta.skills import review as skill_review
from fta.alerts import Alerts

MODES = {"backtest", "testnet_rules_only", "testnet_advisory", "testnet_agent", "live_tiny"}


@dataclass
class GoLiveGates:
    """Human enables each stage; code never advances itself (appended req 9)."""
    backtest_positive_unseen: bool = False
    testnet_rules_only_weeks: bool = False       # several weeks, no order-protection failures, clean reconcile
    forced_restart_clean: bool = False           # killed mid-trade + restart + reconcile, no unprotected position
    agent_advisory_improves_after_cost: bool = False  # else agent stays OFF
    human_enabled_stage: str = "testnet_rules_only"   # which stage a human turned on
    tiny_live_approved: bool = False             # human approval for tiny live

    def can_advance_to(self, mode: str) -> bool:
        if mode == "testnet_rules_only":
            return self.backtest_positive_unseen
        if mode == "testnet_advisory":
            return self.backtest_positive_unseen and self.testnet_rules_only_weeks and self.forced_restart_clean
        if mode == "testnet_agent":
            return self.can_advance_to("testnet_advisory") and self.agent_advisory_improves_after_cost
        if mode == "live_tiny":
            return self.can_advance_to("testnet_agent") and self.tiny_live_approved and self.human_enabled_stage == "live_tiny"
        return True


class Runner:
    def __init__(self, cfg: Config, execution: ExecutionService, risk: Optional[RiskManager] = None,
                 agent=None, registry: Optional[SkillRegistry] = None, budget: Optional[BudgetGuard] = None,
                 alerts: Optional[Alerts] = None, mode: str = "testnet_rules_only", memory=None):
        if mode not in MODES:
            raise ValueError(f"unknown mode {mode}")
        self.cfg = cfg; self.mode = mode
        self.execution = execution
        self.risk = risk or RiskManager(cfg)
        self.agent = agent; self.registry = registry
        self.budget = budget or BudgetGuard(daily_cap_usd=cfg.daily_api_budget_usd, on_exhausted=cfg.on_budget_exhausted)
        self.alerts = alerts or Alerts(sink=lambda *_: None)
        self.memory = memory
        if memory is not None and getattr(self.execution, "memory", None) is None:
            self.execution.memory = memory          # persistent SQLite -> known own across restart (req1)
        self.gates = GoLiveGates()
        self._apply_mode()

    def _apply_mode(self):
        # mode sets safe defaults; NEVER weakens fixed safety; NEVER skips risk/execution
        self.agent_enabled = self.cfg.agent_enabled and self.mode in ("testnet_advisory", "testnet_agent", "live_tiny")
        self.advisory = self.mode in ("testnet_advisory",) or self.cfg.agent_advisory_mode
        if self.mode == "testnet_rules_only" or self.mode == "backtest":
            self.agent_enabled = False
        if self.mode == "live_tiny":
            self.advisory = False
            if not self.gates.can_advance_to("live_tiny"):
                raise RuntimeError("go-live gates not satisfied for live_tiny (human-enabled stage required)")

    def set_mode(self, mode: str, human_enabled: bool = False):
        """Human enables each stage; code never advances itself."""
        if mode not in MODES:
            raise ValueError("unknown mode")
        if mode == "live_tiny" and not human_enabled:
            raise RuntimeError("live_tiny requires explicit human enabling + go-live gates")
        self.mode = mode; self._apply_mode()

    # ---------------- one tick per closed 1m candle ----------------
    def tick(self, symbol: str, frames: dict, ctx: MarketCtx, *, filters=None, agent_choice=None,
             extra_size_factor=1.0, skill_perf=None) -> dict:
        state = self.risk.state
        situation = build_situation(symbol, frames, ctx, self.cfg, skill_perf=skill_perf or {})
        # ---- skill selection (appended req 4) ----
        selection = None; used_skill = None; size_factor = 1.0
        if self.registry is not None:
            selection = select_skill(self.registry, situation, agent_choice=agent_choice)
            used_skill = selection.chosen
            size_factor = skill_size_factor(used_skill, situation) * extra_size_factor

        # derive per-skill config; re-validate consistency; cannot touch fixed layer
        eff_cfg = apply_skill_params(self.cfg, used_skill) if used_skill else self.cfg
        rules_only = (not self.agent_enabled) or self.budget.rules_only()

        # ---- rule engine candidate ----
        cand = evaluate(symbol, frames, ctx, state, eff_cfg, filters=filters, rules_only=rules_only)
        if selection is not None and selection.no_trade and selection.reason in ("no_skill_matches",):
            return {"action": "skip", "reason": "no_skill_matches", "situation": situation.to_dict()}
        if not isinstance(cand, Candidate):
            return {"action": "skip", "reason": cand, "situation": situation.to_dict()}

        # ---- agent (only on events; budget; can't bypass risk) ----
        decision = None
        trigger = Trigger.CANDIDATE
        if self.agent_enabled and not rules_only and should_call_agent(trigger, eff_cfg, self.budget):
            from fta.agent import build_packet
            shortlist_ids = [s.id for s in (selection.shortlist if selection else [])]
            packet = build_packet(cand, frames, ctx, regime_result=situation.regime,
                                  open_positions=state.positions, todays_pnl=state.realized_pnl_today,
                                  skill_version=(used_skill.version if used_skill else eff_cfg.skill_version),
                                  skill_notes=(used_skill.guidance if used_skill else ""))
            packet["skill_id"] = used_skill.id if used_skill else None
            packet["shortlisted_skill_ids"] = shortlist_ids
            packet["situation_tags"] = situation.tags
            allowed = shortlist_ids
            rec = run_agent(self.agent, packet, cfg=eff_cfg, budget=self.budget, proposal=cand,
                            trigger=trigger, risk_manager=self.risk, allowed_skill_ids=allowed,
                            on_log=lambda r: self._log_decision(r, situation, used_skill))
            decision = rec.raw if rec.ok else None
            if rec.action == "skip" and not self.advisory:
                return {"action": "skip", "reason": rec.reason, "situation": situation.to_dict()}
            if rec.action == "exit" and not self.advisory:
                return {"action": "skip", "reason": "agent_skip", "situation": situation.to_dict()}

        # ---- RISK MANAGER final veto (never skipped; agent can't bypass) ----
        veto = self.risk.check_open(symbol, cand.side, cand.sizing, now=ctx.now)
        if veto:
            self._veto(symbol, "enter", veto)
            return {"action": "veto", "reason": veto, "situation": situation.to_dict()}

        # ---- execution: no entry complete until exchange-side stop confirmed (never skipped) ----
        if self.advisory:
            return {"action": "advisory_enter", "candidate": cand, "situation": situation.to_dict(),
                    "decision": decision, "size_factor": size_factor}
        ok = self.execution.open_trade(cand)
        if not ok:
            self.alerts.stop_placement_failure(symbol)
            return {"action": "execution_failed", "situation": situation.to_dict()}
        self.risk.on_fill_open(symbol, cand.side, cand.sizing.margin, cand.sizing.risk_usd)
        return {"action": "entered", "candidate": cand, "situation": situation.to_dict(),
                "skill_id": used_skill.id if used_skill else None,
                "skill_version": used_skill.version if used_skill else eff_cfg.skill_version}

    # ---------------- position monitoring (5.8 + appended 7.4) ----------------
    def monitor_position(self, pos: Position, price: float, f5, ctx: MarketCtx, now: float, *,
                         tick=0.0, ambiguous=None, agent_choice=None) -> dict:
        mr = monitor(pos, price, f5, ctx, self.cfg, now=now, state=self.risk.state, tick=tick)
        # emergency exits handled by execution+risk, NOT agent
        if mr.action == "exit":
            self._close(pos, price, mr.reason); return {"action": "exit", "reason": mr.reason}
        if mr.action == "tighten_stop" and mr.new_stop is not None:
            ok = self.execution.update_stop(pos.symbol, pos.side, mr.new_stop, current_stop=pos.stop)   # req2/4
            if ok:
                pos.stop = mr.new_stop                       # commit ONLY on True
                pos.stop_at_breakeven = pos.stop_at_breakeven or mr.reason in ("breakeven_plus_fees",)  # req5
                return {"action": "tighten_stop", "new_stop": mr.new_stop}
            # update_stop failed; halted... keep old OR flattened; handle flatten case
            if not self.execution._has_stop(pos.symbol, pos.side):
                self._close(pos, price, "update_stop_failed_flattened")    # req2 flatten case -> mark closed + record
                return {"action": "exit", "reason": "update_stop_failed_flattened"}
            return {"action": "hold", "reason": "update_stop_failed_keep_old"}
        # only AMBIGUOUS situations escalated to agent; allowed actions hold/tighten_stop/exit; stops only tighten
        if ambiguous and self.agent_enabled and not self.advisory and self.budget.allowed():
            rec = run_agent(self.agent, {"symbol": pos.symbol, "side": pos.side, "entry": pos.entry,
                                         "stop": pos.stop, "target": pos.target, "price": price, "ambiguous": ambiguous},
                            cfg=self.cfg, budget=self.budget, position={"side": pos.side, "stop": pos.stop, "price": price},
                            price=price, trigger=Trigger.OPEN_POSITION_EVENT, risk_manager=self.risk)
            if rec.ok and rec.action == "exit" and not self.advisory:
                self._close(pos, price, "agent_exit"); return {"action": "exit", "reason": "agent_exit"}
            if rec.ok and rec.action == "tighten_stop":
                ns = rec.raw.get("stop_price")
                if ns is not None and ((pos.side == "long" and ns > pos.stop) or (pos.side == "short" and ns < pos.stop)):
                    ok = self.execution.update_stop(pos.symbol, pos.side, ns, current_stop=pos.stop)   # req2
                    if ok:
                        pos.stop = ns                              # commit ONLY on True
                        return {"action": "tighten_stop", "new_stop": ns}
                    if not self.execution._has_stop(pos.symbol, pos.side):
                        self._close(pos, price, "update_stop_failed_flattened")
                        return {"action": "exit", "reason": "update_stop_failed_flattened"}
        return {"action": "hold"}

    def _close(self, pos: Position, price: float, reason: str):
        now_ts = __import__("time").time
        sgn = 1 if pos.side == "long" else -1
        pnl = (price - pos.entry) * sgn * pos.qty
        self.risk.on_close(pnl, symbol=pos.symbol)
        self.execution.flatten(pos.symbol)
        if self.memory is not None:
            self.memory.record_trade(ts_open=pos.opened_ts, ts_close=now_ts(), symbol=pos.symbol, side=pos.side,
                                     entry=pos.entry, exit=price, qty=pos.qty, notional=pos.entry * pos.qty,
                                     margin=pos.margin, stop=pos.stop, target=pos.target, pnl_usd=pnl, fees=0, funding=0,
                                     slippage=0, reason=reason, skill_version=pos.skill_version, stop_path=[pos.stop],
                                     skill_id=getattr(pos, "skill_id", None), situation_tags=[], packet_hash=None, cost_usd=0)

    def _veto(self, symbol, action, reason):
        if self.memory is not None:
            self.memory.record_veto(source="runner", symbol=symbol, action=action, reason=reason)

    def _log_decision(self, rec, situation, skill):
        if self.memory is not None:
            self.memory.record_llm_call(ts=rec.ts, trigger=rec.raw.get("trigger", "candidate") if isinstance(rec.raw, dict) else "candidate",
                                        model=rec.model, packet_hash=rec.packet_hash, prompt_tokens=0, completion_tokens=0,
                                        cost_usd=rec.cost_usd, action=rec.action, output=rec.raw, skill_version=rec.skill_version,
                                        rejected=0 if rec.ok else 1, skill_id=skill.id if skill else None,
                                        situation_tags=situation.tags)

    # ---------------- daily review + skills (appended req 6) ----------------
    def daily_review(self, agent=None, review_input=None, backtest_fn=None, human_confirmed=False):
        if not self.cfg.daily_review_enabled or self.registry is None:
            return {"ok": False, "reason": "disabled"}
        return skill_review.apply_daily_review(agent or self.agent, self.registry, self.cfg, review_input,
                                               backtest_fn=backtest_fn, budget_ok=self.budget.allowed(),
                                               human_confirmed=human_confirmed, alert=self.alerts.skill_auto_rollback)

    # ---------------- user-data stream -> exchange-triggered close + sweep (appended) ----------------
    def handle_user_data(self, event: dict) -> list:
        """Wire exchange-triggered close: ALGO_UPDATE + position-update -> on_position_closed; cancel leftover algo."""
        return self.execution.handle_user_data(event, alert=lambda k, s: self.alerts.emit(k, s))

    def sweep_orphan_algo_orders(self, symbols=None, grace_period_s=5.0, now=None) -> list:
        """Periodic sweep: cancel algo orders on symbols with no position; grace period for just-placed stops."""
        syms = list(symbols or self.cfg.symbols)
        return self.execution.sweep_orphan_algo_orders(syms, now=now, grace_period_s=grace_period_s)

    # ---------------- periodic protection audit (ask1) ----------------
    def audit_protection(self, symbols=None, stop_price_for=None, now=None) -> list:
        """Every N seconds (`protection_audit_interval_s`): verify each open position still has a protected stop;
        re-place if missing; flatten if re-place fails. Not just startup reconciliation + sweep."""
        syms = list(symbols or self.cfg.symbols)
        return self.execution.audit_protection(syms, stop_price_for=stop_price_for or self._protective_stop, now=now)

    def _protective_stop(self, p):
        entry = p.get("entry", p.get("mark_price", p.get("entryPrice", 0.0))) or 0.0
        sgn = 1 if p["side"] == "long" else -1
        return entry * (1 - sgn * min(self.cfg.ui_stop_pct, 0.01))

    # ---------------- full reconcile after any stream reconnect (ask2) ----------------
    def on_user_stream_reconnect(self, known_symbols=None, stop_price_for=None) -> list:
        """User-data stream dropped + reconnected: events may have been missed -> FULL RECONCILE before any action.
        (listen-key keepalive handled separately; see BinanceBroker keepalive_listen_key.)"""
        syms = list(known_symbols or self.cfg.symbols)
        spf = stop_price_for or self._protective_stop
        issues = self.execution.reconcile(known_symbols=syms, stop_price_for=spf,
                                          on_mismatch=self.alerts.reconciliation_mismatch)
        # after reconciling, run a protection audit too
        issues = issues + self.execution.audit_protection(syms, stop_price_for=spf)
        return issues

    def on_kline_stream_reconnect(self, known_symbols=None, stop_price_for=None) -> list:
        """Market-data stream reconnect: gap backfill AND reconcile protection."""
        return self.on_user_stream_reconnect(known_symbols, stop_price_for)

    # ---------------- kill switch ----------------
    def kill_switch(self):
        self.risk.kill(); self.alerts.kill_switch("kill switch activated")
        self.execution.kill_switch()                 # cancel_all_* + flatten everything, loud
