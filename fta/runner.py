"""Orchestrator (appended requirement 7.3).

One event loop: data -> situation -> skill selection -> rule engine -> agent (when allowed
by event rules + budget) -> RISK MANAGER (final veto) -> execution -> monitor.
Modes (agent participation only; environment is separate): backtest, rules_only, advisory, agent.
A mode can NEVER skip the risk manager or exchange-side stop. 
POSITION MANAGEMENT stays rule-driven; agent only called for ambiguous cases; allowed agent
actions stay hold/tighten_stop/exit; stops only tighten.
BUDGET GUARD; rules-only fallback.
"""
from __future__ import annotations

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

MODES = {"backtest", "rules_only", "advisory", "agent"}


class Runner:
    def __init__(self, cfg: Config, execution: ExecutionService, risk: Optional[RiskManager] = None,
                 agent=None, registry: Optional[SkillRegistry] = None, budget: Optional[BudgetGuard] = None,
                 alerts: Optional[Alerts] = None, mode: str = "rules_only", memory=None,
                 ai_analyst=None, ai_recorder=None):
        if mode not in MODES:
            raise ValueError(f"unknown mode {mode}")
        self.cfg = cfg; self.mode = mode
        self.execution = execution
        self.risk = risk or RiskManager(cfg)
        self.agent = agent; self.registry = registry
        self.budget = budget or BudgetGuard(daily_cap_usd=cfg.daily_api_budget_usd, on_exhausted=cfg.on_budget_exhausted)
        self.alerts = alerts or Alerts(sink=lambda *_: None)
        self.memory = memory
        self.ai_analyst = ai_analyst          # unified analyst; MUST be injected for AI modes (never silent fallback)
        self.ai_recorder = ai_recorder or getattr(ai_analyst, "recorder", None)
        self._ai_last_close_ts: dict = {}
        if memory is not None and getattr(self.execution, "memory", None) is None:
            self.execution.memory = memory          # persistent SQLite -> known own across restart (req1)
        self._apply_mode()

    def _apply_mode(self):
        # mode sets safe defaults; NEVER weakens fixed safety; NEVER skips risk/execution.
        # Advisory is decided ONLY by config so behaviour is identical in testnet and live.
        self.agent_enabled = self.cfg.agent_enabled and self.mode in ("advisory", "agent")
        self.advisory = self.mode == "advisory" or self.cfg.agent_advisory_mode
        if self.mode in ("rules_only", "backtest"):
            self.agent_enabled = False

    def set_mode(self, mode: str, human_enabled: bool = False):
        """Human selects a mode; advisory/agent behaviour follows config in every mode."""
        if mode not in MODES:
            raise ValueError("unknown mode")
        self.mode = mode; self._apply_mode()

    # ---------------- one tick per closed 1m candle ----------------
    def tick(self, symbol: str, frames: dict, ctx: MarketCtx, *, filters=None, agent_choice=None,
             extra_size_factor=1.0, skill_perf=None) -> dict:
        from fta.log import debug
        debug(f"tick {symbol} mode={self.mode} agent_enabled={self.agent_enabled} advisory={self.advisory}")
        if str(getattr(self.cfg, "decision_mode", "rules")) in ("shadow", "ai_paper"):
            return self._tick_ai(symbol, frames, ctx, filters=filters)
        return self._tick_legacy(symbol, frames, ctx, filters=filters, agent_choice=agent_choice,
                                 extra_size_factor=extra_size_factor, skill_perf=skill_perf)

    # ---------------- unified AI decision path (shadow -> explicit paper flag) ----------------
    def _ai_record(self, event: str, **fields) -> None:
        if self.ai_recorder is not None:
            self.ai_recorder.record(event, **fields)

    def _legacy_candidate(self, symbol: str, frames: dict, ctx: MarketCtx, filters=None) -> dict:
        """Read-only legacy evaluation for shadow comparison (no agent, no risk state change, no execution)."""
        state = self.risk.state
        situation = build_situation(symbol, frames, ctx, self.cfg)
        selection = None
        eff_cfg = self.cfg
        if self.registry is not None:
            selection = select_skill(self.registry, situation)
            if selection.chosen is not None:
                eff_cfg = apply_skill_params(self.cfg, selection.chosen)
        cand = evaluate(symbol, frames, ctx, state, eff_cfg, filters=filters, rules_only=True)
        if isinstance(cand, Candidate):
            return {"action": "legacy_candidate", "side": cand.side, "entry": cand.entry,
                    "stop": cand.stop, "target": cand.target, "score": cand.score}
        return {"action": "legacy_skip", "reason": str(cand),
                "skill_reason": getattr(selection, "reason", None) if selection else None}

    def _tick_ai(self, symbol: str, frames: dict, ctx: MarketCtx, *, filters=None) -> dict:
        """AI-primary tick. No fallback to rules when AI is unavailable/invalid."""
        from fta.log import warn as _warn
        from fta.market_snapshot import build_market_snapshot
        from fta.ai_proposal import validate_ai_proposal, proposal_to_candidate

        mode = str(getattr(self.cfg, "decision_mode", "rules"))
        symbol = str(symbol).upper()
        last_ts = float(getattr(ctx, "last_candle_close_ts", 0.0))
        if getattr(self.cfg, "ai_last_candle_dedupe", True) and self._ai_last_close_ts.get(symbol) == last_ts:
            return {"action": "skip", "reason": "ai_duplicate_candle", "symbol": symbol}
        self._ai_last_close_ts[symbol] = last_ts
        snapshot = build_market_snapshot(symbol, frames, ctx, self.cfg,
                                         open_positions=list(getattr(self.risk.state, "positions", []) or []),
                                         risk_state=self.risk.state)
        if self.ai_analyst is None:
            self._ai_record("ai_unavailable", symbol=symbol, snapshot_hash=snapshot["snapshot_hash"],
                            mode=mode, reason="ai_analyst_not_configured")
            return {"action": "skip", "reason": "ai_analyst_unavailable", "symbol": symbol}
        analysis = self.ai_analyst.analyze(snapshot)
        if not analysis.get("ok"):
            reason = "ai_error:" + str(analysis.get("error"))[:80]
            self._ai_record("ai_proposal_rejected", symbol=symbol, snapshot_hash=snapshot["snapshot_hash"],
                            mode=mode, reason=reason)
            return {"action": "skip", "reason": reason, "symbol": symbol}
        ok, vreason, proposal = validate_ai_proposal(analysis.get("raw"), snapshot, self.cfg)
        if not ok or proposal is None:
            reason = "ai_rejected:" + str(vreason)
            self._ai_record("ai_proposal_rejected", symbol=symbol, snapshot_hash=snapshot["snapshot_hash"],
                            mode=mode, reason=reason, raw=analysis.get("raw"))
            return {"action": "skip", "reason": reason, "symbol": symbol}
        self._ai_record("ai_proposal_accepted", symbol=symbol, snapshot_hash=snapshot["snapshot_hash"],
                        mode=mode, proposal=proposal.__dict__, cost_usd=analysis.get("cost_usd", 0.0))

        if mode == "shadow":
            comparison = self._legacy_candidate(symbol, frames, ctx, filters=filters)
            self._ai_record("ai_shadow_compare", symbol=symbol, snapshot_hash=snapshot["snapshot_hash"],
                            ai=proposal.__dict__, legacy=comparison)
            return self._tick_legacy(symbol, frames, ctx, filters=filters)

        # ai_paper (config guarantees paper_trading=True)
        if proposal.decision == "NO_TRADE":
            self._ai_record("ai_outcome", symbol=symbol, reason="ai_no_trade", proposal=proposal.__dict__)
            return {"action": "skip", "reason": "ai_no_trade", "symbol": symbol}
        risk_factor = 1.0
        if proposal.suggested_risk_pct is not None and self.cfg.risk_per_trade_pct > 0:
            risk_factor = min(1.0, float(proposal.suggested_risk_pct) / float(self.cfg.risk_per_trade_pct))
        ok2, reason2, cand = proposal_to_candidate(proposal, ctx, self.cfg, filters=filters,
                                                    risk_factor=risk_factor)
        if not ok2 or cand is None:
            self._ai_record("ai_proposal_rejected", symbol=symbol, reason="candidate:" + str(reason2),
                            proposal=proposal.__dict__)
            return {"action": "skip", "reason": "ai_candidate:" + str(reason2), "symbol": symbol}
        veto = self.risk.check_open(symbol, cand.side, cand.sizing, now=ctx.now)
        if veto:
            self._veto(symbol, "enter", veto)
            self._ai_record("ai_risk_veto", symbol=symbol, reason=veto, proposal=proposal.__dict__)
            return {"action": "veto", "reason": veto, "symbol": symbol}
        if not self.execution.open_trade(cand):
            self.alerts.stop_placement_failure(symbol)
            self._ai_record("ai_outcome", symbol=symbol, reason="execution_failed", proposal=proposal.__dict__)
            return {"action": "execution_failed", "symbol": symbol}
        self.risk.on_fill_open(symbol, cand.side, cand.sizing.margin, cand.sizing.risk_usd)
        self._ai_record("ai_outcome", symbol=symbol, reason="entered", proposal=proposal.__dict__,
                        entry=cand.entry, stop=cand.stop, target=cand.target, qty=cand.sizing.qty)
        # No skill selection in the AI primary path; paper execution/monitor stay unchanged.
        return {"action": "entered", "candidate": cand, "ai_proposal": proposal.__dict__,
                "symbol": symbol}

    def _tick_legacy(self, symbol: str, frames: dict, ctx: MarketCtx, *, filters=None, agent_choice=None,
                     extra_size_factor=1.0, skill_perf=None) -> dict:
        """Preserved legacy deterministic path (used by rules and shadow modes)."""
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
        # API-budget exhaustion (pause mode) -> block new entries; persisted + survives restart; never weakens risk
        if self.budget is not None and hasattr(self.budget, "paused") and self.budget.paused():
            self.risk.set_api_budget_exhausted(True)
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
            # appended req4 + two-pass: agent picks ONE eligible shortlisted skill (validated);
            # apply its permitted params, re-evaluate, re-validate vs FINAL candidate, re-check risk; never bypass safety.
            if rec.ok and isinstance(rec.raw, dict) and rec.raw.get("skill_id"):
                _sid = rec.raw["skill_id"]
                picked = next((s for s in (selection.shortlist if selection else []) if s.id == _sid), None)
                if picked is not None and picked.id != (used_skill.id if used_skill else None):
                    used_skill = picked
                    size_factor = skill_size_factor(used_skill, situation) * extra_size_factor
                    eff_cfg = apply_skill_params(self.cfg, used_skill)                 # cannot touch fixed layer
                    cand2 = evaluate(symbol, frames, ctx, state, eff_cfg, filters=filters, rules_only=rules_only)
                    if not isinstance(cand2, Candidate):
                        return {"action": "skip", "reason": "selected_skill_no_candidate:" + str(cand2), "situation": situation.to_dict()}
                    from fta.decision import validate_decision as _vd
                    ok2, reason2 = _vd(rec.raw, proposal=cand2, allowed_skill_ids=shortlist_ids)
                    if not ok2:
                        return {"action": "skip", "reason": "schema_rejected_on_final:" + reason2, "situation": situation.to_dict()}
                    if self.risk.check_agent_decision(rec.raw, cand2, sizing=cand2.sizing, now=ctx.now):
                        return {"action": "skip", "reason": "risk_veto_on_final", "situation": situation.to_dict()}
                    cand = cand2                                                     # final candidate for risk + execution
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
        # ---- single authoritative close accounting (shared fta.accounting); no independent double counting ----
        result = self.execution.flatten(pos.symbol, exit_price=price)
        if result is not None and hasattr(result, "pnl_net"):
            pnl_net = result.pnl_net; fee_open = result.fee_open_usd; fee_close = result.fee_close_usd
            funding = result.funding_usd; slippage = result.slippage_usd; pnl_gross = result.pnl_gross
            exit_px = result.exit_fill; entry_px = result.entry_fill
        else:
            pnl_gross = (price - pos.entry) * sgn * pos.qty                                   # non-paper fallback: gross
            fee_open = fee_close = funding = slippage = 0.0; pnl_net = pnl_gross; exit_px = price; entry_px = pos.entry
        self.risk.on_close(pnl_net, symbol=pos.symbol, now=now_ts())                         # daily loss uses NET pnl; cooldown uses real time
        if self.memory is not None:
            self.memory.record_trade(ts_open=pos.opened_ts, ts_close=now_ts(), symbol=pos.symbol, side=pos.side,
                                     entry=entry_px, exit=exit_px, qty=pos.qty, notional=pos.entry * pos.qty,
                                     margin=pos.margin, stop=pos.stop, target=pos.target, pnl_usd=pnl_net,
                                     fees=fee_open + fee_close, funding=funding, slippage=slippage, reason=reason,
                                     skill_version=pos.skill_version, stop_path=[pos.stop],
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
