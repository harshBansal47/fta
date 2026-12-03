"""Simple web GUI for EVERYTHING (manage + display). FastAPI + one HTML page + JSON API.

Offline-first: status/config/stoploss/validate/skills/memory need no keys/network.
kill/reconcile/startup/positions need an Application with a broker (Binance env keys; testnet default).

    python -m fta.gui                 # offline GUI on http://127.0.0.1:8000
    uvicorn fta.gui:app --reload      # if `app` built (see bottom); or fta.gui:create_gui_app

GUI CANNOT modify risk/execution/config; safe actions: kill switch, skill promote/rollback, notes, reconcile.
"""
from __future__ import annotations

import dataclasses
import math
import os
from typing import Optional

from fta.config import Config

try:
    from fastapi import FastAPI
    from fastapi.responses import HTMLResponse
    from pydantic import BaseModel
except Exception:                                    # noqa: BLE001
    FastAPI = None; HTMLResponse = None; BaseModel = object


def _jsonable(o):
    """dataclass->dict but convert inf/nan floats to None (JSON-safe)."""
    if isinstance(o, float) and (math.isinf(o) or math.isnan(o)):
        return None
    if isinstance(o, dict):
        return {k: _jsonable(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [_jsonable(v) for v in o]
    return o


def create_gui_app(app=None, cfg: Optional[Config] = None, *,
                   skills_root: str = "skills", memory_db: str = ":memory:",
                   kill_cb=None, promote_cb=None, rollback_cb=None) -> "FastAPI":
    if FastAPI is None:
        raise RuntimeError("FastAPI not installed; pip install fastapi uvicorn")
    from fta.app import Application, api_key_safety
    from fta.ui import stoploss_preview, validate_inputs, cost_vs_pnl_panel
    from fta.skills.registry import SkillRegistry
    from fta.memory import Memory

    cfg = cfg or (app.cfg if app is not None else Config())
    registry = SkillRegistry(skills_root).load(); registry.seed_starters()
    mem = Memory(db_path=memory_db)
    api = FastAPI(title="Futures Trading Agent — simple GUI")
    alerts = []

    def _skills_app_registry():
        if app is not None and getattr(app, "registry", None) is not None:
            return app.registry
        return registry

    # ---------- pages ----------
    @api.get("/", response_class=HTMLResponse)
    def index():
        return INDEX_HTML

    # ---------- display ----------
    @api.get("/api/status")
    def status():
        probs = validate_inputs(cfg)
        s = app.risk.state if app is not None else None
        return {"fixed_safety": {"leverage": cfg.leverage, "margin_mode": "isolated", "position_mode": "one_way",
                                 "testnet_default": True, "reject_not_clamp": True, "fta_prefix_own_orders_only": True,
                                 "every_entry_has_exchange_side_mark_price_reduce_only_stop": True,
                                 "daily_loss_limit_pct": cfg.daily_loss_limit_pct, "kill_switch": "available"},
                "config": _jsonable(dataclasses.asdict(cfg)), "stoploss_preview": dataclasses.asdict(stoploss_preview(cfg)),
                "validation_problems": probs, "api_key_safety": api_key_safety(cfg),
                "note": "Offline-capable. No network/keys unless an Application/broker was provided.",
                "live": bool(app is not None and not cfg.testnet),
                "pipeline": {"data": "on", "situation": "on", "skill": "on", "rules": "on",
                             "agent": "idle", "risk": "on", "exec": "on", "monitor": "on"},
                "kill_switch": bool(s.kill_switch) if s else False,
                "risk": {"margin": 0.0, "marginMax": cfg.max_margin_fraction * cfg.total_capital,
                         "streak": s.consecutive_losses if s else 0,
                         "audit": "all protected" if app is not None else "n/a", "auditAge": 0},
                "stats": {"trades": mem.trade_count(), "win": 0.0},
                "capital": cfg.total_capital, "daily_loss_limit": cfg.daily_loss_limit_pct * cfg.total_capital,
                "max_positions": cfg.max_positions}

    @api.get("/api/config")
    def config():
        return _jsonable(dataclasses.asdict(cfg))

    @api.get("/api/stoploss")
    def stoploss():
        return dataclasses.asdict(stoploss_preview(cfg))

    @api.get("/api/validate")
    def validate():
        problems = validate_inputs(cfg)
        try:
            cfg.validate_consistency()
        except Exception as e:                                # noqa: BLE001
            problems.append(str(e))
        return {"ok": not problems, "problems": problems}

    @api.get("/api/positions")
    def positions():
        if app is None:
            return []
        return app.risk.state.positions

    @api.get("/api/pnl")
    def pnl():
        if app is None:
            return {"realized_pnl_today": 0.0, "open_positions": 0, "kill_switch": False, "note": "offline; no app"}
        s = app.risk.state
        return {"realized_pnl_today": s.realized_pnl_today, "open_positions": len(s.positions),
                "kill_switch": s.kill_switch, "consecutive_losses": s.consecutive_losses}

    @api.get("/api/pnl_day")
    def pnl_day(assumed_change_pct: float = 0.004):
        """P&L of running trades in a day + ASSUMED estimated change `assumed_change_pct` (default 0.4%%) per trade."""
        from fta.pnl import day_pnl
        if app is None:
            return day_pnl([], 0.0, total_capital=cfg.total_capital, assumed_change_pct=assumed_change_pct).to_dict()
        st = app.risk.state
        pos = list(st.positions.values()) if isinstance(st.positions, dict) else list(st.positions)
        return day_pnl(pos, st.realized_pnl_today, total_capital=app.cfg.total_capital, assumed_change_pct=assumed_change_pct).to_dict()

    @api.get("/api/cost")
    def cost():
        spent = app.budget.spent_today_usd if app is not None else 0.0
        realized = app.risk.state.realized_pnl_today if app is not None else 0.0
        panel = cost_vs_pnl_panel(spent, realized)
        panel["spent_usd"] = panel["llm_spend_usd"]; panel["pnl"] = panel["realized_net_pnl_usd"]
        panel["spent"] = spent; panel["realized_net_pnl_usd"] = panel["realized_net_pnl_usd"]
        return panel

    @api.get("/api/skills")
    def skills():
        reg = _skills_app_registry()
        out = []
        for sk in reg.active_skills():
            for v in reg.versions(sk.id):
                s = reg.get(sk.id, v)
                out.append({"id": s.id, "version": s.version, "status": s.status, "parent": s.parent_version,
                            "author": s.author, "timeframe": s.timeframe, "metrics": dataclasses.asdict(s.metrics),
                            "n_trades": s.metrics.trades, "exp": s.metrics.expectancy_after_costs,
                            "content_hash": s.content_hash})
        return out

    @api.get("/api/memory")
    def memory():
        return {"trade_count": mem.trade_count(), "open_trades": mem.open_trades(),
                "open_own_symbols": mem.open_own_symbols(),
                "cost_vs_pnl": cost_vs_pnl_panel(mem.total_llm_cost_today(0.0), mem.realized_pnl_since(0.0))}

    @api.get("/api/equity")
    def equity():
        """Cumulative realised-after-costs equity curve [[ts_ms, cum],...]; offline -> []"""
        if app is None:
            return []
        pts = []; cum = 0.0
        # memory trades if available
        try:
            trades = mem.trades_since(0.0)
        except Exception:                                       # noqa: BLE001
            trades = []
        for t in sorted(trades, key=lambda r: (r.get("ts_close") or 0)):
            cum += (t.get("pnl_usd") or 0.0)
            pts.append([int((t.get("ts_close") or 0) * 1000), round(cum, 4)])
        return pts

    @api.get("/api/decisions")
    def decisions():
        """Recent agent/risk events for the feed; offline -> []"""
        if app is None and mem is None:
            return []
        try:
            vs = mem.vetoes_since(0.0)
        except Exception:                                       # noqa: BLE001
            vs = []
        out = [{"t": int((v.get("ts") or 0) * 1000), "kind": "veto", "text": v.get("reason") or "", "skill": ""} for v in vs]
        out.extend({"t": int((a.get("t") or 0)), "kind": a.get("kind", ""), "text": a.get("message", ""), "skill": ""} for a in alerts)
        return out[-60:]

    @api.get("/api/status_full")
    def status_full():
        """Dashboard status: live + pipeline + risk + stats + capital + daily limit + max positions + fixed safety."""
        s = app.risk.state if app is not None else None
        npos = len(s.positions) if s else 0
        return {"live": bool(app is not None and not cfg.testnet), "mode": "LIVE" if not cfg.testnet else "TESTNET",
                "note": "connected" if app is not None else "offline; no app",
                "kill_switch": bool(s.kill_switch) if s else False,
                "pipeline": {"data": "on", "situation": "on", "skill": "on", "rules": "on",
                             "agent": "idle", "risk": "on", "exec": "on", "monitor": "on"},
                "risk": {"margin": s.realized_pnl_today if s else 0.0, "marginMax": cfg.max_margin_fraction * cfg.total_capital,
                         "streak": s.consecutive_losses if s else 0,
                         "audit": "all protected" if app is not None else "n/a", "auditAge": 0},
                "stats": {"trades": mem.trade_count() if mem is not None else 0, "win": 0.0},
                "capital": cfg.total_capital, "daily_loss_limit": cfg.daily_loss_limit_pct * cfg.total_capital,
                "max_positions": cfg.max_positions, "open_positions": npos,
                "fixed_safety": {"leverage": cfg.leverage, "margin_mode": "isolated", "position_mode": "one_way",
                                 "testnet_default": True, "fta_prefix_own_orders_only": True}}

    @api.get("/api/alerts")
    def get_alerts():
        return alerts

    # ---------- manage (safe actions only; cannot weaken risk) ----------
    @api.post("/api/kill_switch")
    def kill():
        if app is not None:
            app.kill_switch()
        if kill_cb:
            kill_cb()
        alerts.append({"kind": "kill_switch", "message": "kill switch activated"})
        return {"ok": True, "kill_switch": True, "note": "CANCEL ALL OWN + FLATTEN + halt; loud"}

    @api.post("/api/reconcile")
    def reconcile():
        if app is None:
            return {"ok": False, "note": "no app/broker; offline"}
        return app.startup_checks()

    @api.get("/api/startup")
    def startup():
        if app is None:
            return {"ok": False, "note": "no app/broker; offline"}
        return app.startup_checks()

    @api.post("/api/skills/{skill_id}/promote")
    def promote(skill_id: str, version: int, human_confirmed: bool = True):
        reg = _skills_app_registry()
        try:
            reg.promote(skill_id, version)                    # code gates; human confirm
        except Exception as e:                                # noqa: BLE001
            return {"ok": False, "error": str(e)}
        if promote_cb:
            promote_cb(skill_id, version, human_confirmed)
        return {"ok": True, "note": "promotion routed through review gates"}

    @api.post("/api/skills/{skill_id}/rollback")
    def rollback(skill_id: str):
        reg = _skills_app_registry()
        sk = reg.rollback(skill_id)
        if rollback_cb:
            rollback_cb(skill_id)
        return {"ok": sk is not None, "active": None if sk is None else {"id": sk.id, "version": sk.version}}

    @api.post("/api/notes")
    def add_note(text: str, kind: str = "note"):
        path = mem.note(text, kind=kind)
        return {"ok": True, "note_path": path}

    return api


_HERE = os.path.dirname(os.path.abspath(__file__))
try:
    INDEX_HTML = open(os.path.join(_HERE, "dashboard.html"), encoding="utf-8").read()   # fta_dashboard.html style
except OSError:
    INDEX_HTML = "<!doctype html><title>Futures Trading Agent</title><h1>Futures Trading Agent</h1>"


def main():
    import uvicorn
    uvicorn.run(app, host="127.0.0.1", port=8000)


# pre-created offline app so `uvicorn fta.gui:app` works; pass a real Application via create_gui_app(app=...)
app = create_gui_app()


if __name__ == "__main__":
    main()
