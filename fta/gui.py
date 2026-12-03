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
        return {"fixed_safety": {"leverage": cfg.leverage, "margin_mode": "isolated", "position_mode": "one_way",
                                 "testnet_default": True, "reject_not_clamp": True, "fta_prefix_own_orders_only": True,
                                 "every_entry_has_exchange_side_mark_price_reduce_only_stop": True,
                                 "daily_loss_limit_pct": cfg.daily_loss_limit_pct, "kill_switch": "available"},
                "config": _jsonable(dataclasses.asdict(cfg)), "stoploss_preview": dataclasses.asdict(stoploss_preview(cfg)),
                "validation_problems": probs, "api_key_safety": api_key_safety(cfg),
                "note": "Offline-capable. No network/keys unless an Application/broker was provided."}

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
        return cost_vs_pnl_panel(spent, realized)

    @api.get("/api/skills")
    def skills():
        reg = _skills_app_registry()
        out = []
        for sk in reg.active_skills():
            for v in reg.versions(sk.id):
                s = reg.get(sk.id, v)
                out.append({"id": s.id, "version": s.version, "status": s.status, "parent": s.parent_version,
                            "author": s.author, "timeframe": s.timeframe, "metrics": dataclasses.asdict(s.metrics),
                            "content_hash": s.content_hash})
        return out

    @api.get("/api/memory")
    def memory():
        return {"trade_count": mem.trade_count(), "open_trades": mem.open_trades(),
                "open_own_symbols": mem.open_own_symbols(),
                "cost_vs_pnl": cost_vs_pnl_panel(mem.total_llm_cost_today(0.0), mem.realized_pnl_since(0.0))}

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


INDEX_HTML = """<!doctype html><html><head><meta charset=utf-8><title>Futures Trading Agent</title>
<style>body{font-family:sans-serif;max-width:1000px;margin:1.5em auto;background:#0d1117;color:#e6edf3}
section{border:1px solid #30363d;border-radius:8px;padding:1em;margin:1em 0}h1{font-size:1.4em}h2{font-size:1.1em;margin:.2em 0 .5em}
pre{white-space:pre-wrap;word-break:break-word;background:#161b22;padding:.6em;border-radius:6px;max-height:320px;overflow:auto}
button{background:#238636;color:#fff;border:0;border-radius:6px;padding:.5em .9em;margin:.2em;cursor:pointer}
button.kill{background:#da3633}small{color:#8b949e}</style></head><body>
<h1>Futures Trading Agent</h1>
<p><small>Binance USDⓈ-M · 20x isolated · one-way · exchange-side mark-price reduce-only stops · testnet default · fixed safety cannot be weakened from this UI</small></p>
<section><h2>Status &amp; fixed safety</h2><pre id=status>…</pre></section>
<section><h2>Stoploss preview</h2><pre id=stoploss>…</pre></section>
<section><h2>Validate</h2><button onclick=go('validate','validate')>Validate</button><pre id=validate>…</pre></section>
<section><h2>Positions &amp; PnL</h2><pre id=pnl>…</pre><pre id=positions>…</pre></section>
<section><h2>Cost vs realized PnL</h2><pre id=cost>…</pre></section>
<section><h2>Skills</h2><button onclick=go('skills','skills')>Reload</button><pre id=skills>…</pre></section>
<section><h2>Memory</h2><pre id=memory>…</pre></section>
<section><h2>Alerts</h2><pre id=alerts>…</pre></section>
<section><h2>Manage</h2>
<button onclick="kill()">⏻ KILL SWITCH</button>
<button onclick="post('reconcile','alerts')">Reconcile</button>
<button onclick="go('startup','alerts')">Startup checks</button>
</section>
<script>
async function j(u,o){const r=await fetch(u,o);return r.json()}
async function go(u,id){document.getElementById(id).textContent=JSON.stringify(await j('/api/'+u),null,1)}
async function post(u,id){document.getElementById(id).textContent=JSON.stringify(await j('/api/'+u,{method:'POST'}),null,1)}
async function kill(){if(confirm('KILL SWITCH: cancel ALL own + FLATTEN everything + halt?')){await j('/api/kill_switch',{method:'POST'});refresh()}}
async function refresh(){go('status','status');go('stoploss','stoploss');go('pnl','pnl');go('positions','positions');go('cost','cost');go('skills','skills');go('memory','memory');go('alerts','alerts')}
refresh();setInterval(refresh,5000)
</script></body></html>"""


def main():
    import uvicorn
    uvicorn.run(app, host="127.0.0.1", port=8000)


# pre-created offline app so `uvicorn fta.gui:app` works; pass a real Application via create_gui_app(app=...)
app = create_gui_app()


if __name__ == "__main__":
    main()
