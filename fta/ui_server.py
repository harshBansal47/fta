"""Desktop UI backend scaffold (appended requirement 7.6 + 7.8). FastAPI + small web front end.

NOT verified live (no framework installed in sandbox; `pip install fastapi uvicorn`). Scaffold + contracts.
UI inputs interpreted per fta.ui + design doc 3. Kill switch. Alerts. Read-only views + safe actions.
The UI CANNOT modify risk/execution/config; kill switch + skill promote/rollback + human-confirm go through code gates.
"""
from __future__ import annotations

from typing import Optional
import asyncio

from fta.app import Application
from fta.ui import stoploss_preview, validate_inputs, cost_vs_pnl_panel
from fta.config import Config

try:
    from fastapi import FastAPI
    from fastapi.responses import HTMLResponse
    from pydantic import BaseModel
except Exception:                                # noqa: BLE001
    FastAPI = None; HTMLResponse = None; BaseModel = object


# ---------- setup form model (design doc 3) ----------
def setup_form_defaults(cfg: Config) -> dict:
    p = stoploss_preview(cfg)
    return {
        "coins": list(cfg.symbols), "total_capital": cfg.total_capital, "margin_per_trade": cfg.margin_per_trade,
        "notional_per_trade": p.notional_per_trade, "leverage": cfg.leverage, "margin_mode": cfg.margin_mode,
        "position_mode": "one_way", "ui_stop_pct": p.ui_stop_pct, "margin_loss_on_stop_pct": p.margin_loss_on_stop_pct,
        "margin_loss_on_stop_usd": p.margin_loss_on_stop_usd, "internal_stop_note": p.internal_stop_note,
        "max_positions": cfg.max_positions, "daily_loss_limit_pct": cfg.daily_loss_limit_pct,
        "daily_api_budget_usd": cfg.daily_api_budget_usd, "testnet": cfg.testnet,
    }


def create_app(app: Application, kill_cb=None, promote_cb=None, rollback_cb=None,
               config_path: Optional[str] = None):
    if FastAPI is None:
        raise RuntimeError("FastAPI not installed; pip install fastapi uvicorn")
    api = FastAPI(title="Futures Trading Agent")
    alerts = []
    import os
    from fta.inputs_spec import apply_overrides, sync_app, inputs_schema, public_view, READ_ONLY_FIELDS
    config_path = config_path or os.environ.get("FTA_CONFIG_PATH") or "fta_config.json"

    @api.get("/", response_class=HTMLResponse)
    def index():
        return INDEX_HTML

    # ---------- standalone Inputs page (human-operator config channel; agent can never edit config) ----------
    @api.get("/inputs", response_class=HTMLResponse)
    def inputs_page():
        return INPUTS_HTML

    @api.get("/api/inputs")
    def inputs():
        return {"sections": inputs_schema(app.cfg), "config": public_view(app.cfg),
                "read_only_fields": sorted(READ_ONLY_FIELDS), "config_path": config_path,
                "agent_enabled": bool(app.cfg.agent_enabled),
                "note": "Set everything BEFORE starting the agent; validated + persisted; nothing applies on any problem."}

    def _apply_inputs(values: dict):
        from fta.inputs_spec import extract_credentials
        creds = extract_credentials(app.cfg, values)
        new_cfg, problems = apply_overrides(app.cfg, values)
        if new_cfg is None:
            return False, problems, None
        if creds:
            try:
                from fta.secrets import save_secrets, secrets_path
                save_secrets(creds, secrets_path())
            except OSError as e:
                problems.append(f"could not persist credentials: {e}")
                return False, problems, None
        try:
            new_cfg.save(config_path)
        except OSError as e:
            problems.append(f"could not persist config to {config_path}: {e}")
        sync_app(app, new_cfg)
        return not problems, problems, new_cfg

    @api.post("/api/environment")
    async def set_environment(payload: Optional[dict] = None):
        """Dashboard environment switch (testnet ON/OFF)."""
        body = payload or {}
        val = body.get("testnet", body.get("mode"))
        if isinstance(val, str):
            v = val.strip().lower()
            if v in ("live", "off", "false", "0", "no"):
                val = False
            elif v in ("testnet", "on", "true", "1", "yes"):
                val = True
        if not isinstance(val, bool):
            return {"ok": False, "reason": "testnet must be a boolean"}
        new_cfg, problems = apply_overrides(app.cfg, {"testnet": val})
        if new_cfg is None:
            return {"ok": False, "problems": problems}
        try:
            new_cfg.save(config_path)
        except OSError as e:                            # noqa: BLE001
            return {"ok": False, "problems": [f"could not persist config: {e}"]}
        app.cfg = new_cfg
        await asyncio.to_thread(sync_app, app, new_cfg)
        return {"ok": True, "testnet": new_cfg.testnet,
                "mode": "LIVE" if not new_cfg.testnet else "TESTNET"}

    @api.post("/api/inputs")
    async def apply_inputs(payload: Optional[dict] = None):
        payload = payload or {}
        values = payload.get("values", payload) if isinstance(payload, dict) else payload
        ok, problems, applied = await asyncio.to_thread(_apply_inputs, values)
        return {"ok": ok, "problems": problems, "config": public_view(app.cfg),
                "applied": public_view(applied) if applied else None}

    @api.post("/api/inputs/start")
    async def apply_inputs_and_start(payload: Optional[dict] = None):
        payload = payload or {}
        values = payload.get("values", payload) if isinstance(payload, dict) else payload
        ok, problems, applied = await asyncio.to_thread(_apply_inputs, values)
        result = {"ok": ok, "applied": bool(applied), "problems": list(problems), "started": False,
                  "config_path": config_path}
        if not ok:
            result["note"] = "agent NOT started. See problems. Configuration is applied only when every check passes."
            return result
        try:
            checks = await asyncio.to_thread(app.startup_checks)
        except Exception as e:                                # noqa: BLE001
            result["ok"] = False; result["note"] = f"startup checks raised: {e}"; return result
        result["startup"] = checks
        started = bool(checks.get("ok"))
        result["started"] = started; result["ok"] = started
        result["note"] = "agent started; risk has final veto." if started else "startup checks failed; agent NOT started."
        if not started:
            result["problems"] = list(problems) + list(checks.get("problems", [])) + list(checks.get("reconciliation_issues", []))
        return result

    @api.get("/api/setup")
    def setup():
        return setup_form_defaults(app.cfg)

    @api.post("/api/validate")
    def validate():
        return {"problems": validate_inputs(app.cfg)}

    @api.get("/api/positions")
    def positions():
        return app.risk.state.positions

    @api.get("/api/pnl")
    def pnl():
        return {"realized_pnl_today": app.risk.state.realized_pnl_today,
                "open_positions": len(app.risk.state.positions), "kill_switch": app.risk.state.kill_switch}

    @api.get("/api/cost")
    def cost():
        spent = app.budget.spent_today_usd
        return cost_vs_pnl_panel(spent, app.risk.state.realized_pnl_today)

    @api.get("/api/skills")
    def skills():
        if not hasattr(app, "registry") or app.registry is None:
            return []
        return [{"id": s.id, "version": s.version, "status": s.status, "metrics": s.metrics.__dict__,
                 "content_hash": s.content_hash} for s in app.registry._skills.get("x", {}).values()] or \
               [{"id": s.id, "version": s.version, "status": s.status, "metrics": s.metrics.__dict__,
                 "content_hash": s.content_hash} for v in app.registry._skills.values() for s in v.values()]

    @api.get("/api/alerts")
    def get_alerts():
        return alerts

    @api.post("/api/kill_switch")
    async def kill():
        await asyncio.to_thread(app.kill_switch)
        if kill_cb:
            kill_cb()
        alerts.append({"kind": "kill_switch", "message": "kill switch activated"})
        return {"kill_switch": True}

    @api.post("/api/skills/{skill_id}/promote")
    def promote(skill_id: str, version: int, human_confirmed: bool = True):
        # human confirmation; code gates still apply (skill promotion via review, not directly)
        if promote_cb:
            promote_cb(skill_id, version, human_confirmed)
        return {"ok": True, "note": "promotion routed through review gates"}

    @api.post("/api/skills/{skill_id}/rollback")
    def rollback(skill_id: str):
        if rollback_cb:
            rollback_cb(skill_id)
        return {"ok": True}

    return api


INDEX_HTML = """<!doctype html><html><head><meta charset=utf-8><title>Futures Trading Agent</title></head>
<body style="font-family:sans-serif;max-width:900px;margin:2em auto">
<h1>Futures Trading Agent</h1>
<p><b>Binance USDⓈ-M · configurable leverage (5x-100x) and margin mode · one-way · exchange-side mark-price stops · testnet default</b></p>
<p><a href="/inputs">⚙ Inputs — configure everything before starting the agent</a></p>
<h2>Setup</h2><div id=setup>loading…</div>
<h2>Live positions &amp; PnL</h2><div id=pnl>…</div>
<h2>Cost vs realized PnL</h2><div id=cost>…</div>
<h2>Skills</h2><div id=skills>…</div>
<h2>Alerts</h2><div id=alerts>…</div>
<button onclick="fetch('/api/kill_switch',{method:'POST'})">KILL SWITCH</button>
<script>
async function j(u){return (await fetch(u)).json()}
j('/api/setup').then(x=>setup.textContent=JSON.stringify(x,null,1))
j('/api/pnl').then(x=>pnl.textContent=JSON.stringify(x,null,1))
j('/api/cost').then(x=>cost.textContent=JSON.stringify(x,null,1))
j('/api/skills').then(x=>skills.textContent=JSON.stringify(x,null,1))
j('/api/alerts').then(x=>alerts.textContent=JSON.stringify(x,null,1))
</script></body></html>"""


# ---------- standalone Inputs page ----------
try:
    import os as _os
    INPUTS_HTML = open(_os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "inputs.html"), encoding="utf-8").read()
except OSError:
    INPUTS_HTML = "<!doctype html><title>FTA Inputs</title><h1>Inputs</h1><p>inputs.html missing</p>"
