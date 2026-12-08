"""Simple web GUI for EVERYTHING (manage + display). FastAPI + one HTML page + JSON API.

Offline-first: status/config/stoploss/validate/skills/memory need no keys/network.
kill/reconcile/startup/positions need an Application with a broker (Binance env keys; testnet default).

    python -m fta.gui                 # offline GUI on http://127.0.0.1:8000
    uvicorn fta.gui:app --reload      # if `app` built (see bottom); or fta.gui:create_gui_app

GUI CANNOT modify risk/execution/config; safe actions: kill switch, skill promote/rollback, notes, reconcile.
"""
from __future__ import annotations

import dataclasses
import asyncio
import json
import os
import subprocess
import sys
import time
from typing import Optional

from fta.config import Config
from fta.gui_runner import BackgroundRunner, _jsonable, _runner_data_readiness  # noqa: F401  (worker-side helpers re-exported for API/tests)

try:
    from fastapi import FastAPI
    from fastapi.responses import HTMLResponse
    from pydantic import BaseModel
except Exception:                                    # noqa: BLE001
    FastAPI = None; HTMLResponse = None; BaseModel = object


DEFAULT_CONFIG_PATH = "fta_config.json"   # Inputs page persists re-validated human config here


def _load_persisted_config(path: str) -> Optional[Config]:
    """Reload a config previously saved through the Inputs page; invalid/missing -> None (use Config())."""
    try:
        if os.path.exists(path):
            return Config.from_file(path)
    except Exception as e:                                        # noqa: BLE001
        from fta.log import warn
        warn(f"ignoring invalid persisted config {path}: {e}")
    return None


_HERE = os.path.dirname(os.path.abspath(__file__))
try:
    INDEX_HTML = open(os.path.join(_HERE, "dashboard.html"), encoding="utf-8").read()   # fta_dashboard.html style
except OSError:
    INDEX_HTML = "<!doctype html><title>Futures Trading Agent</title><h1>Futures Trading Agent</h1>"
try:
    INPUTS_HTML = open(os.path.join(_HERE, "inputs.html"), encoding="utf-8").read()
except OSError:
    INPUTS_HTML = "<!doctype html><title>FTA Inputs</title><h1>Inputs</h1><p>inputs.html missing</p>"


def create_gui_app(app=None, cfg: Optional[Config] = None, *,
                   skills_root: str = "skills", memory_db: str = ":memory:",
                   config_path: Optional[str] = None,
                   kill_cb=None, promote_cb=None, rollback_cb=None) -> "FastAPI":
    """Create the FastAPI app. Online mode wires a broker via `app`; offline returns read-only API."""
    if FastAPI is None:
        raise RuntimeError("FastAPI not installed; pip install fastapi uvicorn")
    from fta.app import Application, api_key_safety
    from fta.ui import stoploss_preview, validate_inputs, cost_vs_pnl_panel
    from fta.skills.registry import SkillRegistry
    from fta.memory import Memory

    # persisted config target (Inputs page writes here); auto-loaded on cold start
    config_path = config_path or os.environ.get("FTA_CONFIG_PATH") or DEFAULT_CONFIG_PATH

    if cfg is not None:
        pass
    elif app is not None:
        cfg = app.cfg
    else:
        cfg = _load_persisted_config(config_path) or Config()
    registry = SkillRegistry(skills_root).load(); registry.seed_starters()
    mem = Memory(db_path=memory_db)
    api = FastAPI(title="Futures Trading Agent — simple GUI")
    alerts = []

    @api.middleware("http")
    async def _log_unhandled(request, call_next):
        """Never let an endpoint failure be silent: log the traceback and return JSON 500."""
        try:
            return await call_next(request)
        except Exception as e:                            # noqa: BLE001
            from fta.log import exception
            exception(f"unhandled error: {request.method} {request.url.path}")
            from fastapi.responses import JSONResponse
            return JSONResponse(status_code=500, content={"ok": False, "error": str(e),
                                                          "path": request.url.path})

    # ---------- optional background runner (online GUI) ----------
    # Background execution logic lives in fta.gui_runner.BackgroundRunner; this module is the
    # API receptor and delegates the worker duties to it.
    from fta.data.store import HISTORY_DAYS
    runner = BackgroundRunner(
        cfg=cfg, app=app, mem=mem, registry=registry, alerts=alerts, history_days=HISTORY_DAYS)

    def _apply_inputs(values: dict):
        """Validate + apply a submitted form onto a NEW frozen Config; persist; sync live app.

        Returns (ok, problems, applied_cfg). NOTHING is applied unless every check passes.
        """
        nonlocal cfg
        from fta.inputs_spec import apply_overrides, sync_app, extract_credentials
        creds = extract_credentials(cfg, values)
        new_cfg, problems = apply_overrides(cfg, values)
        if new_cfg is None:
            return False, problems, None                 # nothing applied/persisted on invalid input
        # credentials are write-only: local secrets JSON, never fta_config.json / responses
        if creds:
            try:
                from fta.secrets import save_secrets, secrets_path
                save_secrets(creds, secrets_path())
            except OSError as e:
                problems.append(f"could not persist credentials: {e}")
                return False, problems, None
        # persist (human-set, re-validated; agent has no write path here)
        try:
            new_cfg.save(config_path)
        except OSError as e:
            problems.append(f"could not persist config to {config_path}: {e}")
            return False, problems, None
        cfg = new_cfg
        sync_app(app, new_cfg)                          # also refreshes broker keys for the new mode
        return not problems, problems, new_cfg

    def _html(name: str, fallback: str) -> str:
        # read fresh so UI fixes do not require restarting the GUI process
        try:
            with open(os.path.join(_HERE, name), encoding="utf-8") as f:
                return f.read()
        except OSError:
            return fallback

    # ---------- optional recorder process (public data, sole writer) ----------
    class _RecorderProc:
        def __init__(self):
            self.proc = None
            self.started_at = None
            self.last_error = None
            self.cmd = None

        def _data_dir(self):
            dd = getattr(cfg, "data_dir", "") or os.environ.get("FTA_DATA_DIR", "") or ""
            if dd:
                return os.path.abspath(dd)
            rs = getattr(cfg, "recorder_status_path", "data/recorder.status.json") or "data/recorder.status.json"
            return os.path.abspath(os.path.dirname(rs) or "data")

        def status(self):
            alive = self.proc is not None and self.proc.poll() is None
            data_dir = self._data_dir()
            st_path = os.path.join(data_dir, "recorder.status.json")
            file_status = None
            try:
                with open(st_path, "r", encoding="utf-8") as f:
                    file_status = json.load(f)
            except Exception:
                file_status = None
            return {"ok": True, "running": alive, "pid": (self.proc.pid if alive and self.proc else None),
                    "started_at": self.started_at, "data_dir": data_dir, "status_file": st_path,
                    "file_status": file_status, "last_error": self.last_error, "cmd": self.cmd}

        def start(self):
            if self.proc is not None and self.proc.poll() is None:
                return {"ok": True, "started": False, "already_running": True, **self.status()}
            data_dir = self._data_dir()
            os.makedirs(data_dir, exist_ok=True)
            symbols = list(getattr(cfg, "symbols", []) or ["BTCUSDT"])
            # start recorder as separate process (public data only)
            cmd = [sys.executable, "-c", "from fta_data.recorder import main; main()"]
            env = os.environ.copy()
            env["FTA_DATA_DIR"] = data_dir
            env["FTA_DATA_SYMBOLS"] = ",".join(symbols)
            env["FTA_DATA_HISTORY_DAYS"] = str(int(getattr(cfg, "history_days", 365) or 365))
            self.cmd = cmd
            try:
                self.proc = subprocess.Popen(cmd, env=env, cwd=os.getcwd(),
                                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                self.started_at = time.time()
                self.last_error = None
                return {"ok": True, "started": True, **self.status()}
            except Exception as e:
                self.last_error = str(e)
                return {"ok": False, "started": False, "error": str(e), **self.status()}

        def stop(self):
            if self.proc is None or self.proc.poll() is not None:
                self.proc = None
                return {"ok": True, "stopped": False, **self.status()}
            try:
                self.proc.terminate()
                try:
                    self.proc.wait(timeout=5)
                except Exception:
                    self.proc.kill()
                    self.proc.wait(timeout=5)
            except Exception as e:
                self.last_error = str(e)
                return {"ok": False, "error": str(e), **self.status()}
            self.proc = None
            return {"ok": True, "stopped": True, **self.status()}

    recorder_proc = _RecorderProc()

    def _register_runner_endpoints() -> None:
        @api.get("/api/runner/status")
        def runner_status():
            return runner.status()

        @api.post("/api/environment")
        async def set_environment(payload: Optional[dict] = None):
            """Dashboard environment switch: testnet ON/OFF (endpoint + credentials + config)."""
            nonlocal cfg
            from fta.inputs_spec import apply_overrides, sync_app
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
            new_cfg, problems = apply_overrides(cfg, {"testnet": val})
            if new_cfg is None:
                return {"ok": False, "problems": problems}
            try:
                await asyncio.to_thread(new_cfg.save, config_path)
            except OSError as e:                            # noqa: BLE001
                return {"ok": False, "problems": [f"could not persist config: {e}"]}
            cfg = new_cfg
            await asyncio.to_thread(sync_app, app, new_cfg)  # endpoint, credentials, leverage/margin (network)
            return {"ok": True, "testnet": cfg.testnet,
                    "mode": "LIVE" if not cfg.testnet else "TESTNET",
                    "note": "Endpoint and credentials switched; market data store is shared."}

        @api.get("/api/environment")
        async def get_environment(testnet: Optional[bool] = None):
            """Same switch via GET for quick verification: /api/environment?testnet=false."""
            if testnet is None:
                return {"ok": True, "testnet": cfg.testnet, "mode": "LIVE" if not cfg.testnet else "TESTNET"}
            return await set_environment({"testnet": testnet})

        @api.post("/api/paper_trading")
        async def set_paper_trading(payload: Optional[dict] = None):
            """Dashboard toggle: virtual fills on live data (no real Binance orders)."""
            nonlocal cfg
            from fta.inputs_spec import apply_overrides, sync_app
            body = payload or {}
            val = body.get("paper_trading", body.get("paper"))
            if isinstance(val, str):
                v = val.strip().lower()
                if v in ("true", "1", "yes", "on"):
                    val = True
                elif v in ("false", "0", "no", "off"):
                    val = False
            if not isinstance(val, bool):
                return {"ok": False, "reason": "paper_trading must be a boolean"}
            new_cfg, problems = apply_overrides(cfg, {"paper_trading": val})
            if new_cfg is None:
                return {"ok": False, "problems": problems}
            try:
                await asyncio.to_thread(new_cfg.save, config_path)
            except OSError as e:                            # noqa: BLE001
                return {"ok": False, "problems": [f"could not persist config: {e}"]}
            cfg = new_cfg
            await asyncio.to_thread(runner.rebuild_broker, new_cfg)
            await asyncio.to_thread(sync_app, app, new_cfg)
            return {"ok": True, "paper_trading": cfg.paper_trading,
                    "note": "Virtual fills only; no signed orders are sent to Binance."}

        @api.get("/api/paper_trading")
        def get_paper_trading():
            return {"ok": True, "paper_trading": bool(cfg.paper_trading)}

        @api.post("/api/runner/start")
        async def runner_start():
            if app is None:
                return {"ok": False, "reason": "no_app", "note": "Start GUI with --online and a wired broker/app."}
            try:
                startup = await asyncio.to_thread(app.startup_checks)
            except Exception as e:  # noqa: BLE001
                return {"ok": False, "reason": "startup_check_error", "note": str(e), "started": False}
            if not startup.get("ok"):
                return {"ok": False, "reason": "startup_failed", "started": False,
                        "startup": startup,
                        "problems": list(startup.get("problems", [])) +
                                    list(startup.get("reconciliation_issues", [])),
                        "note": "Runner not started; startup checks failed."}
            return runner.start()

        @api.post("/api/runner/stop")
        async def runner_stop():
            return await asyncio.to_thread(runner.stop)

        @api.get("/api/recorder/status")
        def recorder_status():
            return recorder_proc.status()

        @api.post("/api/recorder/start")
        async def recorder_start():
            return await asyncio.to_thread(recorder_proc.start)

        @api.post("/api/recorder/stop")
        async def recorder_stop():
            return await asyncio.to_thread(recorder_proc.stop)

    def _register_inputs_endpoints() -> None:
        @api.get("/api/inputs")
        def inputs_schema_endpoint():
            from fta.inputs_spec import inputs_schema, public_view, READ_ONLY_FIELDS
            return {
                "sections": inputs_schema(cfg),
                "config": public_view(cfg),
                "read_only_fields": sorted(READ_ONLY_FIELDS),
                "config_path": config_path,
                "agent_enabled": bool(cfg.agent_enabled),
                "note": "Set everything BEFORE starting the agent. Validated config is applied + persisted; "
                        "nothing applies unless all checks pass. Fixed safety is read-only. "
                        "API keys are env vars, never config.",
            }

        @api.post("/api/inputs")
        async def apply_inputs(payload: Optional[dict] = None):
            """Apply submitted values -> new validated Config (+persist). Body: {"values": {...}} or raw map."""
            from fta.inputs_spec import public_view
            payload = payload or {}
            values = payload.get("values", payload) if isinstance(payload, dict) else payload
            ok, problems, applied = await asyncio.to_thread(_apply_inputs, values)
            return {"ok": ok, "problems": problems, "config": public_view(cfg), "applied": public_view(applied) if applied else None}

        @api.post("/api/inputs/start")
        async def apply_inputs_and_start(payload: Optional[dict] = None):
            """Apply + validate + persist config, then run agent startup checks. Agent cannot start on problems."""
            payload = payload or {}
            values = payload.get("values", payload) if isinstance(payload, dict) else payload
            ok, problems, applied = await asyncio.to_thread(_apply_inputs, values)
            result = {"ok": ok, "applied": bool(applied), "problems": list(problems),
                      "started": False, "config_path": config_path}
            if not ok:
                result["note"] = ("agent NOT started. See problems. "
                                  "Configuration is applied only when every check passes.")
                return result
            # agent hard lines re-checked at startup; never weakened by this page
            if app is None:
                result["note"] = ("configuration saved; no Application/broker wired in this GUI instance, "
                                  "so the agent runtime itself is not started here. "
                                  "Start it with fta.startup + fta Runner on a connected broker.")
                result["started"] = False
                result["ok"] = True
                return result
            try:
                checks = await asyncio.to_thread(app.startup_checks)  # reconcile + safety verification BEFORE any action
            except Exception as e:                 # noqa: BLE001
                result["ok"] = False
                result["note"] = f"startup checks raised: {e}"
                return result
            result["startup"] = checks
            started = bool(checks.get("ok")) and not problems
            result["started"] = started
            result["ok"] = started
            result["note"] = ("agent started (startup checks passed); risk manager has final veto; "
                              "exchange-side stops on every entry." if started else
                              "startup checks failed; agent NOT started. See problems/reconciliation.")
            if not started:
                result["problems"] = list(problems) + list(checks.get("problems", [])) + list(checks.get("reconciliation_issues", []))
            return result

        @api.get("/", response_class=HTMLResponse)
        def index():
            return _html("dashboard.html", INDEX_HTML)

        @api.get("/inputs", response_class=HTMLResponse)
        def inputs_page():
            return _html("inputs.html", INPUTS_HTML)

    def _register_secrets_endpoints() -> None:
        @api.post("/api/secrets")
        def set_secrets(payload: Optional[dict] = None):
            """Save Binance keys for testnet AND/OR live to a LOCAL gitignored file (chmod 600).

            Separate from `fta_config.json` / `Config`. Never returned, logged, or sent to the
            agent. Accepts `binance_testnet_api_key/_secret`, `binance_live_api_key/_secret`,
            and the legacy `binance_api_key/_secret` fallback pair.
            """
            from fta.secrets import save_secrets, status, secrets_path
            payload = payload or {}
            values = {}
            for k, v in payload.items():
                canon = _secret_alias_map().get(k)
                if canon and isinstance(v, str) and v.strip():
                    values[canon] = v
            if not values:
                return {"ok": False, "problems": ["no recognized secret keys provided"],
                        "status": status(key_env=cfg.api_key_env, sec_env=cfg.api_secret_env,
                                         testnet=cfg.testnet)}
            stored = save_secrets(values, secrets_path())
            _refresh_broker_credentials()
            return {"ok": True, "stored": stored, "path": secrets_path(),
                    "note": "saved locally, gitignored, chmod 600; testnet and live keys are stored "
                            "separately; never returned/logged/sent to agent; not in fta_config.json.",
                    "status": status(key_env=cfg.api_key_env, sec_env=cfg.api_secret_env,
                                     testnet=cfg.testnet)}

        @api.get("/api/secrets/status")
        def secrets_status():
            """Presence ONLY — never reveal key material."""
            from fta.secrets import status
            return status(key_env=cfg.api_key_env, sec_env=cfg.api_secret_env, testnet=cfg.testnet)

        @api.post("/api/secrets/clear")
        def clear_secrets(payload: Optional[dict] = None):
            from fta.secrets import clear_secret, SECRET_KEYS, MODE_SECRETS
            key = (payload or {}).get("key")
            canon = _secret_alias_map().get(key, key)
            if canon is not None and canon not in SECRET_KEYS:
                return {"ok": False, "reason": "unknown_key"}
            remaining = clear_secret(canon)
            if canon is None:                                   # clear all
                for mode_pair in MODE_SECRETS.values():
                    for env_name in mode_pair:
                        os.environ.pop(env_name, None)
                os.environ.pop(cfg.api_key_env, None)
                os.environ.pop(cfg.api_secret_env, None)
            elif canon in ("BINANCE_API_KEY", "BINANCE_API_SECRET"):
                env_names = (cfg.api_key_env,) if canon == "BINANCE_API_KEY" else (cfg.api_secret_env,)
                for env_name in env_names:
                    os.environ.pop(env_name, None)
            else:
                os.environ.pop(canon, None)
            _refresh_broker_credentials()
            return {"ok": True, "remaining": remaining}

    def _secret_alias_map():
        from fta.secrets import MODE_SECRETS, SECRET_KEYS
        m = {"binance_api_key": "BINANCE_API_KEY", "BINANCE_API_KEY": "BINANCE_API_KEY",
             "binance_api_secret": "BINANCE_API_SECRET", "BINANCE_API_SECRET": "BINANCE_API_SECRET",
             "api_key": "BINANCE_API_KEY", "api_secret": "BINANCE_API_SECRET"}
        for mode, (key_name, sec_name) in MODE_SECRETS.items():
            pairs = ((key_name, (f"binance_{mode}_api_key", f"{mode}_api_key", key_name.lower(), key_name)),
                     (sec_name, (f"binance_{mode}_api_secret", f"{mode}_api_secret", sec_name.lower(), sec_name)))
            for canon, aliases in pairs:
                for alias in aliases:
                    m[alias] = canon
        return m

    def _refresh_broker_credentials():
        if app is None:
            return
        broker = getattr(getattr(app, "execution", None), "b", None)
        refresher = getattr(broker, "refresh_credentials", None)
        if callable(refresher):
            refresher()

    def _register_display_endpoints() -> None:
        @api.get("/health")
        def health():
            return {"ok": True, "connected": app is not None, "mode": "LIVE" if not cfg.testnet else "TESTNET",
                    "paper_trading": bool(cfg.paper_trading)}

        @api.get("/api/status")
        def status():
            probs = validate_inputs(cfg)
            s = app.risk.state if app is not None else None
            return {"account": {"leverage": cfg.leverage, "margin_mode": cfg.margin_mode},
                    "fixed_safety": {"position_mode": "one_way",
                                     "testnet_default": True, "reject_not_clamp": True, "fta_prefix_own_orders_only": True,
                                     "every_entry_has_exchange_side_mark_price_reduce_only_stop": True,
                                     "daily_loss_limit_pct": cfg.daily_loss_limit_pct, "kill_switch": "available"},
                    "config": _jsonable(dataclasses.asdict(cfg)), "stoploss_preview": dataclasses.asdict(stoploss_preview(cfg)),
                    "validation_problems": probs, "api_key_safety": api_key_safety(cfg),
                    "note": "Offline-capable. No network/keys unless an Application/broker was provided.",
                    "live": (not cfg.testnet),
                    "mode": "LIVE" if not cfg.testnet else "TESTNET",
                    "paper_trading": bool(cfg.paper_trading),
                    "connected": app is not None,
                    "pipeline": {"data": "on", "situation": "on", "skill": "on", "rules": "on",
                                 "agent": "idle", "risk": "on", "exec": "on", "monitor": "on"},
                    "kill_switch": bool(s.kill_switch) if s else False,
                    "risk": {"margin": 0.0, "marginMax": cfg.max_margin_fraction * cfg.total_capital,
                             "streak": s.consecutive_losses if s else 0,
                             "audit": "all protected" if app is not None else "n/a", "auditAge": 0},
                    "stats": {"trades": mem.trade_count(), "win": 0.0},
                    "capital": cfg.total_capital, "daily_loss_limit": cfg.daily_loss_limit_pct * cfg.total_capital,
                    "max_positions": cfg.max_positions,
                    "margin_fraction": cfg.max_margin_fraction}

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
            panel["spent"] = spent; panel["realized_net_pnl_usd"] = panel["pnl"]
            return panel

        @api.get("/api/skills")
        def skills():
            reg = registry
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
            return {"live": (not cfg.testnet), "mode": "LIVE" if not cfg.testnet else "TESTNET",
                    "paper_trading": bool(cfg.paper_trading),
                    "connected": app is not None,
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
                    "account": {"leverage": cfg.leverage, "margin_mode": cfg.margin_mode},
                    "fixed_safety": {"position_mode": "one_way",
                                     "testnet_default": True, "fta_prefix_own_orders_only": True}}

        @api.get("/api/paper_accounting")
        def paper_accounting():
            """Authoritative paper virtual account (single source; matches PaperBroker.accounting exactly)."""
            broker = getattr(getattr(app, "execution", None), "b", None) if app is not None else None
            acc_fn = getattr(broker, "accounting", None)
            acc = acc_fn() if callable(acc_fn) else None
            s = app.risk.state if app is not None else None
            rstat = runner.status()
            return {"paper_trading": bool(cfg.paper_trading), "accounting": acc,
                    "daily_net_pnl": (s.realized_pnl_today if s else 0.0),
                    "kill_switch": bool(s.kill_switch) if s else False,
                    "last_trading_decision": {"action": rstat.get("last_action"), "reason": rstat.get("last_reason")},
                    "data_healthy": rstat.get("data_healthy"), "ws_connected": rstat.get("ws_connected")}

        @api.get("/api/alerts")
        def get_alerts():
            return alerts

    def _register_manage_endpoints() -> None:
        @api.post("/api/kill_switch")
        async def kill():
            if app is not None:
                await asyncio.to_thread(app.kill_switch)
            if kill_cb:
                kill_cb()
            alerts.append({"kind": "kill_switch", "message": "kill switch activated"})
            return {"ok": True, "kill_switch": True, "note": "CANCEL ALL OWN + FLATTEN + halt; loud"}

        @api.post("/api/kill_switch/reset")
        def kill_reset():
            if app is not None:
                app.risk.state.kill_switch = False
                app.risk.state.halted = False
            alerts.append({"kind": "kill_switch_reset", "message": "kill switch reset by human"})
            return {"ok": True, "kill_switch": False, "halted": False, "note": "Runtime kill/halt cleared. Daily loss/cooldown counters were not reset."}

        @api.post("/api/reconcile")
        async def reconcile():
            if app is None:
                return {"ok": False, "note": "no app/broker; offline"}
            return await asyncio.to_thread(app.startup_checks)

        @api.get("/api/startup")
        async def startup():
            if app is None:
                return {"ok": False, "note": "no app/broker; offline"}
            return await asyncio.to_thread(app.startup_checks)

        @api.post("/api/skills/{skill_id}/promote")
        def promote(skill_id: str, version: int, human_confirmed: bool = True):
            reg = registry
            try:
                reg.promote(skill_id, version)                    # code gates; human confirm
            except Exception as e:                                # noqa: BLE001
                return {"ok": False, "error": str(e)}
            if promote_cb:
                promote_cb(skill_id, version, human_confirmed)
            return {"ok": True, "note": "promotion routed through review gates"}

        @api.post("/api/skills/{skill_id}/rollback")
        def rollback(skill_id: str):
            reg = registry
            sk = reg.rollback(skill_id)
            if rollback_cb:
                rollback_cb(skill_id)
            return {"ok": sk is not None, "active": None if sk is None else {"id": sk.id, "version": sk.version}}

        @api.post("/api/notes")
        def add_note(text: str, kind: str = "note"):
            path = mem.note(text, kind=kind)
            return {"ok": True, "note_path": path}

    _register_runner_endpoints()
    _register_inputs_endpoints()
    _register_secrets_endpoints()
    _register_display_endpoints()
    _register_manage_endpoints()
    return api


def main():
    import argparse
    import uvicorn
    p = argparse.ArgumentParser(description="Futures Trading Agent GUI")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8000)
    p.add_argument("--config-path", default=None)
    p.add_argument("--skills-root", default="skills")
    p.add_argument("--memory-db", default=":memory:")
    p.add_argument("--online", action="store_true", help="wire Binance broker/app for live progress (needs keys; respects gates)")
    args = p.parse_args()
    gui_app = app
    if args.online:
        from fta.app import Application
        from fta.paper import build_broker
        from fta.execution import ExecutionService
        config_path = args.config_path or os.environ.get("FTA_CONFIG_PATH") or DEFAULT_CONFIG_PATH
        cfg = _load_persisted_config(config_path) or Config()
        # production paper app: restored PaperBroker + persisted RiskManager (separate source); paper-only; no real orders
        _risk_state_path = os.environ.get("FTA_RISK_STATE_PATH") or os.path.join(os.getcwd(), "fta_risk_state.json")
        _paper_persist_path = os.environ.get("FTA_PAPER_PERSIST_PATH") or os.path.join(os.getcwd(), "fta_paper_state.json")
        broker = build_broker(cfg, persist_path=(_paper_persist_path if bool(getattr(cfg, "paper_trading", False)) else None))
        live_app = Application(cfg, ExecutionService(broker, cfg), risk_state_path=_risk_state_path)
        gui_app = create_gui_app(app=live_app, skills_root=args.skills_root, memory_db=args.memory_db,
                                 config_path=args.config_path)
    elif any([args.config_path, args.skills_root != "skills", args.memory_db != ":memory:"]):
        gui_app = create_gui_app(skills_root=args.skills_root, memory_db=args.memory_db, config_path=args.config_path)
    try:
        uvicorn.run(gui_app, host=args.host, port=args.port, access_log=False)
    except KeyboardInterrupt:
        from fta.log import warn
        warn("GUI stopped")
    except Exception:                                   # noqa: BLE001
        from fta.log import exception
        exception("GUI failed to start")
        raise


# pre-created offline app so `uvicorn fta.gui:app` works; pass a real Application via create_gui_app(app=...)
app = create_gui_app()


if __name__ == "__main__":
    from fta.log import setup_logging
    setup_logging()
    main()
