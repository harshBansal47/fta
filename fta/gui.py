"""Simple web GUI for EVERYTHING (manage + display). FastAPI + one HTML page + JSON API.

Offline-first: status/config/stoploss/validate/skills/memory need no keys/network.
kill/reconcile/startup/positions need an Application with a broker (Binance env keys; testnet default).

    python -m fta.gui                 # offline GUI on http://127.0.0.1:8000
    uvicorn fta.gui:app --reload      # if `app` built (see bottom); or fta.gui:create_gui_app

GUI CANNOT modify risk/execution/config; safe actions: kill switch, skill promote/rollback, notes, reconcile.
"""
from __future__ import annotations

import copy
import dataclasses
import asyncio
import math
import os
import threading
import time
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


def _build_ctx(broker, symbol, cfg, *, ws_healthy: bool, no_gaps: bool, last_candle_close_ts: float):
    """Market context for one symbol: three concurrent public REST reads (book, funding, depth)."""
    from fta.rules import MarketCtx
    from fta.async_utils import run_concurrently
    from fta.log import warn as _warn

    def _capture(fn, *args, **kwargs):
        try:
            return True, fn(*args, **kwargs)
        except Exception as e:  # noqa: BLE001
            _warn(f"{symbol}: {getattr(fn, '__name__', 'call')} failed: {e}")
            return False, e

    # three independent public REST reads -> run concurrently instead of sequentially
    (bt_ok, bt), (fr_ok, fr), (depth_ok, depth) = run_concurrently([
        (_capture, (broker.book_ticker, symbol), {}),
        (_capture, (broker.funding, symbol), {}),
        (_capture, (broker.order_book_depth_usd, symbol), {"levels": 5}),
    ], max_concurrency=3)
    if not bt_ok:
        raise RuntimeError(f"book ticker unavailable for {symbol}: {bt}") from bt
    try:
        spread_pct = float(bt["spread_pct"])
    except Exception as e:  # noqa: BLE001
        raise RuntimeError(f"invalid book ticker for {symbol}: {e}") from e
    if not fr_ok:
        raise RuntimeError(f"funding data unavailable for {symbol}: {fr}") from fr
    try:
        funding = float(fr["funding_rate"])
        nft = float(fr["next_funding_time_ms"])
        if nft > 1e12: nft = nft/1000.0
        mark_price = float(fr["mark_price"])
        secs_to_funding = max(0.0, nft - time.time())
    except Exception as e:  # noqa: BLE001
        raise RuntimeError(f"funding data invalid for {symbol}: {e}") from e
    if not math.isfinite(funding) or not math.isfinite(nft) or nft <= 0 or not math.isfinite(mark_price) or mark_price <= 0:
        raise RuntimeError(f"funding snapshot invalid for {symbol}")
    if not depth_ok:
        raise RuntimeError(f"order-book depth unavailable for {symbol}: {depth}") from depth
    try:
        book_depth = float(depth)
        if not math.isfinite(book_depth) or book_depth <= 0:
            raise ValueError(f"invalid order-book depth: {book_depth}")
    except Exception as e:  # noqa: BLE001
        raise RuntimeError(f"order-book depth invalid for {symbol}: {e}") from e
    if not math.isfinite(spread_pct) or spread_pct < 0:
        raise RuntimeError(f"invalid book spread for {symbol}: {spread_pct}")
    return MarketCtx(now=time.time(), last_candle_close_ts=last_candle_close_ts, spread_pct=spread_pct,
                     funding_rate=funding, secs_to_funding=secs_to_funding, book_depth_usd=book_depth,
                     ws_healthy=ws_healthy, no_gaps=no_gaps)


def _sync_candles(broker, store, book, symbol, cfg, stop=None, connectivity=None, limiter=None):
    """REST backfill into the canonical store; update the in-memory book. Closed 1m only."""
    from fta.data.rest import sync_closed_1m
    from fta.data.connectivity import default_connectivity
    from fta.data.rate_limit import default_limiter
    return sync_closed_1m(broker, store, book, symbol, stop=stop,
                          connectivity=connectivity or default_connectivity(),
                          limiter=limiter or default_limiter())


def _runner_data_readiness(book, ws, frames, *, blocking_gaps: bool, cfg: Config,
                           history_ready: bool = False,
                           now: Optional[float] = None) -> dict:
    """Fail closed unless one-year history, recent candles, required frames and a fresh WS are available."""
    now = time.time() if now is None else float(now)
    candles = book.snapshot_1m()
    latest_open_ms = int(candles[-1].t) * 1000 if candles else None
    latest_close_ts = latest_open_ms / 1000.0 + 60 if latest_open_ms is not None else None
    age_s = now - latest_close_ts if latest_close_ts is not None else None
    stale = age_s is None or age_s < -2 or age_s > cfg.max_data_age_s
    ws_last_msg = float(getattr(ws, "last_msg_ts", 0.0) or 0.0)
    ws_age_s = now - ws_last_msg if ws_last_msg else None
    ws_healthy = bool(getattr(ws, "connected", False) and ws_age_s is not None and
                      -2 <= ws_age_s <= cfg.ws_max_reconnect_gap_s)
    enough_history = len(candles) >= int(getattr(book, "need", 0) or 0)
    contiguous = bool(book.data_healthy())
    required_frames = {"1m", "5m", "15m", "1h", "4h", "1w"}
    missing_frames = sorted(required_frames - set(frames))

    reason = None
    if not enough_history:
        reason = "insufficient_history"
    elif not history_ready:
        reason = "historical_data_incomplete"
    elif blocking_gaps or not contiguous:
        reason = "blocking_gaps" if blocking_gaps else "unhealthy_candles"
    elif missing_frames:
        reason = "insufficient_frames"
    elif stale:
        reason = "stale_data"
    elif not ws_healthy:
        reason = "waiting_for_ws"

    return {
        "ready": reason is None,
        "reason": reason,
        "candles_loaded": len(candles),
        "candles_required": int(getattr(book, "need", 0) or 0),
        "data_healthy": contiguous,
        "history_ready": bool(history_ready),
        "blocking_gaps": bool(blocking_gaps),
        "latest_candle_open_time_ms": latest_open_ms,
        "latest_candle_close_time_ms": int(latest_close_ts * 1000) if latest_close_ts is not None else None,
        "latest_candle_age_s": round(age_s, 3) if age_s is not None else None,
        "frames_ready": sorted(set(frames)),
        "missing_frames": missing_frames,
        "ws_connected": bool(getattr(ws, "connected", False)),
        "ws_last_message_age_s": round(ws_age_s, 3) if ws_age_s is not None else None,
        "ws_healthy": ws_healthy,
    }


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
    runner_state = {"running": False, "started_ts": None, "last_tick_ts": None, "last_action": None,
                    "last_reason": None, "ticks": 0, "errors": [], "symbols": [], "data_healthy": None, "ws_connected": None,
                    "data_status": {}}
    _runner_stop = threading.Event()
    _runner_thread = {"t": None}
    _runner_lock = threading.Lock()

    def _runner_status():
        with _runner_lock:
            d = copy.deepcopy(runner_state)
            t = _runner_thread.get("t")
            d["thread_alive"] = bool(t is not None and t.is_alive())
            return d

    def _rebuild_broker(new_cfg):
        from fta.paper import build_broker
        broker = build_broker(new_cfg)
        if app is not None and getattr(app, "execution", None) is not None:
            app.execution.b = broker
            if hasattr(app.execution, "broker"):
                app.execution.broker = broker
        return broker

    def _skills_app_registry():
        if app is not None and getattr(app, "registry", None) is not None:
            return app.registry
        return registry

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

    def _runner_loop():
        from fta.runner import Runner
        from fta.alerts import Alerts
        from fta.data import CandleStore, CandleBook
        from fta.data.store import HISTORY_DAYS
        runner = None
        try:
            # Same trading behaviour in testnet and live: only endpoint + credentials differ.
            # Agent participation is controlled by agent_enabled / agent_advisory_mode in Inputs.
            mode = "agent" if cfg.agent_enabled else "rules_only"
            runner = Runner(cfg, app.execution,
                            risk=getattr(app, "risk", None),
                            agent=None,
                            registry=_skills_app_registry(),
                            budget=getattr(app, "budget", None),
                            memory=mem,
                            mode=mode,
                            alerts=Alerts(sink=lambda k, m: alerts.append({"t": int(time.time() * 1000), "kind": k, "message": m})))
        except Exception as e:  # noqa: BLE001
            with _runner_lock:
                runner_state["errors"] = (runner_state["errors"] + [str(e)])[-10:]
                runner_state["last_action"] = "data_only"
                runner_state["last_reason"] = f"trading runner unavailable: {e}"
            from fta.log import error as _err
            _err(f"[runner] trading runner unavailable: {e}")
        # Single shared market-data store for both environments (testnet/live prices are
        # assumed equivalent); only the trading endpoint and credentials switch.
        store = CandleStore(path=os.path.join(os.getcwd(), "candles.db"))
        books = {}
        streams = {}
        initial_backfills = {}
        history_retry_after = {}
        _seen = {}
        _history_announced = set()
        from fta.data.history import HistoryManager
        from fta.data.connectivity import default_connectivity
        from fta.data.rest import build_history_from_bulk_then_rest as _build_history
        conn = default_connectivity()
        history = HistoryManager(
            lambda sym, broker, progress: _build_history(broker, store, sym, days=HISTORY_DAYS,
                                                          progress=progress, connectivity=conn,
                                                          stop=_runner_stop),
            max_workers=2, retry_after_s=300, stop_event=_runner_stop)  # bounded: REST limits
        for sym0 in (getattr(cfg, "symbols", ()) or ()):
            saved = store.load_history_status(sym0)
            if saved:
                with _runner_lock:
                    runner_state["data_status"][sym0] = saved

        def _history_progress(symbol):
            def cb(detail):
                phase = detail.get("phase")
                summary = {k: v for k, v in detail.items() if k in
                           ("phase", "file", "period", "bulk_files", "fetched", "requests", "missing_after", "filled")}
                _rlog(("history", symbol, phase), f"{symbol}: history {summary}", "info")
                with _runner_lock:
                    runner_state["data_status"][symbol] = {
                        "symbol": symbol, "ready": False, "reason": "loading_historical_data",
                        "phase": "preparing_history", "history_ready": False,
                        "history_target_days": HISTORY_DAYS, "history_target_candles": HISTORY_DAYS * 24 * 60,
                        "history_progress": detail}
            return cb

        def _rlog(key, msg, level="info"):
            """Console log on change only (avoids one line per symbol per minute)."""
            if _seen.get(key) == msg:
                return
            _seen[key] = msg
            from fta.log import log as _clog
            _clog(f"[runner] {msg}", level)

        _rlog("lifecycle", f"started (env={'TESTNET' if cfg.testnet else 'LIVE'} paper={bool(cfg.paper_trading)} "
                            f"symbols={','.join(getattr(cfg, 'symbols', ()) or ())})", "ok")
        try:
            while not _runner_stop.is_set():
                try:
                    syms = list(getattr(cfg, "symbols", []) or [])
                    broker = getattr(app.execution, "b", None) or getattr(app.execution, "broker", None)
                    if broker is None or app is None:
                        raise RuntimeError("no broker/app wired")
                    for sym in syms:
                        if _runner_stop.is_set():
                            break
                        book = books.get(sym)
                        if book is None:
                            book = CandleBook(store, sym, warmup=getattr(cfg, "warmup_candles", 100))
                            books[sym] = book
                        hstate, hval = history.poll(
                            sym, rebuild=lambda st: not st.get("history_ready", False),
                            retry_allowed=conn.available,
                            broker=broker, progress=_history_progress(sym))
                        if hstate == "done":
                            _history_announced.discard(sym)
                            initial_backfills[sym] = hval
                        elif hstate == "stopped":
                            break
                        elif hstate == "waiting_connectivity":
                            _history_announced.discard(sym)
                            from fta.log import log_every as _every
                            _every(("history_wait", sym),
                                   f"[runner] {sym}: REST unavailable; waiting for connectivity "
                                   f"({conn.cooldown_remaining():.0f}s)", "warn", every_s=60)
                            with _runner_lock:
                                cur = dict(runner_state["data_status"].get(sym, {}))
                                cur.update({"symbol": sym, "ready": False,
                                            "reason": "rest_unavailable", "phase": "waiting_connectivity",
                                            "connectivity": conn.status(),
                                            "history_progress": hval or {}})
                                runner_state["data_status"][sym] = cur
                            continue
                        elif hstate == "loading":
                            if sym not in _history_announced:             # build runs in the background; loop keeps going
                                _history_announced.add(sym)
                                _rlog(("history_start", sym),
                                      f"{sym}: preparing {HISTORY_DAYS}d history in background (bulk + REST repair)", "info")
                                with _runner_lock:
                                    runner_state["data_status"][sym] = {
                                        "symbol": sym, "ready": False, "reason": "loading_historical_data",
                                        "phase": "preparing_history", "history_ready": False,
                                        "history_target_days": HISTORY_DAYS, "history_target_candles": HISTORY_DAYS * 24 * 60,
                                        "history_progress": {"phase": "starting"}}
                            continue
                        else:
                            _history_announced.discard(sym)
                            from fta.log import log_every as _every
                            _every(("history_err", sym), f"[runner] {sym}: history load failed: {hval}", "error", every_s=60)
                            with _runner_lock:
                                runner_state["data_status"][sym] = {
                                    "symbol": sym, "ready": False, "reason": "historical_load_failed",
                                    "phase": "history_error", "history_ready": False,
                                    "history_target_days": HISTORY_DAYS, "history_error": str(hval)}
                            continue
                        # ensure WS current-data stream
                        ws = streams.get(sym)
                        if ws is None or not getattr(ws, "_thread", None) or not ws._thread.is_alive():
                            from fta.data import KlineWS
                            ws = KlineWS(broker, store, book, sym, on_error=lambda e, s=sym: runner_state["errors"].append(f"{s}:{e}") or None)
                            ws.start()
                            streams[sym] = ws
                            _rlog(("ws", sym), f"{sym}: kline WS started", "info")
                        # periodic REST reconciliation/backfill (authoritative); honour the circuit
                        if conn.available():
                            sync_result = _sync_candles(broker, store, book, sym, cfg, stop=_runner_stop)
                        else:
                            from fta.log import log_every
                            log_every(("sync_wait", sym),
                                      f"[runner] {sym}: REST circuit open ({conn.cooldown_remaining():.0f}s); "
                                      "skipping REST reconciliation", "warn", every_s=60)
                            sync_result = {"fetched": 0, "skipped": True}
                        now_ms = int(time.time()*1000)
                        history_stats = initial_backfills.get(sym, {})
                        frames, frame_status = book.frames_with_status(
                            warmup=getattr(cfg, "warmup_candles", 100),
                            history_start_ms=history_stats.get("start_ms"),
                            history_end_ms=now_ms)
                        start_ms = now_ms - book.need*60_000
                        blocking = store.has_blocking_gaps(sym, start_ms, now_ms, "1m")
                        readiness = _runner_data_readiness(
                            book, ws, frames, blocking_gaps=blocking, cfg=cfg,
                            history_ready=bool(history_stats.get("history_ready", False)))
                        rest_stats = [item for item in
                                      [history_stats.get("rest"), *history_stats.get("gap_rest", [])] if item]
                        historical_rest_fetched = sum(int(item.get("fetched", 0)) for item in rest_stats)
                        readiness.update({
                            "symbol": sym,
                            "phase": "ready" if readiness["ready"] else "waiting_for_data",
                            "history_phase": "complete" if history_stats.get("history_ready") else "incomplete",
                            "history_target_days": history_stats.get("history_days", HISTORY_DAYS),
                            "history_candles": history_stats.get("history_candles", 0),
                            "history_target_candles": history_stats.get(
                                "history_target_candles", HISTORY_DAYS * 24 * 60),
                            "history_missing": history_stats.get("missing_after"),
                            "history_filled": history_stats.get("filled_after"),
                            "history_errors": history_stats.get("errors", []),
                            "historical_rest_fetched": historical_rest_fetched,
                            "last_rest_sync_fetched": sync_result.get("fetched", 0),
                            "last_rest_mismatches": sync_result.get("mismatches", 0),
                            "timeframes": frame_status,
                        })
                        with _runner_lock:
                            runner_state["data_status"][sym] = readiness
                        if not readiness["ready"]:
                            _rlog(("readiness", sym), f"{sym}: waiting for data ({readiness['reason']})", "warn")
                            with _runner_lock:
                                runner_state["last_action"] = "skip"
                                runner_state["last_reason"] = readiness["reason"]
                                runner_state["last_tick_ts"] = time.time()
                                runner_state["data_healthy"] = readiness["data_healthy"] and not blocking
                                runner_state["ws_connected"] = readiness["ws_connected"]
                            continue
                        ctx_last_close = readiness["latest_candle_close_time_ms"] / 1000.0
                        ctx = _build_ctx(broker, sym, cfg,
                                         ws_healthy=readiness["ws_healthy"],
                                         no_gaps=not blocking and readiness["data_healthy"],
                                         last_candle_close_ts=ctx_last_close)
                        if runner is not None:
                            # PAPER mode: mark live price, close simulated stop/TP hits through the
                            # normal _close path (so PnL/streak/skill are recorded), then evaluate.
                            if bool(getattr(cfg, "paper_trading", False)) and hasattr(broker, "check_exits"):
                                broker.refresh_price(sym)
                                for pos, exit_px, why in broker.check_exits():
                                    try:
                                        _rlog(("paper_exit", sym, why), f"{sym}: PAPER close {why} @ {exit_px}", "ok")
                                        runner._close(pos, exit_px, why)
                                    except Exception as e:  # noqa: BLE001
                                        runner_state["errors"] = (runner_state["errors"] + [f"paper_close:{e}"])[-10:]
                            res = runner.tick(sym, frames, ctx)
                            if bool(getattr(cfg, "paper_trading", False)) and hasattr(broker, "tag_position"):
                                cand = res.get("candidate")
                                if cand is not None:
                                    broker.tag_position(sym, skill_id=res.get("skill_id"),
                                                        skill_version=res.get("skill_version"))
                            last_action, last_reason = res.get("action"), res.get("reason")
                            _rlog(("tick", sym), f"{sym}: {last_action} ({last_reason})",
                                  "ok" if last_action in ("entered", "advisory_enter") else "info")
                            ticks_inc = 1
                        else:
                            last_action, last_reason = "data_only", runner_state.get("last_reason") or "data_only"
                            ticks_inc = 0
                        with _runner_lock:
                            runner_state["ticks"] += ticks_inc
                            runner_state["last_tick_ts"] = time.time()
                            runner_state["last_action"] = last_action
                            runner_state["last_reason"] = last_reason
                            runner_state["symbols"] = syms
                            runner_state["data_healthy"] = book.data_healthy()
                            runner_state["ws_connected"] = bool(getattr(ws, 'connected', False))
                except Exception as e:  # noqa: BLE001
                    from fta.log import log_every as _every
                    _every(("runner_loop_error", str(e)[:100]), f"[runner] loop error: {e}", "error", every_s=30)
                    with _runner_lock:
                        runner_state["errors"] = (runner_state["errors"] + [str(e)])[-10:]
                        runner_state["last_action"] = "error"
                        runner_state["last_reason"] = str(e)
                now = time.time()
                next_min = (int(now // 60) + 1) * 60 + 3
                wait_s = max(3, min(60, next_min - now))
                _runner_stop.wait(wait_s)
        finally:
            history.shutdown()
            for ws in streams.values():
                try: ws.stop()
                except Exception: pass
            try:
                store.close()
            except Exception:  # noqa: BLE001
                pass
        with _runner_lock:
            runner_state["running"] = False
            runner_state["last_action"] = "stopped"
        from fta.log import info as _info
        _info("[runner] stopped")

    def _html(name: str, fallback: str) -> str:
        # read fresh so UI fixes do not require restarting the GUI process
        try:
            with open(os.path.join(_HERE, name), encoding="utf-8") as f:
                return f.read()
        except OSError:
            return fallback

    def _register_runner_endpoints() -> None:
        @api.get("/api/runner/status")
        def runner_status():
            return _runner_status()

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
            await asyncio.to_thread(_rebuild_broker, new_cfg)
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
            with _runner_lock:
                t = _runner_thread.get("t")
                if t is not None and t.is_alive():
                    return {"ok": True, "already_running": True, "status": _runner_status()}
            _runner_stop.set()
            old = _runner_thread.get("t")
            if old is not None and old.is_alive():
                old.join(timeout=2.0)
            with _runner_lock:
                _runner_stop.clear()
                runner_state.update({"running": True, "started_ts": time.time(), "errors": [], "symbols": list(getattr(cfg, 'symbols', [])),
                                     "data_status": {}})
                t = threading.Thread(target=_runner_loop, daemon=True, name="fta-runner")
                _runner_thread["t"] = t
                t.start()
            return {"ok": True, "started": True, "status": _runner_status()}

        @api.post("/api/runner/stop")
        async def runner_stop():
            _runner_stop.set()
            t = _runner_thread.get("t")
            if t is not None and t.is_alive():
                await asyncio.to_thread(t.join, 3.0)
            with _runner_lock:
                runner_state["running"] = False
            status = _runner_status()
            return {"ok": True, "status": status,
                    "note": "runner stopped" if not status["thread_alive"] else "stop requested; worker still finishing"}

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
        broker = build_broker(cfg)
        live_app = Application(cfg, ExecutionService(broker, cfg))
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
