"""Background trading-runner worker for the online GUI.

Holds the runner thread lifecycle and the market-data loop. The FastAPI endpoints in
`fta.gui` act as a thin receptor: they start/stop/status this worker and delegate
background execution here, keeping `fta.gui` focused on HTTP/UI concerns.
"""
from __future__ import annotations

import copy
import os
import math
import threading
import time
from typing import Optional

from fta.config import Config


def _jsonable(o):
    """dataclass->dict but convert inf/nan floats to None (JSON-safe)."""
    if isinstance(o, float) and (math.isinf(o) or math.isnan(o)):
        return None
    if isinstance(o, dict):
        return {k: _jsonable(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [_jsonable(v) for v in o]
    return o


def _build_ctx(broker, symbol, cfg, *, ws_healthy: bool, no_gaps: bool, last_candle_close_ts: float, rest_guard=None):
    """Market context for one symbol: three concurrent public REST reads (book, funding, depth)."""
    from fta.rules import MarketCtx
    from fta.async_utils import run_concurrently
    from fta.log import warn as _warn

    def _capture(fn, *args, attempts: int = 2, weight: float = 1.0, **kwargs):
        """Transient retry (do NOT retry explicit rate-limit bans); still returns False to fail closed."""
        last = None
        for i in range(max(1, attempts)):
            try:
                if rest_guard is not None:
                    banned, rem = rest_guard.banned()
                    if banned:
                        return False, RuntimeError(f"rest_banned:{rem:.0f}s")
                    rest_guard.limiter.acquire(weight=weight)
                return True, fn(*args, **kwargs)
            except Exception as e:  # noqa: BLE001
                last = e
                if rest_guard is not None and (getattr(e, "code", None) in (418, 429) or type(e).__name__ == "BinanceBanned" or "429/418" in str(e)):
                    try:
                        ra = (getattr(e, "headers", None) or {}).get("Retry-After")
                        wait = float(ra) if ra is not None else 60.0
                    except Exception:
                        wait = 60.0
                    try:
                        rest_guard.limiter.pause(wait)
                    except Exception:
                        pass
                    try:
                        from fta_data.ban import write_ban
                        write_ban(rest_guard.data_dir, time.time() + max(1.0, wait), f"http_{getattr(e,'code','429/418')}")
                    except Exception:
                        pass
                    break
                if type(e).__name__ == "BinanceBanned" or "429/418" in str(e):
                    break
                if i + 1 < attempts:
                    time.sleep(min(0.25 * (2 ** i), 1.0))
        _warn(f"{symbol}: {getattr(fn, '__name__', 'call')} failed after {attempts} attempt(s): {type(last).__name__}: {last}")
        return False, last

    # three independent public REST reads -> run concurrently instead of sequentially
    (bt_ok, bt), (fr_ok, fr), (depth_ok, depth) = run_concurrently([
        (_capture, (broker.book_ticker, symbol), {"weight": 1.0}),
        (_capture, (broker.funding, symbol), {"weight": 1.0}),
        (_capture, (broker.order_book_depth_usd, symbol), {"levels": 5, "weight": 2.0}),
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
    from fta.live_adapters import sync_closed_1m
    from fta.data.connectivity import default_connectivity
    from fta.data.rate_limit import default_limiter
    return sync_closed_1m(broker, store, book, symbol, stop=stop,
                          connectivity=connectivity or default_connectivity(),
                          limiter=limiter or default_limiter())


def _runner_data_readiness(book, ws, frames, *, blocking_gaps: bool, cfg: Config,
                           history_ready: bool = False,
                           now: Optional[float] = None,
                           recorder_mode: bool = False) -> dict:
    """Fail closed unless required history/frames/data freshness are available."""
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
    if recorder_mode:
        ws_healthy = True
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


class BackgroundRunner:
    """Background trading-runner worker: owns runner thread state and the market-data loop."""

    def __init__(self, *, cfg: Config, app, mem, registry, alerts: list, history_days: int = 365) -> None:
        self.cfg = cfg
        self.app = app
        self.mem = mem
        self.registry = registry
        self.alerts = alerts
        self.history_days = int(history_days)
        self.runner_state = {"running": False, "started_ts": None, "last_tick_ts": None, "last_action": None,
                              "last_reason": None, "ticks": 0, "errors": [], "symbols": [], "data_healthy": None, "ws_connected": None,
                              "data_status": {}, "dataset_unpinned": False, "dataset_repaired": False}
        self._runner_stop = threading.Event()
        self._runner_thread: dict = {"t": None}
        self._runner_lock = threading.Lock()
        self.books: dict = {}
        self.streams: dict = {}
        self.initial_backfills: dict = {}
        self._history_announced: set = set()
        self._seen: dict = {}
        self.history = None
        self.conn = None

    # ---------- lifecycle ----------
    def status(self) -> dict:
        with self._runner_lock:
            d = copy.deepcopy(self.runner_state)
            t = self._runner_thread.get("t")
            d["thread_alive"] = bool(t is not None and t.is_alive())
            return d

    def start(self) -> dict:
        try:
            from fta_data import log as _dlog
            from fta.log import log as _elog
            _dlog.set_sink(_elog)
        except Exception:
            pass
        with self._runner_lock:
            t = self._runner_thread.get("t")
            if t is not None and t.is_alive():
                return {"ok": True, "already_running": True, "status": self.status()}
        self._runner_stop.set()
        old = self._runner_thread.get("t")
        if old is not None and old.is_alive():
            old.join(timeout=2.0)
        with self._runner_lock:
            self._runner_stop.clear()
            self.runner_state.update({"running": True, "started_ts": time.time(), "errors": [], "symbols": list(getattr(self.cfg, 'symbols', [])),
                                     "data_status": {}})
            t = threading.Thread(target=self.run_loop, daemon=True, name="fta-runner")
            self._runner_thread["t"] = t
            t.start()
        return {"ok": True, "started": True, "status": self.status()}

    def stop(self) -> dict:
        self._runner_stop.set()
        t = self._runner_thread.get("t")
        if t is not None and t.is_alive():
            t.join(3.0)
        with self._runner_lock:
            self.runner_state["running"] = False
        # shutdown: persist risk + paper broker before restart; persistence failure not silently successful; no real orders
        if self.app is not None and hasattr(self.app, "shutdown"):
            try: self.app.shutdown()
            except Exception: 
                if hasattr(self.app, "risk"): self.app.risk.halt()
        status = self.status()
        return {"ok": True, "status": status,
                "note": "runner stopped" if not status["thread_alive"] else "stop requested; worker still finishing"}

    # ---------- helpers ----------
    def rebuild_broker(self, new_cfg) -> None:
        from fta.paper import build_broker
        # reuse existing persisted paper + risk paths so restart/rebuild restores; never clears risk safety
        pp = None
        if self.app is not None and getattr(self.app, "execution", None) is not None:
            cur = self.app.execution.b
            pp = getattr(cur, "persist_path", None)
        broker = build_broker(new_cfg, persist_path=pp)
        if self.app is not None and getattr(self.app, "execution", None) is not None:
            self.app.execution.b = broker
            if hasattr(self.app.execution, "broker"):
                self.app.execution.broker = broker
            # re-run recovery + reconciliation + exposure rebuild; cannot silently clear kill/daily; halt on failure
            if hasattr(self.app, "startup_checks"):
                try:
                    self.app.startup_checks()
                except Exception as e:  # noqa: BLE001
                    if hasattr(self.app, "risk"): self.app.risk.halt()
                    with self._runner_lock:
                        self.runner_state["errors"] = (self.runner_state["errors"] + [f"rebuild_reconcile:{e}"])[-10:]

    def skills_registry(self):
        if self.app is not None and getattr(self.app, "registry", None) is not None:
            return self.app.registry
        return self.registry

    # ---------- background loop ----------
    def run_loop(self) -> None:
        from fta.runner import Runner
        from fta.alerts import Alerts
        from fta.data import CandleStore
        from fta.features import CandleBook
        from fta.data.history import HistoryManager
        from fta.data.connectivity import default_connectivity
        from fta.data.rest import build_history_from_bulk_then_rest as _build_history
        from fta.log import info as _info

        runner = None
        try:
            # Same trading behaviour in testnet and live: only endpoint + credentials differ.
            # Agent participation is controlled by agent_enabled / agent_advisory_mode in Inputs.
            mode = "agent" if self.cfg.agent_enabled else "rules_only"
            # RECOVERY before any new entry: PaperBroker restored -> RiskManager restored -> reconcile -> exposure rebuilt;
            # no new trading decision before all required recovery steps succeed; failure -> halt. No live-order path added.
            if self.app is not None and hasattr(self.app, "startup_checks") and not getattr(self.app, "_started", False):
                try:
                    self.app.startup_checks()
                except Exception as e:  # noqa: BLE001
                    if hasattr(self.app, "risk"): self.app.risk.halt()
                    with self._runner_lock:
                        self.runner_state["errors"] = (self.runner_state["errors"] + [f"startup_recovery:{e}"])[-10:]
            runner = Runner(self.cfg, self.app.execution,
                            risk=getattr(self.app, "risk", None),
                            agent=None,
                            registry=self.skills_registry(),
                            budget=getattr(self.app, "budget", None),
                            memory=self.mem,
                            mode=mode,
                            alerts=Alerts(sink=lambda k, m: self.alerts.append({"t": int(time.time() * 1000), "kind": k, "message": m})))
        except Exception as e:  # noqa: BLE001
            with self._runner_lock:
                self.runner_state["errors"] = (self.runner_state["errors"] + [str(e)])[-10:]
                self.runner_state["last_action"] = "data_only"
                self.runner_state["last_reason"] = f"trading runner unavailable: {e}"
            from fta.log import error as _err
            _err(f"[runner] trading runner unavailable: {e}")
        # Single shared market-data store for both environments (testnet/live prices are
        # assumed equivalent); only the trading endpoint and credentials switch.
        _recorder_mode = str(getattr(self.cfg, "data_source", "embedded")) == "recorder"
        try:
            store = CandleStore(path=self._candles_db_path(), readonly=_recorder_mode)
        except Exception as e:
            from fta.log import error as _err
            _err(f"[runner] store open failed ({'recorder' if _recorder_mode else 'embedded'} mode): {e}")
            with self._runner_lock:
                reason = "data_missing" if _recorder_mode else "store_open_failed"
                self.runner_state["errors"] = (self.runner_state["errors"] + [str(e)])[-10:]
                self.runner_state["last_action"] = "skip"
                self.runner_state["last_reason"] = reason
                self.runner_state["data_healthy"] = False
                for _sym in (getattr(self.cfg, "symbols", []) or []):
                    self.runner_state["data_status"][_sym] = {"symbol": _sym, "ready": False, "reason": reason, "phase": "waiting_for_data"}
            # fail closed: never open entries; keep thread alive so stop/status works
            while not self._runner_stop.is_set():
                self._runner_stop.wait(5.0)
            with self._runner_lock:
                self.runner_state["running"] = False
                self.runner_state["last_action"] = "stopped"
            _info("[runner] stopped")
            return
        # Phase 1: pin data version; record manifest hash at runner start (log + Memory.note; no schema change; trades untouched)
        try:
            from fta.data.manifest import record_manifest_at_runner_start
            _mem = self.mem or getattr(self.app, "memory", None)
            record_manifest_at_runner_start(_mem, store.base_dir, store.meta_path,
                                            list(getattr(self.cfg, "symbols", []) or []), intervals=("1m",),
                                            log=lambda *_a, **_k: None, stop_event=self._runner_stop)   # durable recording via fta.log + Memory.note inside
            _flags = getattr(record_manifest_at_runner_start, "last_flags", {}) or {}
            with self._runner_lock:
                self.runner_state["dataset_unpinned"] = bool(_flags.get("dataset_unpinned", False))
                self.runner_state["dataset_repaired"] = bool(_flags.get("dataset_repaired", False))
        except Exception as e:  # noqa: BLE001
            from fta.log import warn as _warn; _warn(f"[runner] manifest recording failed: {e}")
        books = {}
        streams = {}
        initial_backfills = {}
        history_retry_after = {}
        _seen = self._seen
        _history_announced = self._history_announced
        conn = default_connectivity()
        try:
            from fta.rest_guard import RestGuard
            rest_guard = RestGuard(self._data_dir(), weight_budget_per_min=float(getattr(self.cfg, "rest_weight_budget_per_min", 300.0)))
        except Exception:
            rest_guard = None
        if _recorder_mode:
            _hdays = self.history_days
            class _ReadyHistory:
                def poll(self, sym, rebuild=None, retry_allowed=None, broker=None, progress=None):
                    now_ms = int(time.time()*1000)
                    start_ms = now_ms - _hdays*86400*1000
                    try:
                        last = store.last_open_time(sym, "1m")
                        if last is None:
                            return ("done", {"history_ready": False, "history_days": _hdays, "history_target_candles": _hdays*24*60, "history_candles": 0, "missing_after": _hdays*24*60, "reason": "data_missing"})
                        last_ms = int(last) * 1000 if int(last) < 10_000_000_000 else int(last)
                        # require some recent data and roughly enough history
                        age_s = (now_ms - (last_ms + 60000)) / 1000.0
                        if age_s > max(120.0, float(getattr(self_cfg, "max_data_age_s", 90.0)) * 3):
                            # stale; still report not ready as history/data issue
                            pass
                        # cheap count: check if we have at least start boundary
                        paths = store._iter_partition_paths(sym, "1m")
                        if not paths:
                            return ("done", {"history_ready": False, "history_days": _hdays, "history_target_candles": _hdays*24*60, "history_candles": 0, "missing_after": _hdays*24*60, "reason": "data_missing"})
                        # use manifest/row estimate: just ensure last is recent enough and at least one day exists
                        candles = 0
                        try:
                            # sample: count last day only for cheap check
                            rows = store.read_table(sym, "1m", start_ms=max(start_ms, now_ms-86400*1000), end_ms=now_ms)
                            candles = len(rows)
                        except Exception:
                            candles = 0
                        ready = last_ms >= start_ms and candles > 0
                        return ("done", {"history_ready": bool(ready), "start_ms": start_ms, "end_ms": now_ms, "history_days": _hdays, "history_candles": candles, "history_target_candles": _hdays*24*60, "missing_after": 0 if ready else _hdays*24*60, "filled_after": 0, "errors": [], "rest": {}, "gap_rest": []})
                    except Exception as e:
                        return ("done", {"history_ready": False, "history_days": _hdays, "history_target_candles": _hdays*24*60, "history_candles": 0, "missing_after": _hdays*24*60, "reason": "data_missing", "error": str(e)})
                def shutdown(self): pass
            self_cfg = self.cfg
            history = _ReadyHistory()
        else:
            history = HistoryManager(
                lambda sym, broker, progress: _build_history(broker, store, sym, days=self.history_days,
                                                              progress=progress, connectivity=conn,
                                                              stop=self._runner_stop),
                max_workers=2, retry_after_s=300, stop_event=self._runner_stop)  # bounded: REST limits
        for sym0 in (getattr(self.cfg, "symbols", ()) or ()):
            try:
                saved = store.load_history_status(sym0)
            except Exception:
                saved = None
            if saved:
                with self._runner_lock:
                    self.runner_state["data_status"][sym0] = saved

        def _history_progress(symbol):
            def cb(detail):
                phase = detail.get("phase")
                summary = {k: v for k, v in detail.items() if k in
                           ("phase", "file", "period", "bulk_files", "fetched", "requests", "missing_after", "filled")}
                _rlog(("history", symbol, phase), f"{symbol}: history {summary}", "info")
                with self._runner_lock:
                    self.runner_state["data_status"][symbol] = {
                        "symbol": symbol, "ready": False, "reason": "loading_historical_data",
                        "phase": "preparing_history", "history_ready": False,
                        "history_target_days": self.history_days, "history_target_candles": self.history_days * 24 * 60,
                        "history_progress": detail}
            return cb

        def _rlog(key, msg, level="info"):
            """Console log on change only (avoids one line per symbol per minute)."""
            if _seen.get(key) == msg:
                return
            _seen[key] = msg
            from fta.log import log as _clog
            _clog(f"[runner] {msg}", level)

        self._cur_day = None                                 # UTC day for daily-loss reset (RiskManager.new_day)
        _rlog("lifecycle", f"started (env={'TESTNET' if self.cfg.testnet else 'LIVE'} paper={bool(self.cfg.paper_trading)} "
                            f"symbols={','.join(getattr(self.cfg, 'symbols', ()) or ())})", "ok")
        try:
            while not self._runner_stop.is_set():
                try:
                    _day = int(time.time() // 86400)
                    if getattr(self, "_cur_day", None) is not None and _day != self._cur_day:
                        self._runner_stop                     # noop
                        if runner is not None:
                            runner.risk.new_day()             # daily reset: kill + daily loss + streak + cooldown
                    self._cur_day = _day
                    syms = list(getattr(self.cfg, "symbols", []) or [])
                    broker = getattr(self.app.execution, "b", None) or getattr(self.app.execution, "broker", None)
                    if broker is None or self.app is None:
                        raise RuntimeError("no broker/app wired")
                    # M5b: bounded wait once per tick across symbols; skip when already stale
                    if _recorder_mode and syms and not self._runner_stop.is_set():
                        try:
                            _sym0 = syms[0]
                            _last0 = store.last_open_time(_sym0, "1m")
                            if _last0 is not None:
                                _lot0 = float(_last0)
                                _lot0 = _lot0/1000.0 if _lot0 > 10_000_000_000 else _lot0
                                _stale_limit = float(getattr(self.cfg, "recorder_stale_s", 120.0) or 120.0)
                                if (time.time() - (_lot0 + 60.0)) <= _stale_limit:
                                    _wait_s = max(0.0, min(float(getattr(self.cfg, "recorder_wait_s", 10.0) or 10.0), 10.0))
                                    _expected = ((int(time.time()*1000) // 60000) * 60000 - 60000) / 1000.0
                                    _deadline = time.time() + _wait_s
                                    while not self._runner_stop.is_set() and time.time() < _deadline:
                                        _cur = store.last_open_time(_sym0, "1m")
                                        if _cur is not None:
                                            _cv = float(_cur); _cv = _cv/1000.0 if _cv > 10_000_000_000 else _cv
                                            if _cv >= _expected:
                                                break
                                        self._runner_stop.wait(0.2)
                        except Exception:
                            pass
                    for sym in syms:
                        if self._runner_stop.is_set():
                            break
                        # M5e: ban blocks entries early (fail closed)
                        if rest_guard is not None:
                            _banned, _rem = rest_guard.banned()
                            if _banned:
                                with self._runner_lock:
                                    self.runner_state["data_status"][sym] = {"symbol": sym, "ready": False, "reason": "rest_banned", "phase": "waiting_for_data"}
                                    self.runner_state["last_action"] = "skip"
                                    self.runner_state["last_reason"] = "rest_banned"
                                    self.runner_state["last_tick_ts"] = time.time()
                                continue
                        book = self.books.get(sym)
                        if book is None:
                            book = CandleBook(store, sym, warmup=getattr(self.cfg, "warmup_candles", 100))
                            self.books[sym] = book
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
                            with self._runner_lock:
                                cur = dict(self.runner_state["data_status"].get(sym, {}))
                                cur.update({"symbol": sym, "ready": False,
                                            "reason": "rest_unavailable", "phase": "waiting_connectivity",
                                            "connectivity": conn.status(),
                                            "history_progress": hval or {}})
                                self.runner_state["data_status"][sym] = cur
                            continue
                        elif hstate == "loading":
                            if sym not in _history_announced:             # build runs in the background; loop keeps going
                                _history_announced.add(sym)
                                _rlog(("history_start", sym),
                                      f"{sym}: preparing {self.history_days}d history in background (bulk + REST repair)", "info")
                                with self._runner_lock:
                                    self.runner_state["data_status"][sym] = {
                                        "symbol": sym, "ready": False, "reason": "loading_historical_data",
                                        "phase": "preparing_history", "history_ready": False,
                                        "history_target_days": self.history_days, "history_target_candles": self.history_days * 24 * 60,
                                        "history_progress": {"phase": "starting"}}
                            continue
                        else:
                            _history_announced.discard(sym)
                            from fta.log import log_every as _every
                            _every(("history_err", sym), f"[runner] {sym}: history load failed: {hval}", "error", every_s=60)
                            with self._runner_lock:
                                self.runner_state["data_status"][sym] = {
                                    "symbol": sym, "ready": False, "reason": "historical_load_failed",
                                    "phase": "history_error", "history_ready": False,
                                    "history_target_days": self.history_days, "history_error": str(hval)}
                            continue
                        if _recorder_mode:
                            # recorder mode: read-only tail ingest from store; no WS/sync/writers
                            ws = None
                            sync_result = {"fetched": 0, "skipped": True, "mode": "recorder"}
                            now_ms = int(time.time()*1000)
                            # tail read only (range-pruned)
                            try:
                                last_seen = getattr(book, "last_open_time_ms", None)
                                if last_seen is None:
                                    book.hydrate(end_ms=(now_ms//60000)*60000)
                                else:
                                    rows = store.read_table(sym, "1m", start_ms=int(last_seen)+60000, end_ms=(now_ms//60000)*60000)
                                    if rows:
                                        book.merge_closed(rows, replace=False)
                            except Exception as e:
                                _rlog(("rec_read", sym), f"{sym}: recorder read failed: {e}", "warn")
                            history_stats = {"history_ready": True, "start_ms": now_ms-self.history_days*86400*1000, "end_ms": now_ms, "history_days": self.history_days, "history_candles": 0, "history_target_candles": self.history_days*24*60, "missing_after": 0, "filled_after": 0, "errors": [], "rest": {}, "gap_rest": []}
                            # primary: last closed candle age from store. secondary: status file.
                            rec_status_path = self._recorder_status_path()
                            rec_ok = False
                            rec_reason = "recorder_down"
                            try:
                                last_ot_store = store.last_open_time(sym, "1m")
                                if last_ot_store is None:
                                    rec_reason = "data_missing"
                                else:
                                    lot = float(last_ot_store)
                                    if lot > 10_000_000_000:
                                        lot = lot / 1000.0
                                    last_age_s = time.time() - (lot + 60.0)
                                    stale_limit = float(getattr(self.cfg, "recorder_stale_s", 120.0) or 120.0)
                                    if last_age_s > stale_limit:
                                        rec_reason = "data_stale"
                                    else:
                                        rec_ok = True
                                        rec_reason = None
                                # secondary: status file (must exist and match dir; stale status is also bad)
                                import json as _json, os as _os
                                try:
                                    with open(rec_status_path, "r", encoding="utf-8") as _f:
                                        rs = _json.load(_f)
                                    rec_dir = str(rs.get("data_dir", ""))
                                    if rec_dir and _os.path.abspath(rec_dir) != _os.path.abspath(_os.path.dirname(self._candles_db_path())) and _os.path.abspath(rec_dir) != _os.path.abspath(_os.getcwd()):
                                        rec_ok = False
                                        rec_reason = "recorder_data_dir_mismatch"
                                    else:
                                        mtime = _os.path.getmtime(rec_status_path)
                                        if (time.time() - mtime) > float(getattr(self.cfg, "recorder_stale_s", 120.0) or 120.0):
                                            rec_ok = False
                                            rec_reason = "data_stale"
                                except Exception:
                                    rec_ok = False
                                    rec_reason = "recorder_down"
                                # M5f: manifest/store coverage must cover history_days and no blocking gaps
                                if rec_ok:
                                    try:
                                        mp = os.path.join(store.base_dir, "_manifest", f"{sym}_1m.json")
                                        m = {}
                                        if os.path.exists(mp):
                                            with open(mp, "r", encoding="utf-8") as _mf:
                                                m = _json.load(_mf)
                                        first_ot = m.get("first_open_time")
                                        last_ot_m = m.get("last_open_time")
                                        # fallback to store coverage if manifest missing
                                        if first_ot is None or last_ot_m is None:
                                            last_ot_m = store.last_open_time(sym, "1m")
                                            # approximate first by reading earliest known row in range
                                            rows0 = store.read_table(sym, "1m", start_ms=0, end_ms=now_ms - self.history_days*86400*1000 + 86400*1000)
                                            if rows0:
                                                r0 = rows0[0]
                                                first_ot = r0[0] if isinstance(r0, (list, tuple)) else getattr(r0, "open_time", getattr(r0, "t", None))
                                            else:
                                                first_ot = None
                                        target_start = now_ms - self.history_days*86400*1000
                                        target_end = (now_ms//60000)*60000 - 60000
                                        def _ms(v):
                                            v=float(v); return int(v*1000) if v < 10_000_000_000 else int(v)
                                        cov_ok = (first_ot is not None and last_ot_m is not None
                                                  and _ms(first_ot) <= target_start + 86400*1000
                                                  and _ms(last_ot_m) >= target_end - 120000)
                                        gaps_ok = not store.has_blocking_gaps(sym, target_start, (now_ms//60000)*60000, "1m")
                                        if not cov_ok or not gaps_ok:
                                            rec_ok = False
                                            rec_reason = "historical_data_incomplete"
                                            history_stats["history_ready"] = False
                                    except Exception:
                                        rec_ok = False
                                        rec_reason = "historical_data_incomplete"
                                        history_stats["history_ready"] = False
                            except Exception:
                                rec_ok = False
                                rec_reason = "data_missing"
                            if not rec_ok:
                                with self._runner_lock:
                                    self.runner_state["data_status"][sym] = {"symbol": sym, "ready": False, "reason": rec_reason, "phase": "waiting_for_data", "history_ready": False}
                                    self.runner_state["last_action"] = "skip"
                                    self.runner_state["last_reason"] = rec_reason
                                    self.runner_state["last_tick_ts"] = time.time()
                                    self.runner_state["data_healthy"] = False
                                    self.runner_state["ws_connected"] = False
                                continue
                        else:
                            # ensure WS current-data stream
                            ws = streams.get(sym)
                            if ws is None or not getattr(ws, "_thread", None) or not ws._thread.is_alive():
                                from fta.live_adapters import KlineWS
                                ws = KlineWS(broker, store, book, sym, on_error=lambda e, s=sym: self.runner_state["errors"].append(f"{s}:{e}") or None)
                                ws.start()
                                streams[sym] = ws
                                _rlog(("ws", sym), f"{sym}: kline WS started", "info")
                            # periodic REST reconciliation/backfill (authoritative); honour the circuit
                            if conn.available():
                                sync_result = _sync_candles(broker, store, book, sym, self.cfg, stop=self._runner_stop)
                            else:
                                from fta.log import log_every
                                log_every(("sync_wait", sym),
                                          f"[runner] {sym}: REST circuit open ({conn.cooldown_remaining():.0f}s); "
                                          "skipping REST reconciliation", "warn", every_s=60)
                                sync_result = {"fetched": 0, "skipped": True}
                            now_ms = int(time.time()*1000)
                            history_stats = initial_backfills.get(sym, {})
                        frames, frame_status = book.frames_with_status(
                            warmup=getattr(self.cfg, "warmup_candles", 100),
                            history_start_ms=history_stats.get("start_ms"),
                            history_end_ms=now_ms)
                        _digest_path = os.environ.get("FTA_FRAME_DIGEST_LOG")
                        if _digest_path:
                            try:
                                import hashlib, json as _json
                                _fields=("close","high","low","prev_high","prev_low","ema20","ema50","rsi","rsi_prev","adx","atr","atr_ratio","hist","hist_prev","rel_vol","swing_low","swing_high","macd","macd_signal","vwap","hist_prev2","rsi_prev2")
                                _payload={k:(None if v is None else {f:getattr(v,f) for f in _fields}) for k,v in (frames or {}).items()}
                                _h=hashlib.sha256(_json.dumps(_payload, sort_keys=True, default=str).encode()).hexdigest()
                                with open(_digest_path,"a",encoding="utf-8") as _df:
                                    _df.write(_json.dumps({"ts":time.time(),"symbol":sym,"digest":_h})+"\n")
                            except Exception:
                                pass
                        start_ms = now_ms - book.need*60_000
                        blocking = store.has_blocking_gaps(sym, start_ms, now_ms, "1m")
                        readiness = _runner_data_readiness(
                            book, ws, frames, blocking_gaps=blocking, cfg=self.cfg,
                            history_ready=bool(history_stats.get("history_ready", False)),
                            recorder_mode=bool(_recorder_mode))
                        rest_stats = [item for item in
                                      [history_stats.get("rest"), *history_stats.get("gap_rest", [])] if item]
                        historical_rest_fetched = sum(int(item.get("fetched", 0)) for item in rest_stats)
                        readiness.update({
                            "symbol": sym,
                            "phase": "ready" if readiness["ready"] else "waiting_for_data",
                            "history_phase": "complete" if history_stats.get("history_ready") else "incomplete",
                            "history_target_days": history_stats.get("history_days", self.history_days),
                            "history_candles": history_stats.get("history_candles", 0),
                            "history_target_candles": history_stats.get(
                                "history_target_candles", self.history_days * 24 * 60),
                            "history_missing": history_stats.get("missing_after"),
                            "history_filled": history_stats.get("filled_after"),
                            "history_errors": history_stats.get("errors", []),
                            "historical_rest_fetched": historical_rest_fetched,
                            "last_rest_sync_fetched": sync_result.get("fetched", 0),
                            "last_rest_mismatches": sync_result.get("mismatches", 0),
                            "timeframes": frame_status,
                        })
                        with self._runner_lock:
                            self.runner_state["data_status"][sym] = readiness
                        # M5d: periodic re-validation of last 2 days partition hashes
                        try:
                            self._maybe_revalidate_recent(sym, store, book, _recorder_mode=_recorder_mode)
                            book = self.books.get(sym, book)
                        except Exception as _e:
                            _rlog(("reval_err2", sym), f"{sym}: re-validation error: {_e}", "warn")
                        if not readiness["ready"]:
                            _rlog(("readiness", sym), f"{sym}: waiting for data ({readiness['reason']})", "warn")
                            with self._runner_lock:
                                self.runner_state["last_action"] = "skip"
                                self.runner_state["last_reason"] = readiness["reason"]
                                self.runner_state["last_tick_ts"] = time.time()
                                self.runner_state["data_healthy"] = readiness["data_healthy"] and not blocking
                                self.runner_state["ws_connected"] = readiness["ws_connected"]
                            continue
                        ctx_last_close = readiness["latest_candle_close_time_ms"] / 1000.0
                        # m5e: if REST banned, block entries (fail closed) before building ctx
                        if rest_guard is not None:
                            _banned, _rem = rest_guard.banned()
                            if _banned:
                                with self._runner_lock:
                                    self.runner_state["data_status"][sym] = {"symbol": sym, "ready": False, "reason": "rest_banned", "phase": "waiting_for_data"}
                                    self.runner_state["last_action"] = "skip"
                                    self.runner_state["last_reason"] = "rest_banned"
                                    self.runner_state["last_tick_ts"] = time.time()
                                continue
                        ctx = _build_ctx(broker, sym, self.cfg,
                                         ws_healthy=readiness["ws_healthy"],
                                         no_gaps=not blocking and readiness["data_healthy"],
                                         last_candle_close_ts=ctx_last_close,
                                         rest_guard=rest_guard)
                        if runner is not None:
                            # PAPER mode: mark live price, close simulated stop/TP hits through the
                            # normal _close path (so PnL/streak/skill are recorded), then evaluate.
                            # Limitation: paper exit evaluation depends on fresh price; during a ban refresh is skipped.
                            if bool(getattr(self.cfg, "paper_trading", False)) and hasattr(broker, "check_exits"):
                                if rest_guard is not None:
                                    _b, _ = rest_guard.banned()
                                    if not _b:
                                        okp, _ = rest_guard.call(broker.refresh_price, sym, weight=1.0)
                                        _ = okp
                                else:
                                    broker.refresh_price(sym)
                                # automatic funding accrual at applicable exchange funding events (idempotent; no fabricated)
                                if hasattr(broker, "process_funding_event"):
                                    try:
                                        fr = broker.funding(sym) or {}
                                        nft = int(fr.get("next_funding_time_ms", 0) or 0)
                                        if nft and int(time.time() * 1000) >= nft:
                                            broker.process_funding_event(sym, event_id=str(nft),
                                                                         funding_rate=float(fr.get("funding_rate", 0.0) or 0.0),
                                                                         funding_time_ms=nft, mark_price=float(fr.get("mark_price", 0.0) or 0.0) or None)
                                    except Exception:  # noqa: BLE001
                                        pass
                                # 1) paper stop/TP exits first -> _close; closed positions not re-processed
                                for pos, exit_px, why in broker.check_exits():
                                    try:
                                        _rlog(("paper_exit", sym, why), f"{sym}: PAPER close {why} @ {exit_px}", "ok")
                                        runner._close(pos, exit_px, why)
                                    except Exception as e:  # noqa: BLE001
                                        self.runner_state["errors"] = (self.runner_state["errors"] + [f"paper_close:{e}"])[-10:]
                                        # a monitoring/exit failure must not silently make an unprotected position look healthy
                                        if not runner.execution._has_stop(sym, getattr(pos, "side", "long")):
                                            try: runner.execution.flatten(sym); _rlog(("protect", sym), f"{sym}: protective flatten after exit error", "warn")
                                            except Exception: pass
                                # 2) monitor STILL-OPEN paper positions (breakeven/trail/time/invalidation/emergency; tighten-only; no dup)
                                open_pos = broker._positions.get(sym) if hasattr(broker, "_positions") else None
                                if open_pos is not None:
                                    try:
                                        runner.monitor_position(open_pos, broker.mark_price(sym), frames.get("5m"), ctx, time.time())
                                        # if monitor closed it, don't re-process; if still open, ensure protection
                                        if broker._positions.get(sym) is open_pos and not runner.execution._has_stop(sym, open_pos.side):
                                            _rlog(("protect", sym), f"{sym}: position lacks protective stop after monitor; flattening", "warn")
                                            runner.execution.flatten(sym)
                                    except Exception as e:  # noqa: BLE001
                                        self.runner_state["errors"] = (self.runner_state["errors"] + [f"monitor:{e}"])[-10:]
                                        # monitoring failure must not silently make an unprotected position look healthy
                                        if broker._positions.get(sym) is not None and not runner.execution._has_stop(sym, open_pos.side):
                                            try: runner.execution.flatten(sym); _rlog(("protect", sym), f"{sym}: protective flatten after monitor error", "warn")
                                            except Exception: pass
                            res = runner.tick(sym, frames, ctx)
                            if bool(getattr(self.cfg, "paper_trading", False)) and hasattr(broker, "tag_position"):
                                cand = res.get("candidate")
                                if cand is not None:
                                    broker.tag_position(sym, skill_id=res.get("skill_id"),
                                                        skill_version=res.get("skill_version"))
                            last_action, last_reason = res.get("action"), res.get("reason")
                            _rlog(("tick", sym), f"{sym}: {last_action} ({last_reason})",
                                  "ok" if last_action in ("entered", "advisory_enter") else "info")
                            ticks_inc = 1
                        else:
                            last_action, last_reason = "data_only", self.runner_state.get("last_reason") or "data_only"
                            ticks_inc = 0
                        with self._runner_lock:
                            self.runner_state["ticks"] += ticks_inc
                            self.runner_state["last_tick_ts"] = time.time()
                            self.runner_state["last_action"] = last_action
                            self.runner_state["last_reason"] = last_reason
                            self.runner_state["symbols"] = syms
                            self.runner_state["data_healthy"] = book.data_healthy()
                            self.runner_state["ws_connected"] = bool(getattr(ws, 'connected', False))
                except Exception as e:  # noqa: BLE001
                    import traceback as _tb
                    from fta.log import error as _err, log_every as _every
                    _err(f"[runner] loop error: {e}\n{_tb.format_exc()}")
                    _every(("runner_loop_error", str(e)[:100]), f"[runner] loop error: {e}", "error", every_s=30)
                    with self._runner_lock:
                        self.runner_state["errors"] = (self.runner_state["errors"] + [str(e)])[-10:]
                        self.runner_state["last_action"] = "error"
                        self.runner_state["last_reason"] = str(e)
                now = time.time()
                next_min = (int(now // 60) + 1) * 60 + 3
                wait_s = max(3, min(60, next_min - now))
                self._runner_stop.wait(wait_s)
        finally:
            history.shutdown()
            for ws in streams.values():
                try: ws.stop()
                except Exception: pass
            try:
                store.close()
            except Exception:  # noqa: BLE001
                pass
        with self._runner_lock:
            self.runner_state["running"] = False
            self.runner_state["last_action"] = "stopped"
        from fta.log import info as _info
        _info("[runner] stopped")


    def _maybe_revalidate_recent(self, sym: str, store, book, *, _recorder_mode: bool) -> bool:
        """M5d: compare last 2 day partition hashes; on change/gap re-hydrate window."""
        try:
            _rv_min = float(getattr(self.cfg, "recorder_revalidate_min", 5.0) or 5.0)
        except Exception:
            _rv_min = 5.0
        _nowt = time.time()
        _rv_map = getattr(self, "_last_revalidate_ts", None)
        if _rv_map is None:
            _rv_map = {}
            self._last_revalidate_ts = _rv_map
        _last_rv = _rv_map.get(sym)
        if not _recorder_mode or not (_last_rv is None or (_nowt - _last_rv) >= _rv_min * 60.0):
            return False
        from fta_data.manifest import partition_hash_from_parquet
        now_ms = int(_nowt * 1000)
        day_ms = 86400 * 1000
        days = [((now_ms // day_ms) - i) * day_ms for i in (0, 1)]
        cur_hashes = {}
        changed = False
        gap_detected = False
        for dms in days:
            pth = store._partition_path(sym, "1m", dms)
            h = partition_hash_from_parquet(pth) if os.path.exists(pth) else None
            cur_hashes[str(dms)] = h
            prev = (getattr(self, "_last_partition_hashes", {}).get(sym, {}) or {}).get(str(dms))
            if prev is not None and prev != h:
                changed = True
            if h is None and prev is not None:
                gap_detected = True
        if not hasattr(self, "_last_partition_hashes"):
            self._last_partition_hashes = {}
        prev_map = self._last_partition_hashes.get(sym)
        self._last_partition_hashes.setdefault(sym, {}).update(cur_hashes)
        self._last_revalidate_ts[sym] = _nowt
        if prev_map is not None and (changed or gap_detected):
            from fta.features import CandleBook
            from fta.log import log_every as _rlog
            _rlog(("reval", sym), f"{sym}: data changed/gap in last 2 days -> re-hydrate window", "warn")
            try:
                book2 = CandleBook(store, sym, warmup=getattr(self.cfg, "warmup_candles", 100))
                end_ms = (int(_nowt*1000)//60000)*60000
                book2.hydrate(end_ms=end_ms)
                self.books[sym] = book2
                return True
            except Exception as _e:
                _rlog(("reval_err", sym), f"{sym}: re-hydrate failed: {_e}", "warn")
        return False
    def _data_dir(self) -> str:
        import os
        dd = getattr(self.cfg, "data_dir", "") or os.environ.get("FTA_DATA_DIR", "") or ""
        if dd:
            return os.path.abspath(dd)
        # default: dir of recorder_status_path or cwd
        if str(getattr(self.cfg, "data_source", "embedded")) == "recorder":
            status = getattr(self.cfg, "recorder_status_path", "data/recorder.status.json") or "data/recorder.status.json"
            return os.path.abspath(os.path.dirname(status) or ".")
        return os.path.abspath(os.getcwd())

    def _recorder_status_path(self) -> str:
        import os
        dd = getattr(self.cfg, "data_dir", "") or os.environ.get("FTA_DATA_DIR", "") or ""
        if dd:
            return os.path.join(os.path.abspath(dd), "recorder.status.json")
        return getattr(self.cfg, "recorder_status_path", "data/recorder.status.json") or "data/recorder.status.json"

    def _candles_db_path(self) -> str:
        import os
        # explicit data_dir / env wins
        dd = getattr(self.cfg, "data_dir", "") or os.environ.get("FTA_DATA_DIR", "") or ""
        if dd:
            return os.path.join(os.path.abspath(dd), "candles.db")
        # recorder mode: read candles from recorder's data dir (status file sits in it)
        if str(getattr(self.cfg, "data_source", "embedded")) == "recorder":
            status = getattr(self.cfg, "recorder_status_path", "data/recorder.status.json") or "data/recorder.status.json"
            base = os.path.dirname(status) or "."
            return os.path.join(base, "candles.db")
        return os.path.join(os.getcwd(), "candles.db")
