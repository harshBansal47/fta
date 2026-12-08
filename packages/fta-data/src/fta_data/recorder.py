"""Real recorder process: public data only, sole writer, no orders/keys."""
from __future__ import annotations

import json
import os
import signal
import threading
import time
from pathlib import Path
from typing import Optional

from fta_data.settings import DataSettings, load_data_settings
from fta_data.client import PublicBinanceClient
from fta_data.store import CandleStore
from fta_data.stream import KlineStream
from fta_data.rate_limit import RateLimiter as RestRateLimiter
from fta_data.connectivity import RestConnectivity
from fta_data.rest import build_history_from_bulk_then_rest
from fta_data.fetch import rest_fetch_range_resumable
from fta_data.log import info, warn, error, exception


from fta_data.ban import read_ban as _read_ban_file, write_ban as _write_ban_file


def _atomic_write_json(path: str, obj: dict) -> None:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)
        f.flush(); os.fsync(f.fileno())
    os.replace(tmp, path)


class BanAwareLimiter(RestRateLimiter):
    def __init__(self, data_dir: str, *, cap_per_min: float, min_interval_s: float = 0.25):
        super().__init__(weight_per_min=cap_per_min, min_interval_s=min_interval_s)
        self.data_dir = data_dir

    def acquire(self, weight: float = 1.0) -> float:
        self._honour_shared_ban()
        waited = super().acquire(weight)
        return waited

    def _honour_shared_ban(self) -> None:
        b = _read_ban_file(self.data_dir)
        if not b:
            return
        until = float(b.get("banned_until", 0) or 0)
        now = time.time()
        if until > now:
            time.sleep(min(until - now, 30.0))

    def note_ban(self, banned_until: float, reason: str = "") -> None:
        try:
            sec = max(0.0, float(banned_until) - time.time())
            self.pause(sec)  # monotonic pause + ban counter
        except Exception:
            pass
        try:
            _write_ban_file(self.data_dir, float(banned_until), reason)
        except Exception:
            pass

    def status(self) -> dict:
        return {
            "acquired": int(getattr(self, "acquired", 0)),
            "total_weight": float(getattr(self, "total_weight", 0.0)),
            "total_wait_s": float(getattr(self, "total_wait_s", 0.0)),
            "bans": int(getattr(self, "bans", 0)),
            "pause_until": float(getattr(self, "_pause_until", 0.0)),
        }


class Recorder:
    def __init__(self, settings: DataSettings):
        self.settings = settings
        self.data_dir = settings.data_dir
        os.makedirs(self.data_dir, exist_ok=True)
        self.limiter = BanAwareLimiter(self.data_dir, cap_per_min=float(settings.weight_budget_per_min), min_interval_s=0.25)
        self.client = PublicBinanceClient(settings, on_ban=self.limiter.note_ban)
        self.conn = RestConnectivity()
        self.stop_event = threading.Event()
        # Use same path convention as engine (path -> <base>_parquet + <path> as meta sqlite)
        self.store = CandleStore(path=os.path.join(self.data_dir, "candles.db"), readonly=False)
        self.streams: dict[str, KlineStream] = {}
        self._status = {
            "pid": os.getpid(), "started_at": time.time(), "data_dir": self.data_dir,
            "symbols": {}, "manifest_hash": None, "dataset_repaired": False,
            "banned_until": None, "budget_usage": {}, "last_error": None,
        }
        self._lock = threading.Lock()
        self._threads: list[threading.Thread] = []

    def _status_path(self) -> str:
        return os.path.join(self.data_dir, "recorder.status.json")

    def _update_symbol(self, symbol: str, **kw):
        with self._lock:
            d = self._status.setdefault("symbols", {}).setdefault(symbol.upper(), {})
            d.update(kw)
            d["last_update_ts"] = time.time()

    def _flush_status(self):
        with self._lock:
            snap = json.loads(json.dumps(self._status))
        ban = _read_ban_file(self.data_dir)
        snap["banned_until"] = (ban or {}).get("banned_until")
        snap["budget_usage"] = self.limiter.status()
        _atomic_write_json(self._status_path(), snap)

    def _status_loop(self):
        while not self.stop_event.is_set():
            try:
                self._flush_status()
            except Exception as e:
                self._status["last_error"] = str(e)
            self.stop_event.wait(5.0)

    def _manifest_hash(self) -> Optional[str]:
        try:
            from fta_data.manifest import build_manifest
            parts = []
            for sym in self.settings.symbols:
                m = build_manifest(self.store.base_dir, self.store.meta_path, sym, "1m")
                if m.get("content_hash"):
                    parts.append(m["content_hash"])
            return "|".join(parts) if parts else None
        except Exception:
            return None

    def _sync_symbol_loop(self, symbol: str):
        sym = symbol.upper()
        while not self.stop_event.is_set():
            try:
                now_ms = (int(time.time()*1000)//60000)*60000
                last = self.store.last_open_time(sym, "1m")
                if last is not None:
                    start_ms = int(last) * 1000 + 60000
                    if start_ms < now_ms:
                        rest_fetch_range_resumable(self.client, self.store, sym, start_ms, now_ms,
                                                   resume_existing=True, limiter=self.limiter,
                                                   connectivity=self.conn, stop=self.stop_event)
                # repair interior holes in recent window (WS may miss a minute)
                try:
                    scan_start = now_ms - 2*86400*1000
                    missing = self.store.missing_minutes(sym, scan_start, now_ms)
                    if missing:
                        # group into contiguous runs, cap to avoid runaway
                        runs=[]; run_start=missing[0]; prev=missing[0]
                        for m in missing[1:]:
                            if m == prev + 60000:
                                prev=m
                            else:
                                runs.append((run_start, prev+60000)); run_start=m; prev=m
                        runs.append((run_start, prev+60000))
                        for a,b in runs[:20]:
                            rest_fetch_range_resumable(self.client, self.store, sym, a, b,
                                                       resume_existing=False, limiter=self.limiter,
                                                       connectivity=self.conn, stop=self.stop_event)
                        if runs:
                            info(f"[recorder] {sym}: repaired {len(missing)} missing minutes in {len(runs)} runs")
                except Exception as e:
                    warn(f"[recorder] {sym}: gap repair scan failed: {e}")
                last_ot = self.store.last_open_time(sym, "1m")
                # store returns ms; normalize to seconds
                if last_ot is not None and last_ot > 10_000_000_000:
                    last_ot = int(last_ot) // 1000
                self._update_symbol(sym, last_closed_open_time=last_ot, ws_state="running")
            except Exception as e:
                self._update_symbol(sym, last_error=str(e))
                self._status["last_error"] = str(e)
            self.stop_event.wait(60.0)

    def _reconcile_loop(self):
        while not self.stop_event.is_set():
            try:
                from fta_data.manifest import reconcile_at_start
                for sym in self.settings.symbols:
                    reconcile_at_start(None, self.store.base_dir, self.store.meta_path, sym, "1m", stop_event=self.stop_event)
                self._status["manifest_hash"] = self._manifest_hash()
            except Exception as e:
                self._status["last_error"] = str(e)
            self.stop_event.wait(300.0)

    def start(self):
        info(f"[recorder] starting pid={os.getpid()} data_dir={self.data_dir}")
        # reconcile at start
        try:
            from fta_data.manifest import reconcile_at_start
            for sym in self.settings.symbols:
                reconcile_at_start(None, self.store.base_dir, self.store.meta_path, sym.upper(), "1m", stop_event=self.stop_event)
        except Exception as e:
            warn(f"[recorder] reconcile_at_start failed: {e}")
        mode = str(getattr(self.settings, "mode", "all") or "all").lower()
        # top up history (REST)
        if mode in ("all", "rest"):
            for sym in self.settings.symbols:
                sym = sym.upper()
                try:
                    build_history_from_bulk_then_rest(self.client, self.store, sym, days=self.settings.history_days,
                                                      limiter=self.limiter, connectivity=self.conn, stop=self.stop_event)
                    last_ot = self.store.last_open_time(sym, "1m")
                    if last_ot is not None and last_ot > 10_000_000_000:
                        last_ot = int(last_ot) // 1000
                    self._update_symbol(sym, history_ready=True, last_closed_open_time=last_ot)
                except Exception as e:
                    self._update_symbol(sym, history_ready=False, last_error=str(e))
                    error(f"[recorder] history build failed {sym}: {e}")
        # WS streams (independent)
        if mode in ("all", "ws"):
            for sym in self.settings.symbols:
                sym = sym.upper()
                stream = KlineStream(self.client, self.store, sym,
                                     on_candle=lambda c, s=sym: self._update_symbol(s, last_closed_open_time=int(c.t)),
                                     on_gap=lambda a,b,s=sym: self._update_symbol(s, last_gap={"start":a,"end":b}),
                                     limiter=None, connectivity=None)
                stream.start()
                self.streams[sym] = stream
                self._update_symbol(sym, ws_state="started")
        # REST sync loops
        if mode in ("all", "rest"):
            for sym in self.settings.symbols:
                t = threading.Thread(target=self._sync_symbol_loop, args=(sym.upper(),), daemon=True, name=f"rec-sync-{sym}")
                t.start(); self._threads.append(t)
        if mode in ("all", "rest"):
            t = threading.Thread(target=self._reconcile_loop, daemon=True, name="rec-reconcile")
            t.start(); self._threads.append(t)
        t = threading.Thread(target=self._status_loop, daemon=True, name="rec-status")
        t.start(); self._threads.append(t)
        self._status["manifest_hash"] = self._manifest_hash()
        self._flush_status()
        info("[recorder] started")

    def stop(self):
        self.stop_event.set()
        for s in self.streams.values():
            try: s.stop()
            except Exception: pass
        try:
            self._flush_status()
        except Exception:
            pass
        try:
            self.store.close()
        except Exception:
            pass
        info("[recorder] stopped")

    def serve_forever(self):
        def _sig(*_a):
            info("[recorder] signal received, stopping")
            self.stop()
        signal.signal(signal.SIGINT, _sig)
        signal.signal(signal.SIGTERM, _sig)
        self.start()
        while not self.stop_event.is_set():
            self.stop_event.wait(1.0)


def main(argv=None):
    settings = load_data_settings(argv=argv)
    info(f"[recorder] {settings.log_summary()}")
    rec = Recorder(settings)
    rec.serve_forever()


if __name__ == "__main__":
    main()
