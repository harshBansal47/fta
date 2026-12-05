"""One-year history orchestration: bulk -> REST repair -> verify -> persist.

The work is split into small named steps. The low-level pieces live in
`data.bulk` (archive import) and `data.fetch` (paged REST collection).
"""
from __future__ import annotations

import time
from typing import Callable, Optional

from fta.data.bulk import BulkImporter
from fta.data.connectivity import default_connectivity
from fta.data.fetch import RestUnavailable, rest_fetch_range_resumable
from fta.data.rate_limit import default_limiter
from fta.data.store import CandleStore, BASE_MS, _now_ms
from fta.log import warn


class _HistoryBuild:
    def __init__(self, broker, store: CandleStore, symbol: str, *, days: int,
                 now_ms: Optional[int], fetch_bytes, progress, connectivity, limiter, stop):
        self.broker, self.store, self.symbol = broker, store, symbol
        self.started = time.time()
        self.now_ms = int(now_ms or _now_ms())
        self.end_ms = (self.now_ms // BASE_MS) * BASE_MS
        self.start_ms = self.end_ms - int(days) * 24 * 60 * BASE_MS
        self.expected = (self.end_ms - self.start_ms) // BASE_MS
        self.fetch_bytes, self.progress = fetch_bytes, progress
        self.connectivity = connectivity or default_connectivity()
        self.limiter = limiter or default_limiter()
        self.stop = stop
        self.days = int(days)
        self.stats = {"symbol": symbol, "start_ms": self.start_ms, "end_ms": self.end_ms,
                      "resume_ms": self.start_ms, "bulk_files": 0, "bulk_rows": 0,
                      "rest": None, "errors": [], "source": "bulk"}

    # ---------- small helpers ----------
    def report(self, phase: str, **details) -> dict:
        detail = {"phase": phase, "symbol": self.symbol, "expected": self.expected, **details}
        if self.progress:
            self.progress(detail)
        else:
            from fta.log import log
            log(f"{self.symbol} history {phase} {details}",
                "warn" if "error" in phase else "info")
        return detail

    def persist(self, **extra) -> None:
        payload = {"symbol": self.symbol, "start_ms": self.start_ms, "end_ms": self.end_ms,
                   "expected_candles": self.expected, "updated_at": time.time(),
                   **self.stats, **extra}
        self.store.save_history_status(self.symbol, payload)

    def stopped(self) -> bool:
        return self.stop is not None and self.stop.is_set()

    def _task_done(self, a: int, b: int) -> None:
        """Task range confirmed covered by fetched data -> close any open gap there."""
        self.store.complete_history_task(self.symbol, a, b)
        self.store.mark_gaps_filled(self.symbol, a, b, "1m")

    def missing(self) -> list[int]:
        return self.store.missing_minutes(self.symbol, self.start_ms, self.end_ms,
                                          include_filled=False)

    # ---------- steps ----------
    def already_complete(self) -> bool:
        cached = self.store.load_history_status(self.symbol) or {}
        if not (cached.get("history_ready") and int(cached.get("end_ms", 0)) >= self.end_ms):
            return False
        if self.missing() or self.store.duplicates(self.symbol):
            return False
        for t in self.store.pending_history_tasks(self.symbol):
            self._task_done(int(t["start"]), int(t["end"]))
        # data confirmed complete for the build window -> close any stale open gaps there
        self.store.mark_gaps_filled(self.symbol, self.start_ms, self.end_ms, "1m")
        self.stats = dict(cached)
        self.stats.update({"skipped": True, "bulk_files": 0, "bulk_rows": 0,
                           "rest": {"skipped": True}, "errors": [], "missing_after": 0,
                           "history_ready": True})
        self.report("complete_skipped", history_ready=True, history_candles=self.expected,
                    history_target_candles=self.expected, missing_after=0, filled_after=0)
        self.persist()
        return True

    def import_bulk(self) -> bool:
        importer = BulkImporter(self.store, self.symbol, self.start_ms, self.end_ms,
                                self.stats, self.report, self.stop)
        ok = importer.run(self.fetch_bytes)
        if not ok:
            self.persist(stopped=True)
        return ok

    def reconcile_tasks(self) -> tuple[list[dict], list[tuple[int, int]]]:
        """Match persisted tasks to what is actually missing; drop covered ranges."""
        runs = self.store._contiguous_runs(self.missing())
        pruned = 0
        for task in self.store.pending_history_tasks(self.symbol):
            a, b = int(task["start"]), int(task["end"])
            overlap = [(max(a, x), min(b, y)) for x, y in runs if max(a, x) < min(b, y)]
            if not overlap:
                self._task_done(a, b)
                pruned += 1
                continue
            na, nb = min(x for x, _ in overlap), max(y for _, y in overlap)
            if (na, nb) != (a, b):
                self.store.delete_history_task(self.symbol, a, b)
                self.store.upsert_history_task(self.symbol, na, nb, status=task["status"],
                                               attempts=int(task.get("attempts", 0)),
                                               last_error=task.get("last_error", ""))
        for a, b in runs:
            if self.store.get_history_task(self.symbol, a, b) is None:
                self.store.upsert_history_task(self.symbol, a, b, status="pending")
        tasks = self.store.pending_history_tasks(self.symbol)
        self.stats["gap_rest"] = []
        self.stats["tasks_pruned"] = pruned
        self.stats["retry_count"] = sum(int(t.get("attempts", 0)) for t in tasks)
        self.stats["missing_ranges"] = [[a, b] for a, b in runs]
        self.stats["missing_candles"] = len(self.missing())
        return tasks, runs

    def repair(self, tasks: list[dict], runs: list[tuple[int, int]]) -> None:
        if not tasks:
            return
        if not self.connectivity.preflight(self.broker, self.symbol):
            self.stats["source"] = "bulk"
            self.stats["rest"] = {"skipped": True, "connectivity": self.connectivity.status()}
            self.stats["last_error"] = self.connectivity.status().get("last_error", "")
            warn(f"{self.symbol}: REST unavailable; {len(tasks)} range(s) persisted for later repair")
            return
        self.stats["source"] = "bulk+rest"
        for a, b in runs:
            if self.stopped():
                self.stats["stopped"] = True
                break
            task = self.store.get_history_task(self.symbol, a, b) or {"attempts": 0, "last_error": ""}
            if not self.store.missing_minutes(self.symbol, a, b, include_filled=False):
                self._task_done(a, b)
                continue
            self.store.upsert_history_task(self.symbol, a, b, status="pending",
                                           attempts=int(task.get("attempts", 0)) + 1)
            try:
                res = rest_fetch_range_resumable(
                    self.broker, self.store, self.symbol, a, b, pause_s=0.0,
                    progress=self.progress, resume_existing=True,
                    connectivity=self.connectivity, limiter=self.limiter,
                    preflight=False, stop=self.stop)
                self.stats["rest"] = res
                self.stats["gap_rest"].append(res)
                if res.get("skipped") or res.get("error"):
                    raise RestUnavailable(res.get("error") or "skipped")
                self._task_done(a, b)
            except Exception as e:  # noqa: BLE001
                from fta.log import exception
                exception(f"{self.symbol}: REST repair failed for {a // 1000}..{b // 1000}")
                self.stats["errors"].append(f"rest_gap:{a}:{b}:{e}")
                self.stats["last_error"] = str(e)[:500]
                self.store.upsert_history_task(self.symbol, a, b, status="failed",
                                               attempts=int(task.get("attempts", 0)) + 1,
                                               last_error=str(e)[:500])
                if isinstance(e, RestUnavailable):
                    break

    def finish_pending_tasks(self) -> None:
        for t in self.store.pending_history_tasks(self.symbol):
            a, b = int(t["start"]), int(t["end"])
            if not self.store.missing_minutes(self.symbol, a, b, include_filled=False):
                self._task_done(a, b)

    def verify(self) -> dict:
        self.finish_pending_tasks()
        self.stats["gap_fill"] = self.store.fill_small_gaps(
            self.symbol, self.start_ms, self.end_ms, max_fill=9)

        missing = self.missing()
        dups = self.store.duplicates(self.symbol)
        bad_ohlc = self.store.ohlc_sanity_violations(self.symbol, self.start_ms, self.end_ms)
        filled = self.store.filled_count(self.symbol, self.start_ms, self.end_ms)
        collected = self.expected - len(missing)
        elapsed = max(0.1, time.time() - self.started)
        rate = collected / elapsed
        self.stats.update({
            "missing_after": len(missing),
            "missing_ranges_after": [[int(a), int(b)] for a, b in self.store._contiguous_runs(missing)],
            "duplicates": dups, "ohlc_violations": len(bad_ohlc), "filled_after": filled,
            "collected_candles": collected, "history_candles": collected,
            "history_target_candles": self.expected, "history_days": self.days,
            "connectivity": self.connectivity.status(), "limiter": self.limiter.stats(),
            "elapsed_s": round(elapsed, 1), "rate_candles_per_s": round(rate, 1),
            "eta_s": round(len(missing) / max(1.0, rate), 1),
            "last_success_ts": time.time() if collected else 0.0,
            "progress_pct": round(100.0 * collected / self.expected, 2) if self.expected else 0.0,
        })
        self.stats["history_ready"] = (not missing and not dups and not bad_ohlc
                                       and not filled and not self.store.pending_history_tasks(self.symbol))
        if not missing:
            # confirmed present -> close open gaps in the built window so they no longer block
            self.store.mark_gaps_filled(self.symbol, self.start_ms, self.end_ms, "1m")
        self.report("complete", history_ready=self.stats["history_ready"],
                    history_candles=collected, history_target_candles=self.expected,
                    missing_after=len(missing), missing_ranges=self.stats["missing_ranges_after"],
                    duplicates=dups, ohlc_violations=len(bad_ohlc), filled_after=filled,
                    progress_pct=self.stats["progress_pct"], source=self.stats["source"],
                    connectivity=self.stats["connectivity"]["available"],
                    retry_count=self.stats.get("retry_count", 0),
                    last_error=self.stats.get("last_error", ""))
        self.persist()
        return self.stats


def build_history_from_bulk_then_rest(broker, store: CandleStore, symbol: str, *, days: int = 365,
                                      now_ms: Optional[int] = None,
                                      fetch_bytes: Optional[Callable[[str], bytes]] = None,
                                      pause_s: float = 0.0,
                                      progress: Optional[Callable[[dict], None]] = None,
                                      connectivity=None, limiter=None, stop=None) -> dict:
    """Build one year of 1m candles: bulk archive first, REST only for gaps.

    Resumable and idempotent: covered months/days are never downloaded again,
    stale tasks are pruned, and `history_status` persists observability data.
    """
    build = _HistoryBuild(broker, store, symbol, days=days, now_ms=now_ms,
                          fetch_bytes=fetch_bytes, progress=progress,
                          connectivity=connectivity, limiter=limiter, stop=stop)
    if build.already_complete():
        return build.stats
    if not build.import_bulk():
        return build.stats
    tasks, runs = build.reconcile_tasks()
    build.repair(tasks, runs)
    return build.verify()
