"""REST backfill/sync helpers for canonical candle store."""
from __future__ import annotations

import io
import time
import zipfile
from datetime import datetime, timedelta, timezone
from typing import Optional, List, Dict, Callable

from fta.data.store import CandleStore, CandleBook, sync_closed_1m as _sync_closed_1m, BASE_MS, _now_ms
from fta.indicators import Candle
from fta.data.live import BulkDownloader


def sync_closed_1m(broker, store: CandleStore, book: CandleBook, symbol: str, cfg=None,
                   now_ms: Optional[int] = None, stop=None, connectivity=None, limiter=None):
    """Compat wrapper: accepts (broker,store,book,symbol,cfg) or original signature."""
    if now_ms is None:
        now_ms = int(time.time() * 1000)
    return _sync_closed_1m(broker, store, book, symbol, now_ms=now_ms, stop=stop,
                           connectivity=connectivity, limiter=limiter)


def _sleep_rate_limit(i: int, backoff: float = 0.25):
    # simple pacing; caller also backs off on 429/418
    time.sleep(backoff)


def _is_rate_limited(exc: Exception) -> bool:
    s = str(exc)
    code = getattr(exc, "code", None)
    return code in (418, 429) or "429" in s or "418" in s or "-1003" in s


def _is_transient(exc: Exception) -> bool:
    """Network/timeout/server errors that are worth retrying (not a bad request)."""
    import socket
    import urllib.error
    if isinstance(exc, (TimeoutError, socket.timeout, ConnectionError)):
        return True
    if isinstance(exc, urllib.error.HTTPError):               # must come BEFORE URLError (subclass)
        return exc.code >= 500 or exc.code in (418, 429)
    if isinstance(exc, urllib.error.URLError):
        return True                                          # DNS/socket/timeout
    code = getattr(exc, "code", None)
    return code in (418, 429) or _is_rate_limited(exc)


def _supports_timeout(fn) -> bool:
    import inspect
    try:
        return "timeout" in inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return False


def _prefetch_ordered(items, fn, workers: int = 3):
    """Yield (item, result, error) in input order while `fn` runs concurrently on later items."""
    from concurrent.futures import ThreadPoolExecutor
    items = list(items)
    if not items:
        return
    with ThreadPoolExecutor(max_workers=max(1, int(workers))) as ex:
        futures = [ex.submit(fn, it) for it in items]
        for it, fut in zip(items, futures):
            try:
                yield it, fut.result(), None
            except Exception as e:  # noqa: BLE001
                yield it, None, e


class RestUnavailable(Exception):
    """Raised when the shared REST circuit breaker is open (no requests are attempted)."""


def _observe(broker, limiter) -> None:
    if limiter is None:
        return
    try:
        from fta.binance import last_used_weight
        used = last_used_weight()
        if used is not None:
            limiter.report_used_weight(used)
    except Exception:  # noqa: BLE001
        pass


def _fetch_page(broker, symbol: str, a_ms: int, b_ms: int, page: int, *, timeout: Optional[float],
                max_retries: int, retry_budget_s: Optional[float] = None, limiter=None,
                weight: Optional[float] = None, connectivity=None) -> list:
    """One REST page, paced by the shared rate limiter and retried on transient errors.

    Pacing: limit=1000 costs weight 5; the limiter keeps us at ~50% of Binance's
    2,400 weight/min (250 ms between request starts). Retries are bounded by
    `retry_budget_s` and by three consecutive failures so a dead endpoint cannot
    stall a build. Every failure is logged.
    """
    from fta.log import debug, warn, exception
    from fta.data.rate_limit import default_limiter
    limiter = limiter or default_limiter()
    # Binance klines weight: limit<=100 -> 2; <=500 -> 5; <=1000 -> 5; <=2000 -> 10; <=5000 -> 50.
    if weight is None:
        weight = 2.0 if page <= 100 else 5.0 if page <= 1000 else 10.0 if page <= 2000 else 50.0
    kwargs = {"interval": "1m", "start": a_ms // 1000, "end": b_ms // 1000 - 1, "limit": min(page, 1000)}
    if timeout is not None and _supports_timeout(broker.rest_klines):
        kwargs["timeout"] = timeout
    deadline = (time.time() + float(retry_budget_s)) if retry_budget_s else None
    consecutive = 0
    for attempt in range(max(1, max_retries)):
        waited = limiter.acquire(weight=weight)
        if waited > 1.0:
            debug(f"REST klines {symbol}: rate limiter waited {waited:.2f}s")
        t0 = time.time()
        try:
            batch = broker.rest_klines(symbol, **kwargs)
            _observe(broker, limiter)
        except Exception as e:  # noqa: BLE001
            _observe(broker, limiter)
            if getattr(e, "code", None) in (418, 429):
                if connectivity is not None:
                    connectivity.fail(e, source="429/418")
                limiter.pause(getattr(broker, "ban_remaining", lambda: 60.0)())
                raise RestUnavailable(str(e)) from e
            consecutive += 1
            if _is_transient(e) and attempt < max_retries - 1 and consecutive < 3:
                delay = min(120.0, max(float(2 ** attempt) + 1.0, float(getattr(broker, "ban_remaining", lambda: 0.0)())))
                if deadline is not None and time.time() + delay > deadline:
                    warn(f"REST klines {symbol} failed ({type(e).__name__}: {e}); retry budget exhausted")
                    raise
                warn(f"REST klines {symbol} failed ({type(e).__name__}: {e}); "
                     f"retry {attempt + 1}/{max_retries - 1} in {delay:.0f}s")
                time.sleep(delay)
                continue
            exception(f"REST klines {symbol} [{a_ms // 1000}..{b_ms // 1000}) failed permanently")
            raise
        else:
            consecutive = 0
            # logging is best-effort and OUTSIDE the request try: a broken console must not look like a fetch error
            debug(f"REST klines {symbol} [{a_ms // 1000}..{b_ms // 1000}) rows={len(batch or [])} "
                  f"in {time.time() - t0:.2f}s")
            return batch
    return []


async def rest_fetch_range_async(broker, store: CandleStore, symbol: str, start_ms: int, end_ms: int, *,
                                 page: int = 1000, pause_s: float = 0.0, max_retries: int = 8,
                                 progress: Optional[Callable[[dict], None]] = None,
                                 resume_existing: bool = True, timeout: Optional[float] = 30.0,
                                 max_concurrency: int = 3, retry_budget_s: Optional[float] = None,
                                 limiter=None, connectivity=None, preflight: bool = False,
                                 stop=None) -> dict:
    """Async chunked REST fetch: paced by the shared limiter, writes off the event loop."""
    import asyncio
    from fta.async_utils import gather_blocking
    from fta.data.connectivity import default_connectivity
    from fta.data.rate_limit import default_limiter
    from fta.log import info, warn
    limiter = limiter or default_limiter()
    connectivity = connectivity or default_connectivity()
    if preflight and not connectivity.preflight(broker, symbol):
        return {"fetched": 0, "requests": 0, "start_ms": start_ms, "end_ms": end_ms,
                "error": connectivity.status().get("last_error", "unreachable"), "skipped": True,
                "connectivity": connectivity.status()}
    start_ms = (int(start_ms) // BASE_MS) * BASE_MS
    end_ms = (int(end_ms) // BASE_MS) * BASE_MS
    cursor = start_ms
    fetched = 0
    requests = 0
    if resume_existing:
        last = store.last_open_time(symbol, "1m")
        if last is not None and start_ms <= last < end_ms:
            cursor = last + BASE_MS
    if retry_budget_s is None:
        try:
            import os
            retry_budget_s = float(os.environ.get("FTA_REST_RETRY_BUDGET_S", "90"))
        except ValueError:
            retry_budget_s = 90.0
    total_minutes = max(1, (end_ms - cursor) // BASE_MS)
    t_start = time.time()
    last_progress = 0.0
    last_log = [0.0]
    info(f"REST history {symbol}: fetching {cursor // 1000}..{end_ms // 1000} "
         f"({total_minutes} minutes, resume={resume_existing}, concurrency={max(1, int(max_concurrency))})")
    while cursor < end_ms:
        if stop is not None and stop.is_set():
            info(f"REST history {symbol}: stopped by operator")
            break
        while resume_existing and cursor < end_ms and store.has_open_time(symbol, cursor, "1m"):
            cursor += BASE_MS
        if cursor >= end_ms:
            break
        n_pages = max(1, min(int(max_concurrency), (end_ms - cursor + page * BASE_MS - 1) // (page * BASE_MS)))
        starts = [cursor + i * page * BASE_MS for i in range(n_pages)]
        calls = [(_fetch_page, (broker, symbol, st, min(st + page * BASE_MS, end_ms), page),
                  {"timeout": timeout, "max_retries": max_retries,
                   "retry_budget_s": retry_budget_s, "limiter": limiter, "connectivity": connectivity,
                   "weight": 2.0 if page <= 100 else 5.0 if page <= 1000 else 10.0}) for st in starts]
        try:
            results = await gather_blocking(calls, max_concurrency=n_pages)
        except RestUnavailable as e:
            warn(f"REST history {symbol}: circuit open, stopping collection ({e})")
            break
        requests += len(calls)
        batch_stop = stop_all = False
        for st, batch in zip(starts, results):
            if batch_stop:
                break
            closed = [c for c in (batch or []) if st <= int(c.t) * 1000 < min(st + page * BASE_MS, end_ms)]
            if not closed:
                warn(f"REST history {symbol}: no candles returned from {st // 1000}; stopping this pass")
                batch_stop = True
                stop_all = (st == starts[0])
                break
            # parquet write is blocking -> keep it off the event loop
            await asyncio.to_thread(store.write_many, closed, symbol, "1m", "rest")
            fetched += len(closed)
            nxt = (int(closed[-1].t) + 60) * 1000
            cursor = nxt if nxt > cursor else cursor + BASE_MS
            if nxt < min(st + page * BASE_MS, end_ms):
                stop = True
            # live progress: one line every 10s (or 10% of the range), with ETA
            now_t = time.time()
            done_minutes = max(1, (cursor - start_ms) // BASE_MS)
            pct = min(100.0, 100.0 * done_minutes / total_minutes)
            if progress:
                progress({"phase": "rest", "requests": requests, "fetched": fetched,
                          "cursor_ms": cursor, "start_ms": start_ms, "end_ms": end_ms, "pct": round(pct, 1)})
            if pct - last_progress >= 10 or now_t - last_log[0] >= 10:
                elapsed = max(0.1, now_t - t_start)
                rate = done_minutes / elapsed
                eta = (total_minutes - done_minutes) / rate if rate > 0 else 0.0
                info(f"REST history {symbol}: {pct:.0f}% ({done_minutes}/{total_minutes} min, "
                     f"rows={fetched}, requests={requests}, {rate:.0f} min/s, ETA {eta:.0f}s)")
                last_progress = pct
                last_log[0] = now_t
        if stop_all:
            break
        if pause_s:
            await asyncio.sleep(pause_s)
    try:
        stats = (limiter or default_limiter()).stats()
        info(f"REST history {symbol}: done, fetched={fetched} requests={requests} "
             f"limiter={stats}")
    except Exception:  # noqa: BLE001
        info(f"REST history {symbol}: done, fetched={fetched} requests={requests}")
    return {"fetched": fetched, "requests": requests, "start_ms": start_ms, "end_ms": end_ms,
            "connectivity": connectivity.status(), "limiter": limiter.stats(),
            "last_success_ts": time.time() if fetched else 0.0}


def rest_fetch_range_resumable(broker, store: CandleStore, symbol: str, start_ms: int, end_ms: int, **kw) -> dict:
    """Sync wrapper for `rest_fetch_range_async` (safe from worker threads and inside a loop)."""
    import asyncio
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(rest_fetch_range_async(broker, store, symbol, start_ms, end_ms, **kw))
    # already inside an event loop -> run in a fresh thread with its own loop
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=1) as ex:
        return ex.submit(lambda: asyncio.run(
            rest_fetch_range_async(broker, store, symbol, start_ms, end_ms, **kw))).result()


def _parse_binance_kline_csv(data: bytes, symbol: str) -> List[Candle]:
    # data.binance.vision monthly/daily kline CSV has no header in monthly files? sometimes has header.
    # Format: open_time,open,high,low,close,volume,close_time,quote_volume,count,taker_buy_volume,taker_buy_quote_volume,ignore
    out = []
    for line in data.decode("utf-8", errors="ignore").splitlines():
        line=line.strip()
        if not line or line.startswith("open_time"):
            continue
        parts = line.split(",")
        if len(parts) < 6:
            continue
        try:
            ot = int(float(parts[0]))
            if ot > 10**12:  # ms
                ot_s = ot // 1000
            else:
                ot_s = ot
            c = Candle(t=ot_s, o=float(parts[1]), h=float(parts[2]), l=float(parts[3]), c=float(parts[4]), v=float(parts[5]))
            if len(parts) > 7: c.quote_volume = float(parts[7] or 0)
            if len(parts) > 8: c.trades = int(float(parts[8] or 0))
            if len(parts) > 9: c.taker_buy_base = float(parts[9] or 0)
            out.append(c)
        except Exception:
            continue
    return out


def build_history_from_bulk_then_rest(broker, store: CandleStore, symbol: str, *, days: int = 365,
                                      now_ms: Optional[int] = None, fetch_bytes: Optional[Callable[[str], bytes]] = None,
                                      pause_s: float = 0.0, progress: Optional[Callable[[dict], None]] = None,
                                      connectivity=None, limiter=None, stop=None) -> dict:
    """Build 1y of 1m candles: bulk archive first, REST only for missing/recent ranges.

    Resumable and idempotent: already-covered months/days are never downloaded again,
    incomplete ranges are persisted as tasks and retried only when REST connectivity
    is available. Status/observability is persisted in `history_status`.
    """
    from fta.data.connectivity import default_connectivity
    from fta.data.rate_limit import default_limiter
    from fta.log import info, warn
    connectivity = connectivity or default_connectivity()
    limiter = limiter or default_limiter()
    started = time.time()
    now_ms = int(now_ms or _now_ms())
    end_ms = (now_ms // BASE_MS) * BASE_MS
    start_ms = end_ms - int(days) * 24 * 60 * BASE_MS
    expected = (end_ms - start_ms) // BASE_MS

    def report(phase: str, **details):
        detail = {"phase": phase, "symbol": symbol, "expected": expected, **details}
        if progress:
            progress(detail)
        else:
            from fta.log import log as _log
            _log(f"{symbol} history {phase} {details}", "warn" if "error" in phase else "info")
        return detail

    def persist(**extra):
        payload = {"symbol": symbol, "start_ms": start_ms, "end_ms": end_ms,
                   "expected_candles": expected, "updated_at": time.time(), **stats, **extra}
        store.save_history_status(symbol, payload)

    # --- already complete? never rebuild downloaded data unnecessarily ---
    cached = store.load_history_status(symbol) or {}
    if cached.get("history_ready") and int(cached.get("end_ms", 0)) >= end_ms:
        missing_now = store.missing_minutes(symbol, start_ms, end_ms, include_filled=False)
        if not missing_now and store.duplicates(symbol) == 0:
            for t in store.pending_history_tasks(symbol):
                store.complete_history_task(symbol, int(t["start"]), int(t["end"]))
            stats = dict(cached)
            stats.update({"skipped": True, "bulk_files": 0, "bulk_rows": 0, "rest": {"skipped": True},
                          "errors": [], "missing_after": 0, "history_ready": True})
            report("complete_skipped", history_ready=True, history_candles=expected,
                   history_target_candles=expected, missing_after=0, filled_after=0)
            persist()
            return stats

    stats = {"symbol": symbol, "start_ms": start_ms, "end_ms": end_ms, "resume_ms": start_ms,
             "bulk_files": 0, "bulk_rows": 0, "rest": None, "errors": [], "source": "bulk"}

    # --- bulk archive (only ranges not already present) ---
    if fetch_bytes is None:
        import urllib.request
        def fetch_bytes(url: str) -> bytes:
            req = urllib.request.Request(url, headers={"User-Agent": "fta/1.0"})
            with urllib.request.urlopen(req, timeout=30) as r:  # noqa: S310
                return r.read()
    dl = BulkDownloader(fetch_bytes=fetch_bytes)
    import io, zipfile

    def _consume_bulk(items, period):
        for key, data, err in _prefetch_ordered(items,
                lambda k: dl.download_verified(symbol, "1m", k, period=period), workers=3):
            if stop is not None and stop.is_set():
                stats["stopped"] = True
                return False
            report("bulk", file=key, period=period, bulk_files=stats["bulk_files"])
            if err is not None:
                stats["errors"].append(f"bulk:{key}:{err}")
                report("bulk_error", file=key, period=period, error=str(err))
                continue
            try:
                with zipfile.ZipFile(io.BytesIO(data)) as z:
                    for name in z.namelist():
                        if not name.endswith('.csv'):
                            continue
                        rows = _parse_binance_kline_csv(z.read(name), symbol)
                        rows = [c for c in rows if start_ms <= int(c.t) * 1000 < end_ms]
                        if rows:
                            store.write_many(rows, symbol, interval="1m", source="rest_bulk")
                            stats["bulk_rows"] += len(rows)
                stats["bulk_files"] += 1
            except Exception as e:  # noqa: BLE001
                from fta.log import exception
                exception(f"{symbol}: {period} bulk {key} could not be parsed")
                stats["errors"].append(f"bulk:{key}:{e}")
                report("bulk_error", file=key, period=period, error=str(e))
        return True

    cur = datetime.fromtimestamp(start_ms / 1000, timezone.utc).replace(
        day=1, hour=0, minute=0, second=0, microsecond=0, tzinfo=None)
    now_dt = datetime.fromtimestamp(end_ms / 1000, timezone.utc).replace(tzinfo=None)
    months = []
    while (cur.year, cur.month) < (now_dt.year, now_dt.month):
        m_start = int(cur.replace(tzinfo=timezone.utc).timestamp() * 1000)
        nxt = cur.replace(year=cur.year + 1, month=1) if cur.month == 12 else cur.replace(month=cur.month + 1)
        m_end = int(nxt.replace(tzinfo=timezone.utc).timestamp() * 1000)
        if store.missing_minutes(symbol, max(start_ms, m_start), min(end_ms, m_end), include_filled=False):
            months.append(f"{cur.year:04d}-{cur.month:02d}")
        cur = nxt
    if not _consume_bulk(months, "monthly"):
        persist(stopped=True)
        return stats

    month_start_ms = int(datetime(now_dt.year, now_dt.month, 1, tzinfo=timezone.utc).timestamp() * 1000)
    day = datetime.fromtimestamp(max(start_ms, month_start_ms) / 1000, timezone.utc).replace(tzinfo=None)
    yesterday = (now_dt - timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    day_list = []
    while day <= yesterday:
        d_start = int(day.replace(tzinfo=timezone.utc).timestamp() * 1000)
        d_end = d_start + 86_400_000
        if store.missing_minutes(symbol, max(start_ms, d_start), min(end_ms, d_end), include_filled=False):
            day_list.append(day.strftime("%Y-%m-%d"))
        day = day + timedelta(days=1)
    if not _consume_bulk(day_list, "daily"):
        persist(stopped=True)
        return stats

    # --- REST repair, only when the shared circuit allows it ---
    missing = store.missing_minutes(symbol, start_ms, end_ms, include_filled=False)
    runs = store._contiguous_runs(missing)
    # Reconcile persisted tasks with what is ACTUALLY still missing. Old tasks whose
    # minutes have since been filled must never be downloaded again.
    pruned = 0
    for task in store.pending_history_tasks(symbol):
        a, b = int(task["start"]), int(task["end"])
        overlap = [(max(a, x), min(b, y)) for x, y in runs if max(a, x) < min(b, y)]
        if not overlap:
            store.complete_history_task(symbol, a, b)       # stale: range is covered now
            pruned += 1
            continue
        na, nb = min(x for x, _ in overlap), max(y for _, y in overlap)
        if (na, nb) != (a, b):                              # clip to the still-missing part
            store.delete_history_task(symbol, a, b)
            store.upsert_history_task(symbol, na, nb, status=task["status"],
                                      attempts=int(task.get("attempts", 0)),
                                      last_error=task.get("last_error", ""))
    for a, b in runs:
        if store.get_history_task(symbol, a, b) is None:
            store.upsert_history_task(symbol, a, b, status="pending")
    tasks = store.pending_history_tasks(symbol)
    stats["gap_rest"] = []
    stats["tasks_pruned"] = pruned
    stats["retry_count"] = sum(int(t.get("attempts", 0)) for t in tasks)
    stats["missing_ranges"] = [[a, b] for a, b in runs]
    stats["missing_candles"] = len(missing)

    if tasks:
        if connectivity.preflight(broker, symbol):
            stats["source"] = "bulk+rest"
            for a, b in runs:
                if stop is not None and stop.is_set():
                    stats["stopped"] = True
                    break
                task = store.get_history_task(symbol, a, b) or {"attempts": 0, "last_error": ""}
                # re-check: another worker may have filled this range since we listed it
                still = store.missing_minutes(symbol, a, b, include_filled=False)
                if not still:
                    store.complete_history_task(symbol, a, b)
                    continue
                store.upsert_history_task(symbol, a, b, status="pending",
                                          attempts=int(task.get("attempts", 0)) + 1)
                try:
                    res = rest_fetch_range_resumable(
                        broker, store, symbol, a, b, pause_s=0.0, progress=progress,
                        resume_existing=True, connectivity=connectivity, limiter=limiter,
                        preflight=False, stop=stop)
                    stats["rest"] = res
                    stats["gap_rest"].append(res)
                    if res.get("skipped") or res.get("error"):
                        raise RestUnavailable(res.get("error") or "skipped")
                    store.complete_history_task(symbol, a, b)
                except Exception as e:  # noqa: BLE001
                    from fta.log import exception
                    exception(f"{symbol}: REST repair failed for {a // 1000}..{b // 1000}")
                    stats["errors"].append(f"rest_gap:{a}:{b}:{e}")
                    stats["last_error"] = str(e)[:500]
                    store.upsert_history_task(symbol, a, b, status="failed",
                                              attempts=int(task.get("attempts", 0)) + 1,
                                              last_error=str(e)[:500])
                    if isinstance(e, RestUnavailable):
                        break                          # circuit open: stop all remaining ranges
        else:
            stats["source"] = "bulk"
            stats["rest"] = {"skipped": True, "connectivity": connectivity.status()}
            stats["last_error"] = connectivity.status().get("last_error", "")
            warn(f"{symbol}: REST unavailable; {len(tasks)} range(s) persisted for later repair")

    # any task whose minutes are now all present is finished (covers clipped/stale tasks)
    for t in store.pending_history_tasks(symbol):
        if not store.missing_minutes(symbol, int(t["start"]), int(t["end"]), include_filled=False):
            store.complete_history_task(symbol, int(t["start"]), int(t["end"]))

    # small forward-fill only when exchange has no data at all
    gap_fill = store.fill_small_gaps(symbol, start_ms, end_ms, max_fill=9)
    stats["gap_fill"] = gap_fill

    # --- verification BEFORE marking complete ---
    missing_after = store.missing_minutes(symbol, start_ms, end_ms, include_filled=False)
    dups = store.duplicates(symbol)
    bad_ohlc = store.ohlc_sanity_violations(symbol, start_ms, end_ms)
    filled_after = store.filled_count(symbol, start_ms, end_ms)
    collected = expected - len(missing_after)
    stats.update({
        "missing_after": len(missing_after),
        "missing_ranges_after": [[int(a), int(b)] for a, b in store._contiguous_runs(missing_after)],
        "duplicates": dups, "ohlc_violations": len(bad_ohlc), "filled_after": filled_after,
        "collected_candles": collected, "history_candles": collected,
        "history_target_candles": expected, "history_days": int(days),
        "connectivity": connectivity.status(), "limiter": limiter.stats(),
        "elapsed_s": round(time.time() - started, 1),
        "rate_candles_per_s": round(collected / max(0.1, time.time() - started), 1),
        "eta_s": round(len(missing_after) / max(1.0, collected / max(0.1, time.time() - started)), 1),
        "last_success_ts": time.time() if collected else 0.0,
        "progress_pct": round(100.0 * collected / expected, 2) if expected else 0.0,
    })
    stats["history_ready"] = (len(missing_after) == 0 and dups == 0 and not bad_ohlc and filled_after == 0
                              and not store.pending_history_tasks(symbol))
    report("complete", history_ready=stats["history_ready"], history_candles=collected,
           history_target_candles=expected, missing_after=len(missing_after),
           missing_ranges=stats["missing_ranges_after"], duplicates=dups, ohlc_violations=len(bad_ohlc),
           filled_after=filled_after, progress_pct=stats["progress_pct"], source=stats["source"],
           connectivity=stats["connectivity"]["available"], retry_count=stats.get("retry_count", 0),
           last_error=stats.get("last_error", ""))
    persist()
    return stats
