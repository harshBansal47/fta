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


def sync_closed_1m(broker, store: CandleStore, book: CandleBook, symbol: str, cfg=None, now_ms: Optional[int] = None):
    """Compat wrapper: accepts (broker,store,book,symbol,cfg) or original signature."""
    if now_ms is None:
        now_ms = int(time.time() * 1000)
    return _sync_closed_1m(broker, store, book, symbol, now_ms=now_ms)


def _sleep_rate_limit(i: int, backoff: float = 0.25):
    # simple pacing; caller also backs off on 429/418
    time.sleep(backoff)


def _is_rate_limited(exc: Exception) -> bool:
    s = str(exc)
    return "429" in s or "418" in s or "-1003" in s


def rest_fetch_range_resumable(broker, store: CandleStore, symbol: str, start_ms: int, end_ms: int, *,
                                page: int = 1000, pause_s: float = 0.2, max_retries: int = 8,
                                progress: Optional[Callable[[dict], None]] = None,
                                resume_existing: bool = True) -> dict:
    """Chunked REST fetch of closed 1m candles. Resumable: skips minutes already present. Backoff on 429/418."""
    start_ms = (int(start_ms)//BASE_MS)*BASE_MS
    end_ms = (int(end_ms)//BASE_MS)*BASE_MS
    cursor = start_ms
    fetched = 0
    requests = 0
    # resume from last stored candle if inside range
    if resume_existing:
        last = store.last_open_time(symbol, "1m")
        if last is not None and start_ms <= last < end_ms:
            cursor = last + BASE_MS
    while cursor < end_ms:
        # skip already-present contiguous prefix
        while resume_existing and cursor < end_ms and store.has_open_time(symbol, cursor, "1m"):
            cursor += BASE_MS
        if cursor >= end_ms:
            break
        for attempt in range(max_retries):
            try:
                requests += 1
                batch = broker.rest_klines(symbol, interval="1m", start=cursor // 1000, end=end_ms // 1000 - 1, limit=page)
                break
            except Exception as e:  # noqa: BLE001
                if _is_rate_limited(e) and attempt < max_retries - 1:
                    time.sleep(min(60.0, (2 ** attempt) + 1))
                    continue
                raise
        closed = [c for c in (batch or []) if cursor <= int(c.t) * 1000 < end_ms]
        if not closed:
            break
        store.write_many(closed, symbol, interval="1m", source="rest")
        fetched += len(closed)
        nxt = (int(closed[-1].t) + 60) * 1000
        if nxt <= cursor:
            cursor += BASE_MS
        else:
            cursor = nxt
        if progress:
            progress({"phase": "rest", "requests": requests, "fetched": fetched,
                      "cursor_ms": cursor, "start_ms": start_ms, "end_ms": end_ms})
        time.sleep(pause_s)
    return {"fetched": fetched, "requests": requests, "start_ms": start_ms, "end_ms": end_ms}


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
                                      pause_s: float = 0.2,
                                      progress: Optional[Callable[[dict], None]] = None) -> dict:
    """Build 1y+ 1m history. Prefer bulk (data.binance.vision) for older history, REST for recent."""
    now_ms = int(now_ms or _now_ms())
    end_ms = (now_ms // BASE_MS) * BASE_MS
    start_ms = end_ms - int(days) * 24 * 60 * BASE_MS
    # resume
    last = store.last_open_time(symbol, "1m")
    resume_ms = start_ms
    if last is not None and last >= start_ms:
        resume_ms = ((last + BASE_MS)//BASE_MS)*BASE_MS
    stats = {"symbol": symbol, "start_ms": start_ms, "end_ms": end_ms, "resume_ms": resume_ms, "bulk_files": 0, "bulk_rows": 0, "rest": None, "errors": []}
    def report(phase: str, **details):
        if progress:
            progress({"phase": phase, **details})
        else:
            from fta.log import log as _log
            _log(f"{symbol} history {phase} {details}", "warn" if "error" in phase else "info")

    # bulk monthly for completed months before current month
    if fetch_bytes is None:
        import urllib.request
        def fetch_bytes(url: str) -> bytes:
            req = urllib.request.Request(url, headers={"User-Agent": "fta/1.0"})
            with urllib.request.urlopen(req, timeout=30) as r:  # noqa: S310
                return r.read()
    dl = BulkDownloader(fetch_bytes=fetch_bytes)
    cur = datetime.fromtimestamp(resume_ms/1000, timezone.utc).replace(
        day=1, hour=0, minute=0, second=0, microsecond=0, tzinfo=None)
    now_dt = datetime.fromtimestamp(end_ms/1000, timezone.utc).replace(tzinfo=None)
    # monthly files
    while (cur.year, cur.month) < (now_dt.year, now_dt.month):
        month_str = f"{cur.year:04d}-{cur.month:02d}"
        report("bulk", file=month_str, period="monthly", bulk_files=stats["bulk_files"])
        try:
            data = dl.download_verified(symbol, "1m", month_str, period="monthly")
            import io, zipfile
            with zipfile.ZipFile(io.BytesIO(data)) as z:
                for name in z.namelist():
                    if not name.endswith('.csv'): continue
                    rows = _parse_binance_kline_csv(z.read(name), symbol)
                    rows = [c for c in rows if start_ms <= int(c.t)*1000 < end_ms]
                    if rows:
                        store.write_many(rows, symbol, interval="1m", source="rest_bulk")
                        stats["bulk_rows"] += len(rows)
            stats["bulk_files"] += 1
        except Exception as e:  # noqa: BLE001
            stats["errors"].append(f"bulk:{month_str}:{e}")
            report("bulk_error", file=month_str, period="monthly", error=str(e))
        # next month
        if cur.month == 12:
            cur = cur.replace(year=cur.year+1, month=1)
        else:
            cur = cur.replace(month=cur.month+1)
        report("bulk", file=month_str, period="monthly", bulk_files=stats["bulk_files"])
        time.sleep(pause_s)

    # daily files for current month up to yesterday
    month_start_ms = int(datetime(now_dt.year, now_dt.month, 1, tzinfo=timezone.utc).timestamp()*1000)
    day = datetime.fromtimestamp(max(resume_ms, month_start_ms)/1000, timezone.utc).replace(tzinfo=None)
    yesterday = (now_dt - timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    while day <= yesterday:
        date_str = day.strftime("%Y-%m-%d")
        report("bulk", file=date_str, period="daily", bulk_files=stats["bulk_files"])
        try:
            data = dl.download_verified(symbol, "1m", date_str, period="daily")
            import io, zipfile
            with zipfile.ZipFile(io.BytesIO(data)) as z:
                for name in z.namelist():
                    if not name.endswith('.csv'): continue
                    rows = _parse_binance_kline_csv(z.read(name), symbol)
                    rows = [c for c in rows if start_ms <= int(c.t)*1000 < end_ms]
                    if rows:
                        store.write_many(rows, symbol, interval="1m", source="rest_bulk")
                        stats["bulk_rows"] += len(rows)
            stats["bulk_files"] += 1
        except Exception as e:
            # missing daily bulk is common for recent days; REST will fill
            stats["errors"].append(f"bulk:{date_str}:{e}")
            report("bulk_error", file=date_str, period="daily", error=str(e))
        day = day + timedelta(days=1)
        report("bulk", file=date_str, period="daily", bulk_files=stats["bulk_files"])
        time.sleep(pause_s)

    # REST for recent/residual
    stats["rest"] = rest_fetch_range_resumable(
        broker, store, symbol, start_ms, end_ms, pause_s=pause_s, progress=progress)

    # gap handling after build
    missing = store.missing_minutes(symbol, start_ms, end_ms, include_filled=False)
    stats["gap_rest"] = []
    # Repair every missing run, not only short holes: an unavailable monthly bulk file
    # must not silently leave weeks of history absent.
    for a,b in store._contiguous_runs(missing):
        try:
            stats["gap_rest"].append(
                rest_fetch_range_resumable(
                    broker, store, symbol, a, b, pause_s=pause_s, progress=progress,
                    resume_existing=False))
        except Exception as e:  # noqa: BLE001
            stats["errors"].append(f"rest_gap:{a}:{b}:{e}")
    gap_fill = store.fill_small_gaps(symbol, start_ms, end_ms, max_fill=9)
    missing_after = store.missing_minutes(symbol, start_ms, end_ms, include_filled=False)
    stats["missing_after"] = len(missing_after)
    stats["filled_after"] = store.filled_count(symbol, start_ms, end_ms)
    stats["history_candles"] = ((end_ms - start_ms) // BASE_MS) - len(missing_after)
    stats["history_target_candles"] = (end_ms - start_ms) // BASE_MS
    stats["history_days"] = int(days)
    stats["history_ready"] = stats["missing_after"] == 0 and stats["filled_after"] == 0
    stats["gap_fill"] = gap_fill
    report("complete", history_ready=stats["history_ready"],
           history_candles=stats["history_candles"],
           history_target_candles=stats["history_target_candles"],
           missing_after=stats["missing_after"], filled_after=stats["filled_after"])
    return stats
