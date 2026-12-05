"""Binance Vision bulk archive import.

Chooses only months/days with missing minutes, prefetches zips concurrently,
verifies checksums via BulkDownloader, parses CSV rows and writes them to the
canonical store. Knows nothing about REST repair or full-build orchestration.
"""
from __future__ import annotations

import io
import zipfile
from datetime import datetime, timedelta, timezone
from typing import Callable, Optional

from fta.data.live import BulkDownloader
from fta.data.store import CandleStore, BASE_MS
from fta.indicators import Candle


def _parse_binance_kline_csv(data: bytes, symbol: str) -> list[Candle]:
    """Parse a Binance Vision klines CSV (monthly files may omit the header)."""
    out = []
    for line in data.decode("utf-8", errors="ignore").splitlines():
        line = line.strip()
        if not line or line.startswith("open_time"):
            continue
        parts = line.split(",")
        if len(parts) < 6:
            continue
        try:
            ot = int(float(parts[0]))
            ot_s = ot // 1000 if ot > 10 ** 12 else ot
            c = Candle(t=ot_s, o=float(parts[1]), h=float(parts[2]), l=float(parts[3]),
                       c=float(parts[4]), v=float(parts[5]))
            if len(parts) > 7:
                c.quote_volume = float(parts[7] or 0)
            if len(parts) > 8:
                c.trades = int(float(parts[8] or 0))
            if len(parts) > 9:
                c.taker_buy_base = float(parts[9] or 0)
            out.append(c)
        except Exception:  # noqa: BLE001
            continue
    return out


def _prefetch_ordered(items, fn, workers: int = 3):
    """Yield (item, result, error) in input order while `fn` runs concurrently."""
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


def default_fetch_bytes(url: str) -> bytes:
    import urllib.request
    req = urllib.request.Request(url, headers={"User-Agent": "fta/1.0"})
    with urllib.request.urlopen(req, timeout=30) as r:  # noqa: S310
        return r.read()


def _missing_periods(store: CandleStore, symbol: str, start_ms: int, end_ms: int) -> tuple[list[str], list[str]]:
    """Month keys and day keys whose candles are not fully present yet."""
    now_dt = datetime.fromtimestamp(end_ms / 1000, timezone.utc).replace(tzinfo=None)
    cur = datetime.fromtimestamp(start_ms / 1000, timezone.utc).replace(
        day=1, hour=0, minute=0, second=0, microsecond=0, tzinfo=None)
    months = []
    while (cur.year, cur.month) < (now_dt.year, now_dt.month):
        m_start = int(cur.replace(tzinfo=timezone.utc).timestamp() * 1000)
        nxt = cur.replace(year=cur.year + 1, month=1) if cur.month == 12 else cur.replace(month=cur.month + 1)
        m_end = int(nxt.replace(tzinfo=timezone.utc).timestamp() * 1000)
        if store.missing_minutes(symbol, max(start_ms, m_start), min(end_ms, m_end), include_filled=False):
            months.append(f"{cur.year:04d}-{cur.month:02d}")
        cur = nxt

    month_start_ms = int(datetime(now_dt.year, now_dt.month, 1, tzinfo=timezone.utc).timestamp() * 1000)
    day = datetime.fromtimestamp(max(start_ms, month_start_ms) / 1000, timezone.utc).replace(tzinfo=None)
    yesterday = (now_dt - timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    days = []
    while day <= yesterday:
        d_start = int(day.replace(tzinfo=timezone.utc).timestamp() * 1000)
        if store.missing_minutes(symbol, max(start_ms, d_start), min(end_ms, d_start + 86_400_000),
                                 include_filled=False):
            days.append(day.strftime("%Y-%m-%d"))
        day = day + timedelta(days=1)
    return months, days


class BulkImporter:
    """Import only the archive files needed to fill missing minutes."""

    def __init__(self, store: CandleStore, symbol: str, start_ms: int, end_ms: int,
                 stats: dict, report: Callable[..., dict], stop=None):
        self.store, self.symbol = store, symbol
        self.start_ms, self.end_ms = start_ms, end_ms
        self.stats, self.report, self.stop = stats, report, stop

    def run(self, fetch_bytes: Optional[Callable[[str], bytes]] = None) -> bool:
        """Return False if the operator stopped the build."""
        dl = BulkDownloader(fetch_bytes=fetch_bytes or default_fetch_bytes)
        months, days = _missing_periods(self.store, self.symbol, self.start_ms, self.end_ms)
        return (self._consume(dl, months, "monthly")
                and self._consume(dl, days, "daily"))

    def _consume(self, dl: BulkDownloader, keys: list[str], period: str) -> bool:
        for key, data, err in _prefetch_ordered(
                keys, lambda k: dl.download_verified(self.symbol, "1m", k, period=period), workers=3):
            if self.stop is not None and self.stop.is_set():
                self.stats["stopped"] = True
                return False
            self.report("bulk", file=key, period=period, bulk_files=self.stats["bulk_files"])
            if err is not None:
                self.stats["errors"].append(f"bulk:{key}:{err}")
                self.report("bulk_error", file=key, period=period, error=str(err))
                continue
            try:
                with zipfile.ZipFile(io.BytesIO(data)) as z:
                    for name in z.namelist():
                        if not name.endswith(".csv"):
                            continue
                        rows = _parse_binance_kline_csv(z.read(name), self.symbol)
                        rows = [c for c in rows if self.start_ms <= int(c.t) * 1000 < self.end_ms]
                        if rows:
                            self.store.write_many(rows, self.symbol, interval="1m", source="rest_bulk")
                            self.stats["bulk_rows"] += len(rows)
                self.stats["bulk_files"] += 1
            except Exception as e:  # noqa: BLE001
                from fta.log import exception
                exception(f"{self.symbol}: {period} bulk {key} could not be parsed")
                self.stats["errors"].append(f"bulk:{key}:{e}")
                self.report("bulk_error", file=key, period=period, error=str(e))
        return True
