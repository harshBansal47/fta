"""Public-data-only Binance market data client. No keys, no signing, no order endpoints."""
from __future__ import annotations

import json
import time
import urllib.parse
import urllib.error
import urllib.request
from typing import Any, Optional

from fta_data.settings import DataSettings
from fta_data.models import Candle


class PublicBinanceClient:
    def __init__(self, settings: DataSettings, on_ban=None):
        self.settings = settings
        self.rest_base_url = settings.rest_base_url.rstrip("/")
        self.ws_base = settings.ws_url.rstrip("/")
        self._last_used_weight: Optional[float] = None
        self.on_ban = on_ban

    def _get_json(self, path: str, params: dict) -> Any:
        q = {k: v for k, v in params.items() if v is not None}
        url = self.rest_base_url + path + ("?" + urllib.parse.urlencode(q) if q else "")
        req = urllib.request.Request(url, headers={"User-Agent": "fta-data/1.0"})
        timeout = float(self.settings.request_timeout_s)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                # header-based weight (no private endpoint)
                for k in ("X-MBX-USED-WEIGHT-1M", "x-mbx-used-weight-1m"):
                    v = resp.headers.get(k)
                    if v is not None:
                        try:
                            self._last_used_weight = float(v)
                        except Exception:
                            pass
                        break
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            if e.code in (418, 429):
                ra = e.headers.get("Retry-After")
                try:
                    wait = float(ra) if ra is not None else 60.0
                except Exception:
                    wait = 60.0
                until = time.time() + max(1.0, wait)
                if self.on_ban:
                    try:
                        self.on_ban(until, f"http_{e.code}")
                    except Exception:
                        pass
            raise

    def last_used_weight(self) -> Optional[float]:
        return self._last_used_weight

    def rest_klines(self, symbol: str, interval: str = "1m", start: Optional[int] = None,
                    end: Optional[int] = None, limit: int = 1000) -> list[Candle]:
        params = {"symbol": symbol, "interval": interval, "limit": int(limit)}
        if start is not None:
            params["startTime"] = int(start) * 1000
        if end is not None:
            params["endTime"] = int(end) * 1000
        rows = self._get_json("/fapi/v1/klines", params) or []
        out = []
        for r in rows:
            # [openTime, open, high, low, close, volume, closeTime, quoteVolume, trades, takerBuyBase, takerBuyQuote, ignore]
            c = Candle(t=int(r[0]) // 1000, o=float(r[1]), h=float(r[2]), l=float(r[3]), c=float(r[4]), v=float(r[5]))
            if len(r) > 7: c.quote_volume = float(r[7])
            if len(r) > 8: c.trades = int(r[8])
            if len(r) > 9: c.taker_buy_base = float(r[9])
            out.append(c)
        return out

    def exchange_info(self, symbol: str) -> dict:
        return self._get_json("/fapi/v1/exchangeInfo", {"symbol": symbol})

    def bulk_klines_monthly_url(self, symbol: str, year: int, month: int) -> str:
        sym = symbol.upper()
        return f"https://data.binance.vision/data/futures/um/monthly/klines/{sym}/1m/{sym}-1m-{year:04d}-{month:02d}.zip"

    def bulk_klines_daily_url(self, symbol: str, date: str) -> str:
        sym = symbol.upper()
        return f"https://data.binance.vision/data/futures/um/daily/klines/{sym}/1m/{sym}-1m-{date}.zip"

    def kline_stream_url(self, symbol: str, interval: str = "1m") -> str:
        return f"{self.ws_base}/market/ws/{symbol.lower()}@kline_{interval}"
