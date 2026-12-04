"""Connectivity diagnostics for the Binance REST endpoint: python -m fta data ping [--testnet].
Answers "why does every request fail?" with the real HTTP status / Binance error / hint. Public endpoints only."""
from __future__ import annotations

import json, os, socket, time, urllib.error, urllib.parse, urllib.request
from typing import List, Optional

LIVE, TESTNET = "https://fapi.binance.com", "https://testnet.binancefuture.com"
HINTS = {
    451: "Region block (Binance restricts some countries/IPs). Use a permitted network/VPN or run from another host.",
    403: "Blocked by Binance's firewall (WAF): wrong region/IP or a proxy/VPN datacenter range.",
    418: "IP banned for rate-limit abuse. Stop ALL bots/tools on this IP; wait out Retry-After (minutes to days).",
    429: "Rate limited. Reduce request rate/concurrency and wait Retry-After.",
    400: "Bad request (see Binance code/msg).",
}


def _get(url: str, timeout: float) -> dict:
    t0 = time.time()
    req = urllib.request.Request(url, headers={"User-Agent": "fta-bot/1.0 (+python-urllib)", "Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:    # noqa: S310
            raw = r.read().decode("utf-8", "replace")
            return {"ok": True, "status": r.status, "ms": int((time.time() - t0) * 1000), "json": _j(raw), "raw": raw[:200],
                    "used_weight": r.headers.get("X-MBX-USED-WEIGHT-1M")}
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", "replace")
        return {"ok": False, "status": e.code, "ms": int((time.time() - t0) * 1000), "raw": raw[:200], "json": _j(raw),
                "retry_after": e.headers.get("Retry-After")}
    except Exception as e:                                          # noqa: BLE001  DNS/TLS/timeout/proxy
        return {"ok": False, "status": None, "ms": int((time.time() - t0) * 1000), "error": f"{type(e).__name__}: {e}"}


def _j(raw: str):
    try:
        return json.loads(raw)
    except Exception:                                               # noqa: BLE001
        return None


def ping(base: str = LIVE, symbol: str = "BTCUSDT", timeout: float = 10.0) -> dict:
    host = urllib.parse.urlparse(base).hostname
    checks: List[dict] = []

    def add(name, ok, detail, hint=""):
        checks.append({"check": name, "ok": bool(ok), "detail": detail, **({"hint": hint} if hint and not ok else {})})

    proxies = {k: os.environ[k] for k in ("HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy") if k in os.environ}
    add("proxy env", True, proxies or "none")
    try:
        add("dns", True, sorted({a[4][0] for a in socket.getaddrinfo(host, 443)})[:3])
    except Exception as e:                                          # noqa: BLE001
        add("dns", False, f"{host}: {e}", "No DNS/internet. Check network, DNS, VPN.")
    r = _get(f"{base}/fapi/v1/ping", timeout)
    add("ping", r["ok"], r.get("error") or f"HTTP {r['status']} {r['ms']}ms", HINTS.get(r.get("status"), "TLS/proxy/timeout? see detail"))
    r = _get(f"{base}/fapi/v1/time", timeout)
    if r["ok"] and r.get("json"):
        skew = int(time.time() * 1000) - int(r["json"]["serverTime"])
        add("clock skew", abs(skew) < 1000, f"{skew} ms vs Binance", "Sync your system clock; signed requests fail with -1021 when skew > recvWindow.")
    else:
        add("server time", False, r.get("error") or f"HTTP {r['status']} {r['raw']}", HINTS.get(r.get("status"), ""))
    r = _get(f"{base}/fapi/v1/klines?symbol={symbol}&interval=1m&limit=2", timeout)
    rows = r.get("json") if isinstance(r.get("json"), list) else None
    detail = (f"{len(rows)} rows, last open_time={rows[-1][0]}, used-weight-1m={r.get('used_weight')}" if rows
              else r.get("error") or f"HTTP {r['status']} body={r['raw']} retry-after={r.get('retry_after')}")
    add(f"klines {symbol}", bool(rows), detail, HINTS.get(r.get("status"), "see detail"))
    return {"base": base, "ok": all(c["ok"] for c in checks), "checks": checks}
