"""Binance USDⓈ-M futures broker adapter (design doc 8, 7, 4).

Market: Binance USDⓈ-M PERPETUAL FUTURES ONLY. Margin mode and leverage (5x-100x) are human-configurable and applied here.
One-way position mode. Stops trigger on MARK_PRICE, reduce-only / close-position.
Trade permission only; NO withdrawals; IP whitelist recommended (doc 7).

KEYS ARE PROVIDED LATER. Read from environment (never hardcoded, never in config,
never in notes/logs/commits, never sent to agent code). Defaults to TESTNET.
NOT verified against live Binance in this sandbox: verify exchange numbers
(fees, maintenance margin, leverage brackets, filters) against current Binance
docs AND testnet before any live trading (doc intro, 7). Fee/maintenance numbers
fall back to Config defaults; runtime values from exchangeInfo/leverageBracket
override them.

Transport (`request`) is injectable so tests run without network/keys.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import random
import threading
import time
import uuid
import io
import urllib.error
import urllib.parse
import urllib.request
from typing import Callable, List, Optional

from fta.config import Config, SymbolInfo, DEFAULT_MIN_NOTIONAL, DEFAULT_LOT_STEP, DEFAULT_TICK_SIZE
from fta.indicators import Candle
from fta.risk import round_tick

LIVE_BASE = "https://fapi.binance.com"
TESTNET_BASE = "https://testnet.binancefuture.com"
WS_LIVE = "wss://fstream.binance.com"
WS_TESTNET = "wss://stream.binancefuture.com"

RECV_WINDOW_MS = 5000

# appended: prefix every clientAlgoId the bot creates; only manage OWN orders (or dedicated sub-account + trade-only keys)
BOT_ORDER_PREFIX = "fta_"

# ---------------- ALGO ORDER SERVICE (conditional orders; old /fapi/v1/order -> -4120) ----------------
ALGO_TYPE = "CONDITIONAL"
ALGO_ORDER = "/fapi/v1/algoOrder"                 # POST new / GET query / DELETE cancel
OPEN_ALGO_ORDERS = "/fapi/v1/openAlgoOrders"      # GET open algo orders
ALL_ALGO_ORDERS = "/fapi/v1/allAlgoOrders"        # GET historical algo orders
CANCEL_ALL_ALGO_ORDERS = "/fapi/v1/algoOpenOrders"  # DELETE cancel-all algo; symbol required (weight-40 safe); NOT /allOpenAlgoOrders
CONDITIONAL_TYPES = {"STOP_MARKET", "TAKE_PROFIT_MARKET", "STOP", "TAKE_PROFIT", "TRAILING_STOP_MARKET"}
ALGO_UPDATE_EVENT = "ALGO_UPDATE"                 # user-data stream event for algo orders (renamed)
STOP_TYPES = {"STOP_MARKET", "STOP", "STOP_LOSS", "STOP_LOSS_LIMIT", "TRAILING_STOP_MARKET"}
# explicit algoStatus mapping (req 6). PROTECTED = order still working & would trigger to protect.
ALGO_STATUS_PROTECTED = {"NEW", "WORKING", "PENDING", "ACCEPTED", "OPEN", "ACTIVE", "PARTIALLY_FILLED"}
ALGO_STATUS_NON_PROTECTED = {"TRIGGERED", "FINISHED", "CANCELED", "CANCELLED", "REJECTED", "EXPIRED",
                             "FAILED", "ERROR", "CLOSED", "FILLED", "COMPLETED", "DONE"}
# field renames across regular <-> algo order payloads (req 5); normalize defensively
ALGO_FIELD_ALIASES = {
    "algoId": ("algoId", "orderId", "id"),
    "clientAlgoId": ("clientAlgoId", "clientOrderId", "origClientOrderId", "newClientOrderId"),
    "algoStatus": ("algoStatus", "status", "orderStatus"),
    "algoType": ("algoType", "type_", "kind"),
    "triggerPrice": ("triggerPrice", "stopPrice", "activatePrice"),
    "workingType": ("workingType", "trigger", "triggerBy"),
    "closePosition": ("closePosition", "closeAll"),
    "reduceOnly": ("reduceOnly", "reduce_only"),
}


def _ensure_prefix(client_algo_id: str) -> str:
    if not client_algo_id:
        return BOT_ORDER_PREFIX + uuid.uuid4().hex[:12]
    s = str(client_algo_id)
    return s if s.startswith(BOT_ORDER_PREFIX) else BOT_ORDER_PREFIX + s


def _is_own_order(o: dict) -> bool:
    """Bot-created order? clientAlgoId/clientOrderId prefixed BOT_ORDER_PREFIX. Only these may be cancelled by bot."""
    cid = _field(o, "clientAlgoId", "clientOrderId", "origClientOrderId", "newClientOrderId", default="") or ""
    return str(cid).startswith(BOT_ORDER_PREFIX)


def _field(o: dict, *names, default=None):
    for n in names:
        if n in o and o[n] is not None:
            return o[n]
    return default


def _order_type(o: dict):
    return (_field(o, "type", "orderType", "algoType", "kind", default="") or "").upper()


def _order_side(o: dict):
    return _field(o, "side", "orderSide", default="")


def _is_stop(o: dict) -> bool:
    return _order_type(o) in STOP_TYPES


def _algo_status(o: dict) -> str:
    return (_field(o, "algoStatus", "status", "orderStatus", default="") or "").upper()


def _is_protected(o: dict) -> bool:
    """FAIL CLOSED on status (req6). Protection = stop-type AND algoStatus EXPLICITLY in protected set.
    TRIGGERED/FINISHED/CANCELED/REJECTED/EXPIRED, UNKNOWN, or EMPTY status -> NOT protected."""
    st = _algo_status(o)
    if st in ALGO_STATUS_NON_PROTECTED:
        return False
    if st not in ALGO_STATUS_PROTECTED:               # any status not explicitly protected -> unprotected
        return False
    return _order_type(o) in STOP_TYPES


def normalize_algo_order(raw: dict) -> dict:
    """Normalize renamed fields across algo-order payloads (req 5). Defensive; unknown preserved."""
    if not isinstance(raw, dict):
        return {}
    out = dict(raw)
    for canon, aliases in ALGO_FIELD_ALIASES.items():
        if canon not in out or out.get(canon) is None:
            v = _field(raw, *aliases)
            if v is not None:
                out[canon] = v
    # inner order wrapper (some payloads nest under 'order'/'algoOrder')
    inner = raw.get("order") or raw.get("algoOrder") or {}
    if isinstance(inner, dict):
        for canon, aliases in ALGO_FIELD_ALIASES.items():
            if out.get(canon) is None:
                v = _field(inner, *aliases)
                if v is not None:
                    out[canon] = v
    return out


def parse_algo_update(event: dict) -> dict:
    """Parse user-data ALGO_UPDATE event (renamed fields). Returns normalized + event type."""
    if not isinstance(event, dict):
        return {}
    et = event.get("e") or event.get("eventType") or event.get("type")
    # payload may be nested
    body = event.get("o") or event.get("algoOrder") or event.get("data") or event
    n = normalize_algo_order(body if isinstance(body, dict) else {})
    n["event_type"] = et; n["is_algo_update"] = (et == ALGO_UPDATE_EVENT)
    return n


class BinanceHTTPError(urllib.error.HTTPError):
    """HTTPError that keeps Binance's own error body, so logs say WHY (e.g. -1003 too many requests, 451 region
    block) instead of just 'HTTP Error 400'. Still an HTTPError (.code is the HTTP status). Never includes the
    query string (it carries the signature)."""

    def __init__(self, url: str, code: int, reason, headers, body: bytes):
        super().__init__(url, code, reason, headers, io.BytesIO(body or b""))
        self.path = urllib.parse.urlparse(url).path
        self.body_text = (body or b"").decode("utf-8", "replace")[:300]
        self.binance_code, self.binance_msg = None, ""
        try:
            j = json.loads(self.body_text)
            self.binance_code, self.binance_msg = j.get("code"), str(j.get("msg", ""))
        except Exception:                                   # noqa: BLE001  (HTML/WAF page etc.)
            pass
        try:
            self.retry_after = float(headers.get("Retry-After")) if headers and headers.get("Retry-After") else None
        except (TypeError, ValueError):
            self.retry_after = None

    def __str__(self) -> str:
        detail = (f"binance code {self.binance_code}: {self.binance_msg}" if self.binance_code is not None
                  else (self.body_text[:120] or str(self.reason)))
        ra = f" (retry after {self.retry_after:.0f}s)" if self.retry_after else ""
        return f"HTTP {self.code} on {self.path}: {detail}{ra}"


class BinanceBanned(Exception):
    """Raised instead of sending a request while a 418/429 ban window is active (sending more makes bans longer)."""
    code = 429

    def __init__(self, remaining_s: float):
        super().__init__(f"HTTP 429/418 rate-limit ban active; not sending requests for another {remaining_s:.0f}s")
        self.remaining_s = remaining_s


USER_AGENT = "fta-bot/1.0 (+python-urllib)"


_weight_lock = threading.Lock()
_last_used_weight = {"value": None, "ts": 0.0}


def last_used_weight():
    """Last X-MBX-USED-WEIGHT-1M reported by Binance (shared by all workers)."""
    with _weight_lock:
        return _last_used_weight["value"]


def _report_headers(headers) -> None:
    if headers is None:
        return
    try:
        val = headers.get("X-MBX-USED-WEIGHT-1M")
        if val is not None:
            with _weight_lock:
                _last_used_weight.update(value=float(val), ts=time.time())
    except Exception:  # noqa: BLE001
        pass


def _default_request(method: str, url: str, headers: Optional[dict], body: Optional[bytes], timeout: float):
    h = {"User-Agent": USER_AGENT, "Accept": "application/json"}
    h.update(headers or {})
    req = urllib.request.Request(url, data=body, method=method, headers=h)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:    # noqa: S310
            _report_headers(resp.headers)
            raw = resp.read().decode()
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as e:
        _report_headers(e.headers)
        try:
            payload = e.read()
        except Exception:                                   # noqa: BLE001
            payload = b""
        raise BinanceHTTPError(url, e.code, e.reason, e.headers, payload) from None


class BinanceBroker:
    """Broker protocol implementation. Construct with keys (or env). `cfg.testnet` selects endpoint."""

    def __init__(self, cfg: Optional[Config] = None, api_key: Optional[str] = None, api_secret: Optional[str] = None,
                 request: Optional[Callable] = None, timeout: float = 10.0):
        self.cfg = cfg or Config()
        self.last_setup_error = ""
        key_env = self.cfg.api_key_env; sec_env = self.cfg.api_secret_env
        # Optional LOCAL gitignored secrets file, with SEPARATE keys for testnet and live.
        # Never in Config; agent has no access. See fta.secrets. Explicit args win, then
        # mode-specific env/file, then the legacy generic pair.
        file_key, file_secret = "", ""
        try:
            from fta.secrets import resolve_secrets
            file_key, file_secret = resolve_secrets(
                testnet=self.cfg.testnet, key_env=key_env, sec_env=sec_env)
        except Exception:                                # noqa: BLE001
            from fta.log import exception
            exception("could not read local secrets file")
        self.api_key = api_key or file_key
        self.api_secret = api_secret or file_secret
        self.base = TESTNET_BASE if self.cfg.testnet else LIVE_BASE
        self.ws_base = WS_TESTNET if self.cfg.testnet else WS_LIVE
        self._ban_until = 0.0
        self.request = self._guarded(request or _default_request)
        self.timeout = timeout
        self._exchange_info_cache: Optional[dict] = None

    def ban_remaining(self) -> float:
        return max(0.0, self._ban_until - time.time())

    def _guarded(self, fn: Callable) -> Callable:
        """After a 418/429 stop sending (Binance escalates bans if you keep hitting it) and honour Retry-After."""
        def call(method, url, headers, body, timeout):
            rem = self.ban_remaining()
            if rem > 0:
                self._report_ban(rem)
                raise BinanceBanned(rem)
            try:
                return fn(method, url, headers, body, timeout)
            except urllib.error.HTTPError as e:
                if e.code in (418, 429):
                    wait = getattr(e, "retry_after", None) or (300.0 if e.code == 418 else 60.0)
                    self._ban_until = max(self._ban_until, time.time() + float(wait))
                    self._report_ban(self._ban_until - time.time())
                raise
        return call

    def _report_ban(self, remaining_s: float) -> None:
        """Tell every worker's limiter to stop sending during a 418/429 ban."""
        try:
            from fta.data.rate_limit import default_limiter
            default_limiter().pause(remaining_s)
        except Exception:  # noqa: BLE001
            pass

    def refresh_credentials(self) -> None:
        """Re-read keys for the CURRENT cfg.testnet (called when GUI toggles testnet)."""
        key, secret = "", ""
        try:
            from fta.secrets import resolve_secrets
            key, secret = resolve_secrets(testnet=self.cfg.testnet,
                                          key_env=self.cfg.api_key_env,
                                          sec_env=self.cfg.api_secret_env)
        except Exception:                                # noqa: BLE001
            from fta.log import exception
            exception("could not refresh credentials from local secrets file")
        self.api_key = key
        self.api_secret = secret
        self._exchange_info_cache = None

    # ---------------- transport / signing ----------------
    def _signed(self, method: str, path: str, params: Optional[dict] = None) -> dict:
        if not self.api_key or not self.api_secret:
            raise RuntimeError("Binance API key/secret not provided (env "
                               f"{self.cfg.api_key_env}/{self.cfg.api_secret_env}); keys supplied later")
        params = dict(params or {})
        params["timestamp"] = int(time.time() * 1000)
        params["recvWindow"] = RECV_WINDOW_MS
        query = urllib.parse.urlencode(params)
        sig = hmac.new(self.api_secret.encode(), query.encode(), hashlib.sha256).hexdigest()
        url = f"{self.base}{path}?{query}&signature={sig}"
        headers = {"X-MBX-APIKEY": self.api_key, "Content-Type": "application/x-www-form-urlencoded"}
        return self.request(method, url, headers, None, self.timeout)

    def _public(self, path: str, params: Optional[dict] = None) -> dict:
        q = urllib.parse.urlencode(params or {})
        url = f"{self.base}{path}" + (f"?{q}" if q else "")
        return self.request("GET", url, None, None, self.timeout)

    # ---------------- exchange info, filters, leverage brackets (doc 2,3) ----------------
    def exchange_info(self) -> dict:
        if self._exchange_info_cache is None:
            self._exchange_info_cache = self._public("/fapi/v1/exchangeInfo")
        return self._exchange_info_cache

    def _raw_symbol(self, symbol: str) -> Optional[dict]:
        for s in self.exchange_info().get("symbols", []):
            if s.get("symbol") == symbol:
                return s
        return None

    def symbol_info(self, symbol: str) -> Optional[SymbolInfo]:
        s = self._raw_symbol(symbol)
        if not s:
            return None
        tick = step = min_qty = max_qty = 0.0; min_notional = DEFAULT_MIN_NOTIONAL
        price_min = 0.0; price_max = float("inf")
        for f in s.get("filters", []):
            t = f.get("filterType")
            if t == "PRICE_FILTER":
                tick = float(f.get("tickSize", 0)); price_min = float(f.get("minPrice", 0)); price_max = float(f.get("maxPrice", "inf"))
            elif t == "LOT_SIZE":
                step = float(f.get("stepSize", 0)); min_qty = float(f.get("minQty", 0)); max_qty = float(f.get("maxQty", "inf"))
            elif t in ("MIN_NOTIONAL", "NOTIONAL"):
                min_notional = float(f.get("notional", f.get("minNotional", min_notional)))
        return SymbolInfo(
            symbol=symbol, min_notional=min_notional, lot_step=step or DEFAULT_LOT_STEP,
            tick_size=tick or DEFAULT_TICK_SIZE, min_qty=min_qty, max_qty=max_qty,
            price_min=price_min, price_max=price_max, status=s.get("status", "TRADING"),
            funding_interval_s=float(s.get("fundingIntervalHours", 8)) * 3600.0,
        )

    def symbol_info_for(self, symbol: str, planned_notional: Optional[float] = None) -> Optional[SymbolInfo]:
        """SymbolInfo enriched with leverage-bracket data for planned notional (doc 2,3):
        supports_leverage, maint_margin_rate, max_notional_for_leverage. Feed into risk.size_position(filters=...)."""
        base = self.symbol_info(symbol)
        if base is None:
            return None
        notional = planned_notional if planned_notional is not None else 0.0
        supports = self.max_leverage_at_notional(symbol, notional) or base.supports_leverage
        mmr = self.maint_margin_rate_at_notional(symbol, notional)
        cap = float("inf")
        for b in self.leverage_brackets(symbol):
            if notional >= b.get("notionalFloor", 0):
                # max notional still allowing `leverage`
                if int(b.get("initialLeverage", 0)) >= self.cfg.leverage:
                    cap = b.get("notionalCap", float("inf"))
        from dataclasses import replace
        return replace(base, supports_leverage=supports, maint_margin_rate=mmr, max_notional_for_leverage=cap)

    def leverage_brackets(self, symbol: str) -> List[dict]:
        """Read leverage brackets per symbol. Returns bracket list sorted by notional floor."""
        try:
            data = self._signed("GET", "/fapi/v1/leverageBracket", {"symbol": symbol})
        except Exception:
            return []
        for entry in data if isinstance(data, list) else [data]:
            if entry.get("symbol") == symbol:
                return sorted(entry.get("brackets", []), key=lambda b: b.get("notionalFloor", 0))
        return []

    def max_leverage_at_notional(self, symbol: str, notional: float) -> int:
        """Refuse coins that cannot do `cfg.leverage` at planned size (doc 2)."""
        brackets = self.leverage_brackets(symbol)
        if not brackets:
            return 0
        for b in brackets:
            if notional >= b.get("notionalFloor", 0) and notional <= b.get("notionalCap", float("inf")):
                return int(b.get("initialLeverage", 0))
        return int(brackets[-1].get("initialLeverage", 0))

    def maint_margin_rate_at_notional(self, symbol: str, notional: float) -> float:
        brackets = self.leverage_brackets(symbol)
        for b in brackets:
            if notional >= b.get("notionalFloor", 0) and notional <= b.get("notionalCap", float("inf")):
                return float(b.get("maintMarginRatio", self.cfg.maint_margin_rate))
        return self.cfg.maint_margin_rate

    def validate_symbol(self, symbol: str, planned_notional: Optional[float] = None) -> bool:
        """Coins validated against exchangeInfo + leverage brackets before start (doc 3)."""
        s = self._raw_symbol(symbol)
        if not s or s.get("status") != "TRADING":
            return False
        if s.get("contractType") not in (None, "PERPETUAL"):
            return False
        if planned_notional is not None:
            return self.max_leverage_at_notional(symbol, planned_notional) >= self.cfg.leverage
        return True

    # ---------------- margin mode / leverage / position mode (doc 8) ----------------
    @staticmethod
    def _err_code(e: Exception, code: str) -> bool:
        if code in str(e):
            return True
        body = getattr(e, "read", None)
        if callable(body):
            try:
                raw = body()
                if isinstance(raw, (bytes, bytearray)):
                    return code.encode() in raw or code in raw.decode(errors="ignore")
                return code in str(raw)
            except Exception:  # noqa: BLE001
                return False
        return False

    def _setup_error_detail(self, area: str, error: Exception) -> str:
        detail = str(error)
        try:
            body = error.read().decode() if hasattr(error, "read") else ""
            if body:
                import json as _json
                parsed = _json.loads(body)
                code = parsed.get("code")
                msg = parsed.get("msg")
                if code is not None or msg:
                    detail = f"Binance {code}: {msg}" if code is not None else f"Binance: {msg}"
        except Exception:
            from fta.log import debug
            debug(f"could not parse exchange error body for {area}")
        return f"{area} confirmation failed: {detail}"

    def set_margin_mode_and_leverage(self, symbol: str, leverage: int,
                                     margin_mode: str = "isolated") -> bool:
        """Set margin mode (ISOLATED/CROSSED) and leverage on Binance; both are human-configurable."""
        mode = "CROSSED" if str(margin_mode).lower() in ("cross", "crossed") else "ISOLATED"
        try:
            self._signed("POST", "/fapi/v1/marginType", {"symbol": symbol, "marginType": mode})
        except Exception as e:
            # -4046: no need to change margin type (already in the requested mode / cannot change with open position)
            if not self._err_code(e, "-4046"):
                self.last_setup_error = self._setup_error_detail("margin type", e)
                return False
        try:
            self._signed("POST", "/fapi/v1/leverage", {"symbol": symbol, "leverage": int(leverage)})
        except Exception as e:
            self.last_setup_error = self._setup_error_detail("leverage", e)
            return False
        self.last_setup_error = ""
        return True                          # exchange confirms by not erroring

    def set_isolated_leverage(self, symbol: str, leverage: int) -> bool:
        """Backwards-compatible wrapper (isolated only)."""
        return self.set_margin_mode_and_leverage(symbol, leverage, "isolated")

    def set_position_mode_one_way(self) -> bool:
        try:
            self._signed("POST", "/fapi/v1/positionSide/dual", {"dualSidePosition": "false"})
        except Exception as e:
            if not self._err_code(e, "-4059"):  # -4059: no need to change (already one-way)
                self.last_setup_error = self._setup_error_detail("one-way position mode", e)
                return False
        self.last_setup_error = ""
        return True

    # ---------------- order placement ----------------
    def _order_side_for_reduce(self, side: str) -> str:
        return "SELL" if side == "long" else "BUY"

    def place_entry(self, symbol, side, qty, client_id, price=None) -> dict:
        order_side = "BUY" if side == "long" else "SELL"
        params = {"symbol": symbol, "side": order_side, "quantity": qty, "newClientOrderId": client_id}
        if self.cfg.prefer_limit_entries and price is not None:
            # marketable-limit: price to CROSS spread w/ slippage buffer, tick-rounded; partials handled upstream
            sgn = 1 if order_side == "BUY" else -1
            info = self.symbol_info(symbol); tick = info.tick_size if info else DEFAULT_TICK_SIZE
            px = price * (1 + sgn * max(self.cfg.slippage_pct, 0.0001))
            px = round_tick(px, tick, "up" if sgn > 0 else "down")
            params["type"] = "LIMIT"; params["price"] = px; params["timeInForce"] = "GTC"
        else:
            # market only when speed matters AND spread gate has passed (doc 8)
            params["type"] = "MARKET"
        resp = self._signed("POST", "/fapi/v1/order", params)
        return {"qty": float(resp.get("executedQty", 0)), "order_id": resp.get("orderId"), "raw": resp}

    # ---------------- ALGO ORDER SERVICE (conditional orders moved; old /fapi/v1/order rejects -4120) ----------------
    # POST /fapi/v1/algoOrder algoType=CONDITIONAL. NOT verified live in sandbox; confirm exact field names vs docs.
    def _place_algo(self, symbol, side, order_type, stop_price, client_algo_id,
                    close_position=True, reduce_only=None, quantity=None, price=None, callback_rate=None) -> dict:
        client_algo_id = _ensure_prefix(client_algo_id)
        params = {"algoType": ALGO_TYPE, "symbol": symbol, "side": self._order_side_for_reduce(side),
                  "type": order_type, "triggerPrice": stop_price, "workingType": self.cfg.stop_trigger,
                  "positionSide": "BOTH", "clientAlgoId": client_algo_id}
        if close_position:
            params["closePosition"] = "true"                 # close-position; don't also require quantity
        else:
            params["reduceOnly"] = "true" if reduce_only is None else ("true" if reduce_only else "false")
            if quantity is not None:
                params["quantity"] = quantity
        if price is not None:
            params["price"] = price                           # STOP / TAKE_PROFIT (limit) variants
        if callback_rate is not None:
            params["callbackRate"] = callback_rate            # TRAILING_STOP_MARKET
        return self._signed("POST", ALGO_ORDER, params)

    def place_stop(self, symbol, side, stop_price, client_id) -> bool:
        """Conditional STOP_MARKET via ALGO ORDER service. MARK_PRICE trigger. close-position/reduce-only.
        Retry uses SAME idempotent client algo id. CONFIRM by querying the ALGO order (not regular order endpoint)."""
        try:
            cid = _ensure_prefix(client_id)
            resp = self._place_algo(symbol, side, self.cfg.stop_order_type, stop_price, cid, close_position=True)
            algo_id = resp.get("algoId") or resp.get("orderId")
            if algo_id is None and resp.get("clientAlgoId") is None and resp.get("clientOrderId") is None:
                return False
            # requirement 2: confirm stop by querying the algo order (with prefixed clientAlgoId)
            return self.query_algo_order(algo_id=algo_id, client_algo_id=cid, symbol=symbol)["ok"]
        except Exception:
            return False

    def place_take_profit(self, symbol, side, price, client_id) -> bool:
        """Conditional TAKE_PROFIT_MARKET via ALGO ORDER service. MARK_PRICE. close-position. Confirm algo order."""
        try:
            cid = _ensure_prefix(client_id)
            resp = self._place_algo(symbol, side, self.cfg.take_profit_order_type, price, cid, close_position=True)
            algo_id = resp.get("algoId") or resp.get("orderId")
            if algo_id is None and resp.get("clientAlgoId") is None and resp.get("clientOrderId") is None:
                return False
            return self.query_algo_order(algo_id=algo_id, client_algo_id=cid, symbol=symbol)["ok"]
        except Exception:
            return False

    def query_algo_order(self, algo_id=None, client_algo_id=None, symbol=None) -> dict:
        """Query Algo Order GET /fapi/v1/algoOrder (NOT regular order endpoint). Returns {ok, raw, status}."""
        params = {}
        if algo_id is not None:
            params["algoId"] = algo_id
        if client_algo_id is not None:
            params["clientAlgoId"] = client_algo_id
        # GET /fapi/v1/algoOrder takes algoId or clientAlgoId; NO symbol param in docs
        try:
            raw = self._signed("GET", ALGO_ORDER, params)
            n = normalize_algo_order(raw)
            status = _algo_status(n)
            # explicit status map (req6); TRIGGERED/FINISHED not protected; not rejected; exists
            ok = bool(n) and status in ALGO_STATUS_PROTECTED and status not in ALGO_STATUS_NON_PROTECTED
            return {"ok": ok, "raw": raw, "status": status}
        except Exception:
            return {"ok": False, "raw": {}, "status": ""}

    def open_algo_orders(self, symbol) -> list:
        """GET /fapi/v1/openAlgoOrders PER SYMBOL (symbol REQUIRED; weight 40; don't query without symbol)."""
        try:
            return self._signed("GET", OPEN_ALGO_ORDERS, {"symbol": symbol})
        except Exception:
            return []

    def historical_algo_orders(self, symbol=None, **kw) -> list:
        """GET /fapi/v1/allAlgoOrders (historical algo orders)."""
        params = {"symbol": symbol, **kw} if symbol else kw
        try:
            return self._signed("GET", ALL_ALGO_ORDERS, params)
        except Exception:
            return []

    def cancel_algo_order(self, symbol, algo_id=None, client_algo_id=None) -> bool:
        """DELETE /fapi/v1/algoOrder."""
        params = {"symbol": symbol}
        if algo_id is not None:
            params["algoId"] = algo_id
        if client_algo_id is not None:
            params["clientAlgoId"] = client_algo_id
        try:
            self._signed("DELETE", ALGO_ORDER, params); return True
        except Exception:
            return False

    def cancel_own_orders(self, symbol, prefix=None) -> None:
        """Cancel ONLY bot-owned orders (clientOrderId/clientAlgoId prefixed BOT_ORDER_PREFIX), regular AND algo, per symbol."""
        self.cancel_own_algo_orders(symbol, prefix=prefix)
        try:
            for o in self.open_orders():
                cid = _field(o, "clientOrderId", "origClientOrderId", default="") or ""
                if _field(o, "symbol") == symbol and str(cid).startswith(prefix or BOT_ORDER_PREFIX):
                    self.cancel_order(symbol, cid)
        except Exception:
            from fta.log import exception
            exception(f"cancel own regular orders failed for {symbol}")

    def cancel_own_algo_orders(self, symbol, prefix=None) -> None:
        """Cancel ONLY bot-owned algo orders (clientAlgoId prefixed); never manual orders. Individual DELETEs."""
        prefix = prefix or BOT_ORDER_PREFIX
        try:
            for o in self.open_algo_orders(symbol):
                cid = _field(o, "clientAlgoId", "clientOrderId", default="") or ""
                if str(cid).startswith(prefix):       # cancel ALL bot-owned algo (stop + TP + trailing), not just stops
                    self.cancel_algo_order(symbol, algo_id=_field(o, "algoId", "orderId"), client_algo_id=cid)
        except Exception:
            from fta.log import exception
            exception(f"cancel own algo orders failed for {symbol}")

    def cancel_all_algo_orders(self, symbol) -> None:
        """DELETE /fapi/v1/algoOpenOrders (cancel ALL open algo orders for symbol; symbol REQUIRED).
        NOTE appended req3: prefer cancel_own_algo_orders so manual orders aren't touched; or dedicated sub-account."""
        try:
            self._signed("DELETE", CANCEL_ALL_ALGO_ORDERS, {"symbol": symbol})
        except Exception:
            from fta.log import exception
            exception(f"cancel all algo orders failed for {symbol}")

    def replace_stop(self, symbol, side, stop_price, client_id) -> bool:
        """update_stop (TIGHTEN only): cancel/replace via ALGO endpoints; NEVER leave a gap with no stop.
        Place NEW algo stop FIRST, verify it, THEN cancel old algo stops (keep at least one stop active)."""
        if not self.place_stop(symbol, side, stop_price, client_id):       # new stop confirmed before touching old
            return False
        try:
            for o in self.open_algo_orders(symbol):
                if not _is_stop(o):
                    continue
                if _order_side(o) != self._order_side_for_reduce(side):
                    continue
                oid = _field(o, "algoId", "orderId"); cid = _field(o, "clientAlgoId", "clientOrderId")
                if cid == client_id or oid == client_id:
                    continue                                                # keep just-placed
                self.cancel_algo_order(symbol, algo_id=oid, client_algo_id=cid)
        except Exception:
            from fta.log import exception
            exception(f"replace_stop: could not cancel old stop for {symbol}")
        return True

    def cancel_order(self, symbol, client_id) -> bool:
        """Cancel regular order (fallback); conditional orders use cancel_algo_order."""
        try:
            self._signed("DELETE", "/fapi/v1/order", {"symbol": symbol, "origClientOrderId": client_id}); return True
        except Exception:
            return False

    def cancel_all_orders(self, symbol) -> None:
        """Cancel ALL regular orders AND ALL algo orders for symbol (no gap left)."""
        try:
            self._signed("DELETE", "/fapi/v1/allOpenOrders", {"symbol": symbol})
        except Exception:
            from fta.log import exception
            exception(f"cancel all regular orders failed for {symbol}")
        self.cancel_all_algo_orders(symbol)

    def flatten(self, symbol) -> None:
        """Close FIRST (market reduce-only) even if cancels fail; cancel leftover bot-owned AFTER; no stale order survives.
        cancel_all_* NOT used; own-only (req3). cancel_all_* reserved for kill-switch/flatten-everything + loud (req2)."""
        # 1) close position regardless of cancel success
        try:
            for p in self.open_positions():
                if p["symbol"] != symbol or p.get("qty", 0) == 0:
                    continue
                side = self._order_side_for_reduce(p["side"])
                try:
                    self._signed("POST", "/fapi/v1/order",
                                 {"symbol": symbol, "side": side, "type": "MARKET",
                                  "quantity": abs(p["qty"]), "reduceOnly": "true",
                                  "newClientOrderId": "fta_flatten-" + hashlib.md5(str(time.time()).encode()).hexdigest()[:10]})
                except Exception:
                    from fta.log import exception
                    exception(f"flatten: market close failed for {symbol}; will still cancel orders")
        except Exception:
            from fta.log import exception
            exception(f"flatten: could not read positions for {symbol}")
        # 2) cancel leftover BOT-OWNED orders AFTER closing (req3 own-only); cancel_all_* NOT used (req2);
        #    no stale fta_ order survives (req4). manual orders untouched.
        self.cancel_own_orders(symbol)
        self.on_position_closed(symbol)

    def on_position_closed(self, symbol) -> None:
        """After ANY close: cancel leftover **bot-owned** orders only (req3); no stale fta_ order survives (req4);
        manual orders untouched; cancel_all_* NOT used. `flatten-*` produced by this bot is fta_-prefixed."""
        self.cancel_own_orders(symbol)

    # ---------------- reconciliation data (doc 8, 11) ----------------
    def open_positions(self) -> list:
        try:
            data = self._signed("GET", "/fapi/v2/positionRisk")
        except Exception:
            return []
        out = []
        for p in data:
            amt = float(p.get("positionAmt", 0))
            if amt == 0:
                continue
            sym = p.get("symbol")
            side = "long" if amt > 0 else "short"
            has_stop = self._has_stop(sym, side)
            out.append({"symbol": sym, "side": side, "qty": amt, "margin": float(p.get("isolatedWallet", 0)) or float(p.get("initialMargin", 0)),
                        "entry": float(p.get("entryPrice", 0)), "has_stop": has_stop, "mark_price": float(p.get("markPrice", 0))})
        return out

    def _has_stop(self, symbol: str, side: str) -> bool:
        """Protected = regular stop OR algo-conditional stop (regular + algo open orders); not mistaken for orphan.
        TRIGGERED/FINISHED etc NOT protected (req6)."""
        try:
            for o in self.open_orders():
                if _field(o, "symbol") == symbol and _is_protected(o):
                    return True
        except Exception:
            from fta.log import warn
            warn(f"_has_stop: could not read open orders for {symbol}")
        try:
            for o in self.open_algo_orders(symbol):
                if _is_protected(o):
                    return True
        except Exception:
            from fta.log import warn
            warn(f"_has_stop: could not read algo orders for {symbol}")
        return False

    def open_orders(self) -> list:
        """REGULAR open orders (non-algo)."""
        try:
            return self._signed("GET", "/fapi/v1/openOrders")
        except Exception:
            return []

    def reconciliation_snapshot(self, symbols=None) -> dict:
        """Fetch positions + REGULAR open orders + ALGO open orders (req3). openAlgoOrders queried PER SYMBOL (req5)."""
        positions = self.open_positions()
        syms = list(symbols or []) + [p["symbol"] for p in positions]
        algo = []
        for sym in set(syms):
            if sym:
                algo.extend(self.open_algo_orders(sym))
        return {"positions": positions, "open_orders": self.open_orders(), "open_algo_orders": algo}

    def balances(self) -> dict:
        try:
            data = self._signed("GET", "/fapi/v2/balance")
            return {b.get("asset"): float(b.get("availableBalance", b.get("balance", 0))) for b in data}
        except Exception:
            return {}

    # ---------------- funding / spread / depth (doc 4) ----------------
    def funding(self, symbol: str) -> dict:
        try:
            d = self._public("/fapi/v1/premiumIndex", {"symbol": symbol})
            return {"funding_rate": float(d.get("lastFundingRate", 0)),
                    "next_funding_time_ms": int(d.get("nextFundingTime", 0)),
                    "mark_price": float(d.get("markPrice", 0))}
        except Exception:
            return {"funding_rate": 0.0, "next_funding_time_ms": 0, "mark_price": 0.0}

    def book_ticker(self, symbol: str) -> dict:
        d = self._public("/fapi/v1/ticker/bookTicker", {"symbol": symbol})
        bid = float(d.get("bidPrice", 0)); ask = float(d.get("askPrice", 0))
        mid = (bid + ask) / 2 if bid and ask else 0.0
        spread_pct = (ask - bid) / mid if mid else float("inf")
        return {"bid": bid, "ask": ask, "spread_pct": spread_pct,
                "bid_qty": float(d.get("bidQty", 0)), "ask_qty": float(d.get("askQty", 0))}

    def order_book_depth_usd(self, symbol: str, levels: int = 5) -> float:
        try:
            d = self._public("/fapi/v1/depth", {"symbol": symbol, "limit": levels})
            bid_usd = sum(float(p) * float(q) for p, q in d.get("bids", [])[:levels])
            ask_usd = sum(float(p) * float(q) for p, q in d.get("asks", [])[:levels])
            return min(bid_usd, ask_usd)
        except Exception:
            return 0.0

    # ---------------- historical klines (REST gap fill; doc 4) ----------------
    def rest_klines(self, symbol: str, interval: str = "1m", start: Optional[int] = None,
                    end: Optional[int] = None, limit: int = 1000,
                    timeout: Optional[float] = None) -> List[Candle]:
        """REST klines. start/end in SECONDS (converted to ms). Closed candles; respect rate limits upstream.

        `timeout` overrides the socket timeout for this call (history pages can be slow)."""
        params = {"symbol": symbol, "interval": interval, "limit": min(limit, 1000)}
        if start is not None:
            params["startTime"] = int(start * 1000)
        if end is not None:
            params["endTime"] = int(end * 1000)
        q = urllib.parse.urlencode(params)
        url = f"{self.base}/fapi/v1/klines" + (f"?{q}" if q else "")
        data = self.request("GET", url, None, None, timeout or self.timeout)
        out = []
        for k in data:
            out.append(Candle(t=int(k[0]) // 1000, o=float(k[1]), h=float(k[2]), l=float(k[3]),
                              c=float(k[4]), v=float(k[5] or 0.0),
                              quote_volume=float(k[7] or 0.0) if len(k) > 7 else 0.0,
                              trades=int(float(k[8] or 0)) if len(k) > 8 else 0,
                              taker_buy_base=float(k[9] or 0.0) if len(k) > 9 else 0.0))
        return out


# ---------------- user-data stream listen key (ask2) ----------------
LISTEN_KEY_PATH = "/fapi/v1/listenKey"
LISTEN_KEY_KEEPALIVE_INTERVAL_S = 1800     # keepalive ~every 30 min; listen key expires ~60 min

def _binance_create_listen_key(self) -> str:
    try:
        return self._signed("POST", LISTEN_KEY_PATH, {}).get("listenKey", "")
    except Exception:
        return ""

def _binance_keepalive_listen_key(self, listen_key: Optional[str] = None) -> bool:
    """PUT /fapi/v1/listenKey keepalive so the user-data stream key doesn't expire. listen key itself NOT a secret leak in logs."""
    try:
        params = {"listenKey": listen_key} if listen_key else {}
        self._signed("PUT", LISTEN_KEY_PATH, params); return True
    except Exception:
        return False

def _binance_close_listen_key(self, listen_key: Optional[str] = None) -> bool:
    try:
        params = {"listenKey": listen_key} if listen_key else {}
        self._signed("DELETE", LISTEN_KEY_PATH, params); return True
    except Exception:
        return False

BinanceBroker.create_listen_key = _binance_create_listen_key
BinanceBroker.keepalive_listen_key = _binance_keepalive_listen_key
BinanceBroker.close_listen_key = _binance_close_listen_key


# ---------------- user-data stream transport (same compliance hardening as kline WS) ----------------
WS_ROLLOVER_AFTER_S = 23 * 3600 + 300                 # proactive rollover ~23h50m before 24h hard disconnect
USER_WS_INACTIVITY_WATCHDOG_S = 90.0                  # silent freeze -> treat as stale + reconnect (ping/pong/message refresh)
USER_WS_PING_INTERVAL_S = 180.0                       # client ping cadence (server also pings ~3min)
USER_WS_PING_TIMEOUT_S = 60.0


class UserDataWS:
    """Binance USD-M user-data stream (listenKey) transport, hardened to the same WS compliance rules as kline WS.

    - listen key: create on connect; keepalive ~30min (expires ~60min); re-create on reconnect; close on stop.
    - proactive ~23h50m rollover before the 24h hard disconnect (close + reconnect; then FULL RECONCILE).
    - server `serverShutdown` / unexpected close -> reconnect; on reconnect -> re-create key + `on_reconnect` (full reconcile).
    - silent-freeze watchdog based on last received frame (message OR ping/pong); ping/pong handled by `websocket`.
    - exponential backoff + random jitter on reconnect (avoid 300/5min IP cap + 418); reconnect loop honours `stop`.
    - `on_event(event)` for each user-data event; ALGO_UPDATE / ORDER_TRADE_UPDATE normalization is done upstream.
    `ws_connect` injectable for tests. User-data routing is independent of the kline `/market` stream route.
    """
    def __init__(self, broker, on_event=None, *, on_reconnect=None, on_disconnect=None, alert=None, ws_connect=None, route="/ws"):
        self.broker = broker; self.on_event = on_event
        self.on_reconnect = on_reconnect; self.on_disconnect = on_disconnect; self.alert = alert
        self._ws_connect = ws_connect; self.route = route
        self._stop = threading.Event(); self._thread = None; self._app = None
        self.connected = False; self.last_msg_ts = 0.0; self.listen_key = None; self.url = ""
        self._conn_started = 0.0; self._last_keepalive = 0.0

    def start(self):
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, daemon=True, name="user-ws")
        self._thread.start()

    def stop(self):
        self._stop.set()
        app = self._app
        if app is not None:
            try: app.close()
            except Exception: pass
        if self.listen_key:
            try: self.broker.close_listen_key(self.listen_key)
            except Exception: pass

    # ---------- health ----------
    def _reconnect_delay(self, attempt: int) -> float:
        return min(2.0 * (2 ** min(attempt, 5)), 60.0) * (0.5 + random.random())   # backoff + jitter

    def _check_health(self, app):
        now = time.time()
        if now - self._conn_started > WS_ROLLOVER_AFTER_S or now - self.last_msg_ts > USER_WS_INACTIVITY_WATCHDOG_S:
            try: app.close()
            except Exception: pass
            return
        if self.listen_key and now - self._last_keepalive >= LISTEN_KEY_KEEPALIVE_INTERVAL_S:
            try:
                self.broker.keepalive_listen_key(self.listen_key); self._last_keepalive = now
            except Exception: pass

    # ---------- websocket callbacks ----------
    def _on_open(self, app):
        self.connected = True; self.last_msg_ts = time.time(); self._conn_started = time.time()

    def _on_message(self, app, message):
        self.last_msg_ts = time.time()
        try:
            event = json.loads(message)
        except (ValueError, TypeError):
            return
        if isinstance(event, dict) and event.get("e") == "serverShutdown":
            try: app.close()
            except Exception: pass
            return
        self._check_health(app)
        if self.on_event:
            try: self.on_event(event)
            except Exception: pass

    def _on_ping(self, app, message):
        self.last_msg_ts = time.time(); self._check_health(app)

    def _on_pong(self, app, message):
        self.last_msg_ts = time.time(); self._check_health(app)

    def _on_close(self, app, close_status_code=None, close_msg=None):
        self.connected = False

    def _on_error(self, app, error):
        self.connected = False

    # ---------- transport loop ----------
    def _run(self):
        from fta.log import log_every
        try:
            import websocket
        except Exception as e:  # noqa: BLE001
            from fta.log import exception
            exception("user-data WS: websocket-client unavailable")
            return
        connector = self._ws_connect or websocket.WebSocketApp
        attempt = 0
        ws_base = getattr(self.broker, "ws_base", WS_LIVE)
        while not self._stop.is_set():
            # listen key (create / re-create); cannot stream without it
            try:
                self.listen_key = self.broker.create_listen_key() or self.listen_key
            except Exception as e:  # noqa: BLE001
                self.listen_key = self.listen_key or ""
                log_every(("user_ws_key",), f"user-data WS: create_listen_key failed: {type(e).__name__}: {e}", "warn", every_s=60)
            if not self.listen_key:
                attempt += 1; self._stop.wait(self._reconnect_delay(attempt)); continue
            self.url = f"{ws_base}{self.route}/{self.listen_key}"
            app = connector(self.url, on_message=self._on_message, on_ping=self._on_ping, on_pong=self._on_pong,
                            on_open=self._on_open, on_close=self._on_close, on_error=self._on_error)
            self._app = app
            self.connected = True; self.last_msg_ts = time.time(); self._conn_started = time.time(); self._last_keepalive = time.time()
            try:
                app.run_forever(ping_interval=USER_WS_PING_INTERVAL_S, ping_timeout=USER_WS_PING_TIMEOUT_S, reconnect=0)
            except Exception as e:  # noqa: BLE001
                log_every(("user_ws_run",), f"user-data WS error: {type(e).__name__}: {e}; reconnecting", "warn", every_s=30)
            self.connected = False
            if self._stop.is_set():
                break
            attempt += 1
            if self.on_disconnect:
                try: self.on_disconnect()
                except Exception: pass
            if self.alert:
                try: self.alert("user-data stream disconnected; reconnect + FULL RECONCILE; listen-key re-created")
                except Exception: pass
            self._stop.wait(self._reconnect_delay(attempt))
            # close stale key (re-created next iteration); then full reconcile
            if self.listen_key:
                try: self.broker.close_listen_key(self.listen_key)
                except Exception: pass
            if self.on_reconnect:
                try: self.on_reconnect()
                except Exception: pass
        self.connected = False

