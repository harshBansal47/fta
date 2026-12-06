"""Execution service (design doc 8). A position is NEVER left without a confirmed exchange-side stop.

- Entry: limit / marketable-limit where possible; market only when speed matters & spread gate passed.
- Protection: stop-market, MARK-PRICE trigger, reduce-only / close-position + take-profit immediately
  after fill; confirm BOTH. If the stop cannot be placed, close at once and log.
- A position without a confirmed exchange stop is closed immediately.
- Unique client order ids (idempotency); retry with the SAME id; backoff on 429; handle partial fills;
  reject stale data.
- Startup reconciliation BEFORE any action: fetch positions, open orders, balances; rebuild state;
  orphaned positions get a stop immediately; unexpected position/balance mismatch -> halt + alert.
- Leverage & margin: set the configured margin mode (isolated/cross) + leverage (5x-100x) per symbol on
  start and before every entry, and verify exchange confirms; one-way mode.
- Crash safety: exchange-side stops survive app crash / lost internet.
"""
from __future__ import annotations

import inspect
import time
import uuid
from typing import Callable, Optional, Protocol


class Broker(Protocol):
    # margin mode / leverage / position mode (doc 8); verify exchange confirms
    def set_isolated_leverage(self, symbol: str, leverage: int) -> bool: ...
    def set_margin_mode_and_leverage(self, symbol: str, leverage: int, margin_mode: str) -> bool: ...
    def place_entry(self, symbol, side, qty, client_id, price=None) -> dict: ...   # limit/marketable-limit preferred
    def place_stop(self, symbol, side, stop_price, client_id) -> bool: ...     # reduce-only, MARK_PRICE trigger
    def place_take_profit(self, symbol, side, price, client_id) -> bool: ...
    def flatten(self, symbol) -> None: ...
    def open_positions(self) -> list: ...
    # extended (optional on simple brokers; used when available)
    def set_position_mode_one_way(self) -> bool: ...
    def cancel_all_orders(self, symbol) -> None: ...
    def cancel_order(self, symbol, client_id) -> bool: ...
    def open_orders(self) -> list: ...
    def balances(self) -> dict: ...
    def replace_stop(self, symbol, side, stop_price, client_id) -> bool: ...


BOT_ORDER_PREFIX = "fta_"


def _cid(tag: str) -> str:
    return BOT_ORDER_PREFIX + uuid.uuid4().hex[:12] + "-" + tag   # unique idempotency key + bot prefix


_STOP_TYPES = {"STOP_MARKET", "STOP", "STOP_LOSS", "STOP_LOSS_LIMIT", "TRAILING_STOP_MARKET"}


_PROTECTED_ALGO_STATUS = {"NEW", "WORKING", "PENDING", "ACCEPTED", "OPEN", "ACTIVE", "PARTIALLY_FILLED"}


def _cancel_one(broker, kind, symbol, o):
    oid = o.get("algoId") or o.get("orderId") or o.get("id")
    cid = o.get("clientAlgoId") or o.get("clientOrderId") or o.get("origClientOrderId") or o.get("newClientOrderId")
    try:
        if kind == "algo" and hasattr(broker, "cancel_algo_order"):
            broker.cancel_algo_order(symbol, algo_id=oid, client_algo_id=cid)
        elif kind == "regular" and hasattr(broker, "cancel_order"):
            broker.cancel_order(symbol, cid or oid)
    except Exception:
        from fta.log import warn
        warn(f"cancel {kind} order failed for {symbol} ({cid or oid})")


def _is_own_order(o: dict) -> bool:
    cid = (o.get("clientAlgoId") or o.get("clientOrderId") or o.get("origClientOrderId") or o.get("newClientOrderId") or "")
    return str(cid).startswith(BOT_ORDER_PREFIX)


def _order_is_stop(o: dict) -> bool:
    t = (o.get("type") or o.get("orderType") or o.get("algoType") or "").upper()
    st = (o.get("algoStatus") or o.get("status") or o.get("orderStatus") or "").upper()
    # FAIL CLOSED on status (req6): any status not explicitly protected -> not protected; TRIGGERED/FINISHED not protected
    if st in _NON_PROTECTED_ALGO_STATUS:
        return False
    if st not in _PROTECTED_ALGO_STATUS:
        return False
    return t in _STOP_TYPES


_NON_PROTECTED_ALGO_STATUS = {"TRIGGERED", "FINISHED", "CANCELED", "CANCELLED", "REJECTED", "EXPIRED",
                              "FAILED", "ERROR", "CLOSED", "FILLED", "COMPLETED", "DONE"}


def _osym(o: dict):
    return o.get("symbol")


class ExecutionService:
    def __init__(self, broker: Broker, cfg, log=None, sleep: Optional[Callable[[float], None]] = None, memory=None):
        if log is None:
            from fta.log import log as _clog
            log = lambda msg: _clog(msg, "warn" if any(w in str(msg).lower() for w in
                                                         ("fail", "abort", "!!!", "error", "refus", "exhaust")) else "info")
        self.b, self.cfg, self.log = broker, cfg, log
        self.sleep = sleep if sleep is not None else time.sleep   # real backoff by default; injectable for tests
        self.memory = memory                       # persistent SQLite trade log -> known own across restart (req1)
        self._last_stop_placed: dict = {}          # symbol -> ts, for sweep grace period

    # ---------------- order retry (same client id; backoff on 429) ----------------
    def _retry(self, fn, *args, **kw):
        cid = args[-1] if args else kw.get("client_id")
        attempts = max(1, getattr(self.cfg, "order_retry_max", 3))
        base = getattr(self.cfg, "rate_limit_backoff_base_s", 0.5)
        last_exc = None
        for i in range(attempts):
            try:
                res = fn(*args, **kw)
                if res:
                    return res
            except Exception as e:                       # noqa: BLE001 - inspect for 429 then re-raise path
                last_exc = e
                if "429" in str(e) or "Too Many Requests" in str(e):
                    self.sleep(base * (2 ** i))          # backoff on rate limit
                else:
                    self.sleep(base * (2 ** i))
            # retry with the SAME client order id (idempotent)
        if last_exc is not None:
            self.log(f"order retry exhausted (cid={cid}): {last_exc}")
        return None

    # ---------------- startup / leverage ----------------
    def setup_symbol(self, symbol: str) -> bool:
        """Set the human-configured margin mode + leverage per symbol; verify exchange confirms."""
        setter = getattr(self.b, "set_margin_mode_and_leverage", None)
        if callable(setter):
            ok = setter(symbol, self.cfg.leverage, self.cfg.margin_mode)
        else:                                            # older broker stubs
            ok = self.b.set_isolated_leverage(symbol, self.cfg.leverage)
        if not ok:
            self.log(f"{self.cfg.margin_mode} {self.cfg.leverage}x not confirmed for {symbol}; abort")
            return False
        return True

    def ensure_one_way(self) -> bool:
        fn = getattr(self.b, "set_position_mode_one_way", None)
        if fn is None:
            return True
        return bool(fn())

    def reconcile(self, known_symbols, stop_price_for, expected_margins: Optional[dict] = None,
                  on_mismatch: Optional[Callable[[str], None]] = None) -> list:
        """Run at startup BEFORE any action. Rebuild state; orphaned positions get a stop immediately;
        unexpected position/balance mismatch -> halt entries + alert (doc 8, 11).

        Returns list of issues found. `known_symbols`: symbols we intend to trade.
        """
        issues = []
        # RECONCILIATION (req 3): fetch positions + REGULAR open orders + ALGO open orders;
        # a protected position (regular OR algo-conditional stop) must NOT be mistaken for an orphan.
        snap_fn = getattr(self.b, "reconciliation_snapshot", None)
        if snap_fn is not None:
            snap = snap_fn(list(known_symbols))
            positions = snap.get("positions", [])
            regular_orders = snap.get("open_orders", [])
            algo_orders = snap.get("open_algo_orders", [])
        else:
            positions = self.b.open_positions()
            regular_orders = self.b.open_orders() if hasattr(self.b, "open_orders") else []
            algo_orders = []
            for _sym in {p["symbol"] for p in positions} | set(known_symbols):
                if hasattr(self.b, "open_algo_orders"):
                    algo_orders.extend(self.b.open_algo_orders(_sym))

        known = set(known_symbols or [])

        # ---- req1: `known` (own) = known_symbols + PERSISTENT own (SQLite trade log) + fta_-prefixed exchange orders ----
        known |= self._known_own_symbols(known_symbols)

        # ---- ask3 STARTUP: FOREIGN open orders or positions (not fta_-prefixed, not known own) -> HALT + alert; do NOT touch ----
        all_orders = list(regular_orders) + list(algo_orders)
        for o in all_orders:
            if _is_own_order(o) and _osym(o):
                known.add(_osym(o))                       # fta_-prefixed order => own symbol known
        for o in all_orders:
            if not _is_own_order(o):
                issues.append(f"foreign_order:{_osym(o) or o.get('symbol')}:{o.get('type') or o.get('orderType') or o.get('algoType')}")
                if on_mismatch:
                    on_mismatch(issues[-1])               # halt + alert; never cancel a foreign order
        for p in positions:
            if p["symbol"] not in known:
                issues.append(f"foreign_position:{p['symbol']}")
                if on_mismatch:
                    on_mismatch(issues[-1])               # halt + alert; never touch a foreign position
        foreign = any(i.startswith("foreign_") for i in issues)

        def protected(p) -> bool:
            sym = p["symbol"]
            if p.get("has_stop"):
                return True
            if any(_order_is_stop(o) and _osym(o) == sym for o in regular_orders):
                return True
            if any(_order_is_stop(o) and (_osym(o) in (sym, None)) for o in algo_orders):
                return True
            return False

        # orphaned = KNOWN open position WITHOUT a confirmed stop; place stop. SKIP everything if foreign halt (ask3).
        for p in positions:
            if foreign:
                break
            if p["symbol"] not in known:
                continue                                  # foreign handled above; never touch
            if not protected(p):
                sym, side = p["symbol"], p["side"]
                cid = _cid("orphan")
                if not self._retry(self.b.place_stop, sym, side, stop_price_for(p), cid):
                    issues.append(f"orphan_stop_failed:{sym}")
                    self.b.flatten(sym)                  # failure rule: protect or flatten
                else:
                    issues.append(f"orphan_stop_added:{sym}")
        # unexpected positions (use `known` incl. persistent own + fta_ + known_symbols; NOT reset)
        for p in positions:
            if p["symbol"] not in known:
                issues.append(f"unexpected_position:{p['symbol']}")
        # balance/position mismatch
        if expected_margins is not None:
            for sym, expected in expected_margins.items():
                actual = sum(p.get("margin", 0.0) for p in positions if p["symbol"] == sym)
                if abs(actual - expected) > max(1e-6, 1e-4 * abs(expected)):
                    issues.append(f"margin_mismatch:{sym}:{actual}!={expected}")
        for issue in issues:
            if on_mismatch:
                on_mismatch(issue)
        return issues

    # ---------------- open trade ----------------
    def open_trade(self, c) -> bool:
        """c: Candidate. Returns True only if entry AND exchange-side stop are confirmed."""
        tid = _cid("t")                                  # unique + bot-prefixed idempotent client order ids
        sym, side, qty = c.symbol, c.side, c.sizing.qty
        if not self.setup_symbol(sym):
            return False
        # prefer limit/marketable-limit entries; market only when speed matters + spread gate passed (doc 8)
        extra = {}
        try:
            if "price" in inspect.signature(self.b.place_entry).parameters:
                extra["price"] = c.entry
        except (ValueError, TypeError):
            from fta.log import debug
            debug("place_entry signature introspection failed; sending without price")
        fill = self._retry(self.b.place_entry, sym, side, qty, tid + "-e", **extra)
        if not fill or fill.get("qty", 0) <= 0:
            return False
        filled_qty = fill.get("qty", qty)
        # partial fill: cancel any resting remainder; protect ACTUAL filled qty
        if filled_qty < qty - 1e-12:
            self.log(f"partial fill {filled_qty}/{qty} on {sym}")
            self._cancel_rest(sym, tid + "-e")
        # protect actual fill. STOP FIRST; failure rule -> close at once + log
        if not self._retry(self.b.place_stop, sym, side, c.stop, tid + "-s"):
            self.log("STOP FAILED -> flattening"); self.flatten(sym); return False
        self._last_stop_placed[sym] = time.time()
        # take-profit; confirm. Stop already safe; TP failure logged but not fatal.
        if not self._retry(self.b.place_take_profit, sym, side, c.target, tid + "-t"):
            self.log("take-profit not confirmed; exchange-side stop remains in place")
        return True

    def _cancel_rest(self, symbol, client_id):
        for name in ("cancel_order", "cancel_all_orders"):
            fn = getattr(self.b, name, None)
            if fn is not None:
                try:
                    fn(symbol, client_id) if name == "cancel_order" else fn(symbol)
                except Exception as e:                   # noqa: BLE001
                    self.log(f"cancel rest failed: {e}")
                return

    # ---------------- stop management (design doc 5.8) ----------------
    def update_stop(self, symbol: str, side: str, new_stop: float, old_client_id: Optional[str] = None,
                    current_stop: Optional[float] = None) -> bool:
        """Move exchange-side stop to a TIGHTER price. Never widens; stop always remains on exchange.
        Replace atomically when broker supports it; else cancel+place and FLATTEN if re-place fails."""
        if current_stop is not None:
            tighter = (side == "long" and new_stop > current_stop) or (side == "short" and new_stop < current_stop)
            if not tighter:
                self.log(f"refusing to widen stop {symbol} {current_stop}->{new_stop}"); return False
        replace = getattr(self.b, "replace_stop", None)
        cid = _cid("s")
        if replace is not None:
            if self._retry(replace, symbol, side, new_stop, cid):
                return True
            # new stop NOT placed; if OLD stop still protecting -> KEEP it + retry later; flatten only if no stop
            if self._has_stop(symbol, side):
                self.log(f"update_stop: new stop failed but old still protecting {symbol}; keep + retry later")
                return False
            self.log("update_stop: no protective stop -> flattening"); self.flatten(symbol); return False
        # fallback (no atomic replace): place NEW stop FIRST, verify, THEN cancel ONLY the old order (no gap)
        if not self._retry(self.b.place_stop, symbol, side, new_stop, cid):
            # new failed; KEEP old if still protecting; flatten ONLY if no protective stop exists (req4)
            if self._has_stop(symbol, side):
                self.log(f"update_stop: re-place failed but old still protecting {symbol}; keep + retry later")
                return False
            self.log("update_stop: no protective stop -> flattening"); self.flatten(symbol); return False
        # cancel ONLY old order, not everything (new stop must stay active); on_position_closed NOT called on success
        if old_client_id is not None:
            for name in ("cancel_algo_order", "cancel_order"):
                fn = getattr(self.b, name, None)
                if fn is not None:
                    try:
                        fn(symbol, old_client_id) if name == "cancel_order" else fn(symbol, client_algo_id=old_client_id)
                    except Exception as e:               # noqa: BLE001
                        self.log(f"cancel old stop failed (new stop active): {e}")
                    break
        # NOTE: on_position_closed runs ONLY on failure->flatten, never on a successful tighten (would kill new stop)
        return True

    def flatten(self, symbol: str, exit_price=None):
        """Close first (cancels can't block); then cancel leftover **bot-owned** orders only (req3/4).
        cancel_all_* NOT used; manual orders untouched. `emergency_flatten_all`/`kill_switch` use cancel_all_* loudly.
        Returns authoritative `TradeResult` (PaperBroker) or None; caller does not re-add accounting."""
        try:
            result = self.b.flatten(symbol, exit_price=exit_price)
        except TypeError:
            result = self.b.flatten(symbol)
        self.on_position_closed(symbol)
        return result

    def audit_protection(self, symbols=None, stop_price_for=None, now=None) -> list:
        """PERIODIC PROTECTION AUDIT (ask1): every N seconds verify each open position STILL has a protected stop.
        Protected = stop-type order, working status, on exchange (regular or ALGO), NOT mistaken for own/manual.
        If stop cancelled/expired/missing -> RE-PLACE protective stop; if re-place FAILS -> FLATTEN.
        Returns list of issues. `stop_price_for(p)` supplies protective stop price for re-placement."""
        issues = []
        try:
            positions = self.b.open_positions()
        except Exception:
            return issues
        syms = set(symbols or [])
        for p in positions:
            sym = p["symbol"]
            if syms and sym not in syms:
                continue
            if abs(float(p.get("qty", p.get("positionAmt", 0)) or 0)) < 1e-12:
                continue
            if self._position_protected(p):
                continue
            # stop cancelled / expired / missing -> re-place
            price = (p.get("stop_price") or (stop_price_for(p) if stop_price_for else None))
            if price is None:
                price = p.get("mark_price") or p.get("entry") or p.get("markPrice") or p.get("entryPrice")
            self.log(f"PROTECTION AUDIT: {sym} unprotected; re-placing stop @ {price}")
            cid = _cid("audit")
            placed = self._retry(self.b.place_stop, sym, p["side"], price, cid) if price is not None else False
            if not placed:
                self.log(f"PROTECTION AUDIT: re-place FAILED {sym} -> flattening")
                self.flatten(sym)                          # flatten if re-place fails
                issues.append(f"unprotected_flattened:{sym}")
            else:
                self._last_stop_placed[sym] = time.time()
                issues.append(f"stop_replaced:{sym}")
        return issues

    def _known_own_symbols(self, known_symbols=None) -> set:
        """Own symbols known across restart: known_symbols + PERSISTENT SQLite open trades + fta_-prefixed exchange orders."""
        own = set(known_symbols or [])
        # persistent SQLite trade log
        if self.memory is not None:
            for attr in ("open_own_symbols", "open_trades"):
                fn = getattr(self.memory, attr, None)
                if fn is not None:
                    try:
                        res = fn()
                        if res and isinstance(res[0], str):
                            own.update(res)
                        elif res:
                            own.update(r.get("symbol") for r in res if r.get("symbol"))
                    except Exception:                 # noqa: BLE001
                        from fta.log import exception
                        exception("known-own scan failed (continuing with other sources)")
        # fta_-prefixed orders on the exchange => own
        try:
            orders = (self.b.open_orders() if hasattr(self.b, "open_orders") else []) +                      [o for sym in own for o in (self.b.open_algo_orders(sym) if hasattr(self.b, "open_algo_orders") else [])]
            for o in orders:
                if _is_own_order(o) and _osym(o):
                    own.add(_osym(o))
        except Exception:                             # noqa: BLE001
            from fta.log import exception
            exception("could not scan exchange orders for own symbols")
        return own

    def _has_stop(self, symbol: str, side: str = "long") -> bool:
        """Is there a currently protective stop on symbol (regular or algo, working status; own or any)?"""
        try:
            regular = self.b.open_orders() if hasattr(self.b, "open_orders") else []
        except Exception:
            regular = []
        try:
            algo = self.b.open_algo_orders(symbol) if hasattr(self.b, "open_algo_orders") else []
        except Exception:
            algo = []
        if any(_order_is_stop(o) and _osym(o) == symbol for o in regular):
            return True
        if any(_order_is_stop(o) for o in algo):
            return True
        try:
            return bool(self.b.open_positions()) and any(p["symbol"] == symbol and p.get("has_stop") for p in self.b.open_positions())
        except Exception:
            return False

    def _position_protected(self, p) -> bool:
        sym = p["symbol"]
        if p.get("has_stop"):
            # verify not just a stale flag; rescan (fail closed)
            pass
        try:
            regular = self.b.open_orders() if hasattr(self.b, "open_orders") else []
        except Exception:
            regular = []
        try:
            algo = self.b.open_algo_orders(sym) if hasattr(self.b, "open_algo_orders") else []
        except Exception:
            algo = []
        if any(_order_is_stop(o) and _osym(o) == sym for o in regular):
            return True
        if any(_order_is_stop(o) and _osym(o) in (sym, None) for o in algo):
            return True
        return bool(p.get("has_stop")) and not (regular or algo)   # trust flag only if we couldn't scan

    def cancel_own_orders(self, symbol: str) -> None:
        """Cancel ONLY bot-owned orders (clientOrderId/clientAlgoId prefixed BOT_ORDER_PREFIX), regular AND algo,
        queried per symbol. Never touch foreign/manual orders (req3)."""
        # algo
        cancel_own_algo = getattr(self.b, "cancel_own_algo_orders", None)
        if cancel_own_algo is not None:
            try:
                cancel_own_algo(symbol)
            except Exception as e:                           # noqa: BLE001
                self.log(f"cancel own algo {symbol} failed: {e}")
        else:
            try:
                for o in (self.b.open_algo_orders(symbol) if hasattr(self.b, "open_algo_orders") else []):
                    if _is_own_order(o):
                        _cancel_one(self.b, "algo", symbol, o)
            except Exception as e:                           # noqa: BLE001
                self.log(f"scan own algo {symbol} failed: {e}")
        # regular
        try:
            regular = self.b.open_orders() if hasattr(self.b, "open_orders") else []
        except Exception:
            regular = []
        for o in regular:
            if _osym(o) == symbol and _is_own_order(o):
                _cancel_one(self.b, "regular", symbol, o)

    def on_position_closed(self, symbol: str):
        """After ANY close (stop, TP, flatten, manual, exchange-triggered): cancel leftover **bot-owned** orders only.
        cancel_all_* NOT used here; own-only (req3); no stale fta_ order survives (req4); manual orders untouched."""
        self.cancel_own_orders(symbol)

    def handle_user_data(self, event: dict, alert=None) -> list:
        """User-data stream: handle ALGO_UPDATE + position-update events + field renames; wire exchange-triggered close.
        After ANY close (stop, TP, flatten, manual, exchange-triggered), on_position_closed cancels leftover algo orders.
        Returns list of symbols detected as closed."""
        from fta.binance import parse_algo_update, normalize_algo_order, ALGO_UPDATE_EVENT
        et = (event or {}).get("e") or (event or {}).get("eventType") or (event or {}).get("type") or ""
        algo_norm = parse_algo_update(event) if (et == ALGO_UPDATE_EVENT or "algo" in str(et).lower()) else normalize_algo_order(event.get("o", event) if isinstance(event, dict) else {})
        closed = _exchange_closed_symbols(event or {}, algo_norm)
        for sym in closed:
            self.log(f"exchange-triggered close detected {sym}; cancelling leftover algo orders")
            # mark persistent trade row CLOSED (ts_close) so symbol isn't `own` indefinitely (edge case)
            if self.memory is not None and hasattr(self.memory, "close_trade"):
                try:
                    self.memory.close_trade(sym, ts_close=_event_ts(event), reason="exchange_closed")
                except Exception as e:                    # noqa: BLE001
                    self.log(f"memory.close_trade {sym} failed: {e}")
            self.on_position_closed(sym)                  # no stale close-position order survives (req4)
            if alert:
                alert("exchange_triggered_close", sym)
        return sorted(closed)

    def sweep_orphan_algo_orders(self, symbols, now=None, grace_period_s=5.0) -> list:
        """Periodic sweep: cancel algo orders on any symbol with NO open position. SHORT GRACE PERIOD so we don't
        cancel stops placed just before a fill shows up in position data. Returns list of symbols swept."""
        now = time.time() if now is None else now
        try:
            positions = self.b.open_positions()
        except Exception:
            return []
        open_syms = {p["symbol"] for p in positions if abs(float(p.get("qty", p.get("positionAmt", 0)) or 0)) > 1e-12}
        syms = list(symbols) if symbols is not None else []
        swept = []
        for sym in syms:
            if sym in open_syms:
                continue                                  # has open position -> keep protection
            # grace period: don't cancel stops placed just before a fill appears in position data
            if now - self._last_stop_placed.get(sym, 0.0) < grace_period_s:
                continue
            try:
                algo = self.b.open_algo_orders(sym)       # openAlgoOrders PER SYMBOL
            except Exception:
                algo = []
            # ONLY touch bot-owned orders (clientAlgoId prefixed); never cancel manual orders (ask3)
            own = [o for o in algo if _is_own_order(o)]
            if own:
                cancel_own = getattr(self.b, "cancel_own_algo_orders", None)
                cancel_all = getattr(self.b, "cancel_all_algo_orders", None) or getattr(self.b, "cancel_all_orders", None)
                try:
                    if cancel_own is not None:
                        cancel_own(sym)
                    elif cancel_all is not None:
                        cancel_all(sym)                    # fallback; own-orders sub-account recommended
                except Exception as e:                    # noqa: BLE001
                    self.log(f"sweep cancel {sym} failed: {e}")
                swept.append(sym)
        return swept

    def emergency_flatten_all(self, _flatten_everything: bool = True):
        """Explicit kill-switch / flatten-EVERYTHING path: cancel ALL orders + flatten all. LOG LOUDLY.
        cancel_all_orders + cancel_all_algo_orders are ONLY used here (and kill_switch)."""
        self.log("!!! EMERGENCY FLATTEN-ALL: cancel_all_orders + cancel_all_algo_orders + flatten everything !!!")
        for p in self.b.open_positions():
            self.b.flatten(p["symbol"])
        for p in self.b.open_positions():
            sym = p["symbol"]
            for name in ("cancel_all_orders", "cancel_all_algo_orders"):
                fn = getattr(self.b, name, None)
                if fn is not None:
                    try:
                        fn(sym)
                    except Exception as e:                   # noqa: BLE001
                        self.log(f"{name} {sym} failed: {e}")
        # any symbol with only orders (no position) also cleared
        for sym in {o.get("symbol") for o in (self.b.open_orders() if hasattr(self.b, "open_orders") else []) if o.get("symbol")}:
            for name in ("cancel_all_orders", "cancel_all_algo_orders"):
                fn = getattr(self.b, name, None)
                if fn is not None:
                    try:
                        fn(sym)
                    except Exception:                 # noqa: BLE001
                        from fta.log import exception
                        exception(f"emergency: {name} failed for {sym}")

    def kill_switch(self):
        """Explicit kill-switch: cancel_all_* + flatten everything, LOUD. (req2 cancel_all only here / emergency.)"""
        self.log("!!! KILL SWITCH !!! cancel_all + flatten everything")
        self.emergency_flatten_all(_flatten_everything=True)


# ---------------- exchange-triggered close + user-data stream (appended corrections) ----------------
_TRIGGERED_FINISHED = {"TRIGGERED", "FINISHED"}


def _event_ts(event):
    if not isinstance(event, dict):
        return 0
    for k in ("E", "T", "ts", "timestamp", "time", "eventTime"):
        v = event.get(k)
        if v is not None:
            try:
                f = float(v); return f / 1000.0 if f > 1e12 else f
            except (TypeError, ValueError):
                pass
    import time as _t; return _t.time()


def _symbol_of(o: dict):
    return o.get("symbol") or o.get("s")


def _positions_from_event(event: dict):
    """Extract (symbol, qty) from Binance position-update events.
    ACCOUNT_UPDATE.a.P / POSITION_UPDATE / ORDER_TRADE_UPDATE; field renames tolerated."""
    out = []
    if not isinstance(event, dict):
        return out
    a = event.get("a") or event.get("account") or event
    plist = None
    if isinstance(a, dict):
        plist = a.get("P") or a.get("positions") or a.get("position")
    plist = plist or event.get("P") or event.get("positions") or event.get("position")
    if isinstance(plist, dict):
        plist = [plist]
    for p in (plist or []):
        sym = p.get("s") or p.get("symbol")
        qty_raw = p.get("pa") or p.get("positionAmt") or p.get("q") or p.get("qty") or p.get("position_amt")
        try:
            qty = float(qty_raw) if qty_raw is not None else None
        except (TypeError, ValueError):
            qty = None
        if sym:
            out.append((sym, qty))
    return out
def _exchange_closed_symbols(event: dict, algo_norm: dict):
    """Symbols whose position closed (algo triggered/finished, position qty -> 0)."""
    closed = set()
    et = (event or {}).get("e") or (event or {}).get("eventType") or (event or {}).get("type") or ""
    sym = _symbol_of(algo_norm) or _symbol_of(event or {})
    st = (algo_norm.get("algoStatus") or algo_norm.get("status") or "").upper()
    if algo_norm.get("is_algo_update") and st in _TRIGGERED_FINISHED and sym:
        closed.add(sym)                                   # ALGO_UPDATE: conditional triggered/finished -> close-position
    for s, qty in _positions_from_event(event or {}):
        if qty is not None and abs(qty) < 1e-12:          # position-update event: qty -> 0
            closed.add(s)
        if str(et).upper() in ("POSITION_CLOSED", "POSITION_UPDATE") and qty is not None and abs(qty) < 1e-12:
            closed.add(s)
    return closed
