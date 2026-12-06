"""Paper (virtual) trading broker.

- Real/public Binance market data is delegated to a `BinanceBroker` (no API keys needed).
- Every trading/account operation is simulated IN MEMORY: no signed request is ever sent.
- The simulated state uses the exact shapes the real broker returns, so `ExecutionService`,
  `RiskManager`, `Runner`, skills, agent, frames and SQLite trade recording are unchanged.
- Stop/target hits are detected from the latest mark price via `update_price()` + `check_exits()`;
  the caller closes through `Runner._close()` so PnL/fees/streak/skill are recorded identically.
"""
from __future__ import annotations

import math
import os
import time
from typing import Optional

from fta.monitor import Position


def build_broker(cfg, persist_path=None):
    """Single broker factory: real Binance adapter, or virtual fills on the same live data.
    PaperBroker persist_path set -> persisted restart recovery (restore called by app/runner)."""
    from fta.binance import BinanceBroker
    real = BinanceBroker(cfg)
    if bool(getattr(cfg, "paper_trading", False)):
        b = PaperBroker(cfg, delegate=real)
        if persist_path:
            b.persist_path = persist_path
            try: b.restore(persist_path)
            except Exception as e:  # noqa: BLE001
                from fta.log import warn; warn(f"paper restore on startup: {e}")
        return b
    return real


class PaperBroker:
    """Drop-in Broker for virtual fills using live public market data."""

    def __init__(self, cfg, delegate=None):
        self.cfg = cfg
        if delegate is None:
            from fta.binance import BinanceBroker
            delegate = BinanceBroker(cfg)          # public data only; keys are irrelevant here
        self.delegate = delegate
        self.base = getattr(delegate, "base", "")
        self.ws_base = getattr(delegate, "ws_base", "")
        self.last_setup_error = ""
        self._seq = 0
        self._positions: dict[str, Position] = {}
        self._entry_meta: dict[str, dict] = {}
        self._algo: dict[str, dict] = {}
        self._orders: dict[str, dict] = {}
        self._prices: dict[str, float] = {}
        self.realized_pnl_usd = 0.0
        # ---- virtual accounting (paper): fees + realized + unrealized + equity + available + margin ----
        self.total_fees_usd = 0.0
        self.total_funding_usd = 0.0
        self.total_slippage_usd = 0.0
        self.last_trade_result = None
        self._taker_fee = float(getattr(cfg, "taker_fee", 0.0005) or 0.0)
        self._slippage_pct = float(getattr(cfg, "slippage_pct", 0.0003) or 0.0)
        self._starting_capital = float(getattr(cfg, "total_capital", 0.0) or 0.0)
        self.persist_path: Optional[str] = None
        self._persist_lock = __import__("threading").Lock()   # concurrency-safe atomic persistence
        self._persist_failed = False                          # last persist failed; NOT silently interpreted as success
        # no double counting: track closed trades already accounted
        self._closed_keys: set = set()
        self._funding_events: set = set()
        self.halted: bool = False
        self.restore_failed: bool = False
        self.restore_ok: bool = True
        self.restore_issues: list = []

    # ------------------------------------------------------------------ helpers
    def _id(self, tag: str) -> str:
        self._seq += 1
        return f"fta_{self._seq:012d}-{tag}"

    def _book_mid(self, symbol: str) -> float:
        try:
            bt = self.delegate.book_ticker(symbol)
            bid, ask = float(bt.get("bid") or 0), float(bt.get("ask") or 0)
            if bid > 0 and ask > 0:
                return (bid + ask) / 2
        except Exception as e:                              # noqa: BLE001
            from fta.log import debug
            debug(f"paper: book ticker unavailable: {e}")
        return 0.0

    def mark_price(self, symbol: str) -> float:
        return float(self._prices.get(symbol) or self._book_mid(symbol) or 0.0)

    def refresh_price(self, symbol: str) -> float:
        """Pull the latest mid from public book ticker and remember it."""
        self.update_price(symbol, self._book_mid(symbol))
        return self.mark_price(symbol)

    def update_price(self, symbol: str, price: float) -> None:
        try:
            p = float(price)
            if p > 0:
                self._prices[symbol] = p
        except (TypeError, ValueError) as e:
            from fta.log import debug
            debug(f"paper: ignoring invalid price {price!r}: {e}")

    def tag_position(self, symbol: str, skill_id=None, skill_version=None) -> None:
        pos = self._positions.get(symbol)
        if pos is None:
            return
        if skill_id:
            pos.skill_id = skill_id
        if skill_version:
            pos.skill_version = str(skill_version)

    def check_exits(self) -> list[tuple[Position, float, str]]:
        """Return (position, exit_price, reason) for simulated stop/target hits. Does not close."""
        out = []
        for sym, pos in list(self._positions.items()):
            price = self.mark_price(sym)
            if price <= 0:
                continue
            sgn = 1 if pos.side == "long" else -1
            hit_stop = price <= pos.stop if sgn > 0 else price >= pos.stop
            hit_tp = price >= pos.target if sgn > 0 else price <= pos.target
            if hit_stop:
                out.append((pos, price, "virtual_stop_loss"))
            elif hit_tp:
                out.append((pos, price, "virtual_take_profit"))
        return out

    # ------------------------------------------------------------------ public market data (delegated)
    def exchange_info(self):
        return self.delegate.exchange_info()

    def symbol_info(self, symbol: str):
        return self.delegate.symbol_info(symbol)

    def funding(self, symbol: str) -> dict:
        return self.delegate.funding(symbol)

    def book_ticker(self, symbol: str) -> dict:
        return self.delegate.book_ticker(symbol)

    def order_book_depth_usd(self, symbol: str, levels: int = 5) -> float:
        return self.delegate.order_book_depth_usd(symbol, levels=levels)

    def rest_klines(self, symbol: str, interval: str = "1m", start=None, end=None, limit: int = 1000, timeout=None):
        try:
            return self.delegate.rest_klines(symbol, interval=interval, start=start, end=end, limit=limit,
                                             timeout=timeout)
        except TypeError:                                  # older delegate without timeout support
            return self.delegate.rest_klines(symbol, interval=interval, start=start, end=end, limit=limit)

    # bracket data is simulated locally (never signed)
    def leverage_brackets(self, symbol: str) -> list:
        return []

    def max_leverage_at_notional(self, symbol: str, notional: float) -> int:
        return int(self.cfg.leverage)

    def maint_margin_rate_at_notional(self, symbol: str, notional: float) -> float:
        return float(self.cfg.maint_margin_rate)

    def symbol_info_for(self, symbol: str, planned_notional: Optional[float] = None):
        return self.symbol_info(symbol)

    def validate_symbol(self, symbol: str, planned_notional: Optional[float] = None) -> bool:
        info = self.symbol_info(symbol)
        return bool(info and info.tradable())

    # ------------------------------------------------------------------ setup/credentials (no-op)
    def set_margin_mode_and_leverage(self, symbol: str, leverage: int, margin_mode: str = "isolated") -> bool:
        self.last_setup_error = ""
        return True

    def set_isolated_leverage(self, symbol: str, leverage: int) -> bool:
        return self.set_margin_mode_and_leverage(symbol, leverage, "isolated")

    def set_position_mode_one_way(self) -> bool:
        return True

    def refresh_credentials(self) -> None:
        """Keep the public-data delegate aligned with the active environment."""
        from fta.binance import TESTNET_BASE, LIVE_BASE, WS_TESTNET, WS_LIVE
        d = self.delegate
        d.cfg = self.cfg
        d.base = TESTNET_BASE if self.cfg.testnet else LIVE_BASE
        d.ws_base = WS_TESTNET if self.cfg.testnet else WS_LIVE
        refresher = getattr(d, "refresh_credentials", None)
        if callable(refresher):
            refresher()
        self.base, self.ws_base = d.base, d.ws_base

    # ------------------------------------------------------------------ simulated trading
    def place_entry(self, symbol: str, side: str, qty: float, client_id: str, price=None) -> dict:
        if self.halted or self.restore_failed or self._persist_failed:
            return {}                                        # fail closed: never trade with unknown exposure
        if symbol in self._positions:
            return {}                                        # no silent overwrite of an existing open position
        qty = abs(float(qty))
        base_px = float(price) if price else self.mark_price(symbol)
        if base_px <= 0 or qty <= 0:
            return {}
        sgn = 1 if side == "long" else -1
        px = base_px * (1 + sgn * self._slippage_pct)        # adverse entry slippage applied to paper fill
        margin = px * qty / max(1.0, float(self.cfg.leverage))
        notional = px * qty
        fee_open = notional * self._taker_fee                # fee from actual simulated fill
        slippage_open = abs(px - base_px) * qty              # adverse entry slippage impact
        pos = Position(symbol=symbol, side=side, entry=px, stop=px, target=px, qty=qty,
                       margin=margin, opened_ts=time.time(),
                       initial_stop_distance=max(px * float(self.cfg.ui_stop_pct), 1e-9))
        pos.stop_path = []
        self._positions[symbol] = pos
        self._entry_meta[symbol] = {"entry_id": client_id, "margin": margin, "fee_open": fee_open,
                                    "slippage_open": slippage_open, "raw_entry": base_px, "raw_entry": base_px, "notional_open": notional, "entry": px, "qty": qty, "side": side}
        self._orders[client_id] = {"symbol": symbol, "clientOrderId": client_id, "orderId": client_id,
                                    "type": "MARKET", "status": "FILLED", "executedQty": qty}
        self.total_fees_usd += fee_open
        self._persist()
        return {"qty": qty, "order_id": client_id, "raw": {"status": "FILLED"}}

    def place_stop(self, symbol: str, side: str, stop_price: float, client_id: str) -> bool:
        pos = self._positions.get(symbol)
        if pos is not None:
            pos.stop = float(stop_price)
            pos.stop_path.append(float(stop_price))
            if pos.entry:
                pos.initial_stop_distance = abs(pos.entry - float(stop_price)) or pos.initial_stop_distance
        self._algo[client_id] = {"symbol": symbol, "algoId": client_id, "clientAlgoId": client_id,
                                 "algoStatus": "NEW", "type": "STOP_MARKET", "stopPrice": float(stop_price),
                                 "closePosition": True, "side": side}
        self._persist()                                   # protective stop restored on restart; _has_stop survives
        return True

    def place_take_profit(self, symbol: str, side: str, price: float, client_id: str) -> bool:
        pos = self._positions.get(symbol)
        if pos is not None:
            pos.target = float(price)
        self._algo[client_id] = {"symbol": symbol, "algoId": client_id, "clientAlgoId": client_id,
                                 "algoStatus": "NEW", "type": "TAKE_PROFIT_MARKET", "stopPrice": float(price),
                                 "closePosition": True, "side": side}
        self._persist()                                   # protective target restored on restart
        return True

    def replace_stop(self, symbol: str, side: str, stop_price: float, client_id: str) -> bool:
        for cid, o in list(self._algo.items()):
            if o.get("symbol") == symbol and o.get("type") == "STOP_MARKET":
                self._algo.pop(cid, None)
        return self.place_stop(symbol, side, stop_price, client_id or self._id("s"))

    def open_positions(self) -> list:
        out = []
        for sym, pos in self._positions.items():
            sgn = 1 if pos.side == "long" else -1
            out.append({"symbol": sym, "side": pos.side, "qty": sgn * pos.qty, "margin": pos.margin,
                        "entry": pos.entry, "has_stop": any(o.get("symbol") == sym and o.get("type") == "STOP_MARKET"
                                                            for o in self._algo.values()),
                        "mark_price": self.mark_price(sym)})
        return out

    def open_orders(self) -> list:
        return list(self._orders.values())

    def open_algo_orders(self, symbol: Optional[str] = None) -> list:
        return [o for o in self._algo.values() if symbol is None or o.get("symbol") == symbol]

    def historical_algo_orders(self, symbol: Optional[str] = None, **kw) -> list:
        return self.open_algo_orders(symbol)

    def reconciliation_snapshot(self, symbols=None) -> dict:
        syms = list(symbols or self._positions.keys())
        return {"positions": self.open_positions(), "open_orders": self.open_orders(),
                "open_algo_orders": [o for s in syms for o in self.open_algo_orders(s)]}

    def query_algo_order(self, algo_id=None, client_algo_id=None, symbol=None) -> dict:
        key = client_algo_id or algo_id
        o = self._algo.get(key)
        if not o:
            for cand in self._algo.values():
                if cand.get("algoId") == key or cand.get("clientAlgoId") == key:
                    o = cand; break
        return {"ok": bool(o), "raw": o or {}, "status": o.get("algoStatus", "") if o else ""}

    def cancel_order(self, symbol: str, client_id: str) -> bool:
        out = self._orders.pop(client_id, None) is not None; self._persist(); return out

    def cancel_algo_order(self, symbol: str, algo_id=None, client_algo_id=None) -> bool:
        key = client_algo_id or algo_id
        out = self._algo.pop(key, None) is not None; self._persist(); return out

    def cancel_own_orders(self, symbol: str, prefix: Optional[str] = None) -> None:
        for cid, o in list(self._orders.items()):
            if o.get("symbol") == symbol and str(cid).startswith("fta_"):
                self._orders.pop(cid, None)
        self._persist()

    def cancel_own_algo_orders(self, symbol: str, prefix: Optional[str] = None) -> None:
        for cid, o in list(self._algo.items()):
            if o.get("symbol") == symbol and str(cid).startswith("fta_"):
                self._algo.pop(cid, None)
        self._persist()

    def cancel_all_algo_orders(self, symbol: str) -> None:
        for cid, o in list(self._algo.items()):
            if o.get("symbol") == symbol:
                self._algo.pop(cid, None)
        self._persist()

    def cancel_all_orders(self, symbol: str) -> None:
        for cid, o in list(self._orders.items()):
            if o.get("symbol") == symbol:
                self._orders.pop(cid, None)
        self.cancel_all_algo_orders(symbol)

    def flatten(self, symbol: str, exit_price: Optional[float] = None) -> None:
        pos = self._positions.pop(symbol, None)
        meta = self._entry_meta.pop(symbol, None)
        self.cancel_all_orders(symbol)
        result = None
        if pos is not None and meta is not None:
            self._account_close(symbol, pos, meta, exit_price)
            result = self.last_trade_result
        self._persist()
        return result

    def _account_close(self, symbol: str, pos, meta, exit_price: Optional[float]) -> None:
        """Virtual close accounting via shared `fta.accounting.compute_close`; no double count."""
        key = (symbol, int(getattr(pos, "opened_ts", 0) * 1000))
        if key in self._closed_keys:                     # repeated executions cannot double-count
            return
        from fta.accounting import compute_close
        raw_px = float(exit_price if exit_price is not None else self.mark_price(symbol) or pos.entry)
        funding_usd = float(meta.get("funding_usd", 0.0) or 0.0)
        r = compute_close(float(pos.entry), raw_px, float(pos.qty), pos.side, taker_fee=self._taker_fee,
                          slippage_pct=self._slippage_pct, funding_usd=funding_usd, fee_open_usd=float(meta.get("fee_open", 0.0) or 0.0),
                          apply_slippage=True, slippage_open_usd=float(meta.get("slippage_open", 0.0) or 0.0))
        # total_fees counts open+close once; realized += pnl_net once; slippage tracked separately (not double counted)
        self.total_fees_usd += r.fee_close_usd
        self.total_funding_usd += funding_usd
        self.total_slippage_usd += r.slippage_usd
        self.realized_pnl_usd += r.pnl_net                    # pnl_net = gross - fee_open - fee_close - funding (once)
        self._closed_keys.add(key)
        self.last_trade_result = r

    def accounting(self) -> dict:
        cash = self._starting_capital + self.realized_pnl_usd
        margin_used = sum(float(p.margin) for p in self._positions.values())
        unrealized = self.unrealized_pnl()
        equity = cash + unrealized
        available = equity - margin_used
        return {"starting_capital_usd": self._starting_capital, "cash_usd": cash,
                "margin_used_usd": margin_used, "available_usd": available,
                "equity_usd": equity, "realized_pnl_usd": self.realized_pnl_usd,
                "unrealized_pnl_usd": unrealized, "total_fees_usd": self.total_fees_usd,
                "total_funding_usd": self.total_funding_usd, "total_slippage_usd": self.total_slippage_usd,
                "open_positions": len(self._positions)}

    def unrealized_pnl(self) -> float:
        total = 0.0
        for sym, p in self._positions.items():
            sgn = 1 if p.side == "long" else -1
            total += (self.mark_price(sym) - p.entry) * sgn * p.qty
        return total

    def process_funding_event(self, symbol: str, event_id: str, funding_rate: float, funding_time_ms: int,
                              mark_price: Optional[float] = None) -> float:
        """Apply one exchange funding event to an open position. Idempotent by event_id (restart-safe); no duplicate;
        only when reliable rate + price + notional; signed; positions opened after the event are excluded; no fabricated funding."""
        if event_id in self._funding_events:
            return 0.0                                       # already applied -> no duplicate accrual
        pos = self._positions.get(symbol)
        if pos is None:
            return 0.0
        if not (isinstance(funding_rate, (int, float)) and math.isfinite(funding_rate)):
            return 0.0
        ft_s = float(funding_time_ms) / 1000.0
        if float(getattr(pos, "opened_ts", 0.0)) > ft_s:
            return 0.0                                       # position opened after funding event
        px = float(mark_price if mark_price is not None else self.mark_price(symbol) or pos.entry)
        if not (math.isfinite(px) and px > 0):
            return 0.0
        sgn = 1 if pos.side == "long" else -1
        notional = px * pos.qty
        # funding cost to us: positive funding -> longs pay; negative -> longs receive; short mirror
        funding_usd = -notional * float(funding_rate) * sgn
        if not math.isfinite(funding_usd):
            return 0.0
        meta = self._entry_meta.setdefault(symbol, {})
        meta["funding_usd"] = float(meta.get("funding_usd", 0.0) or 0.0) + funding_usd
        self._funding_events.add(str(event_id))
        self._persist()
        return funding_usd

    def accrue_funding(self, symbol: str, funding_rate: float, elapsed_s: float, interval_s: float = 28800.0, mark_price: Optional[float] = None) -> float:
        """Accrue funding only when reliable rate + interval + price are known; signed; no fabricated funding."""
        pos = self._positions.get(symbol)
        if pos is None or not (isinstance(funding_rate, (int, float)) and math.isfinite(funding_rate)) or interval_s <= 0 or elapsed_s <= 0:
            return 0.0
        px = float(mark_price if mark_price is not None else self.mark_price(symbol) or pos.entry)
        sgn = 1 if pos.side == "long" else -1
        notional = px * pos.qty
        # funding cost to position (positive funding -> longs pay); accrued fractionally over elapsed time
        funding_usd = notional * float(funding_rate) * sgn * (elapsed_s / interval_s) * -1.0
        if not math.isfinite(funding_usd):
            return 0.0
        meta = self._entry_meta.setdefault(symbol, {})
        meta["funding_usd"] = float(meta.get("funding_usd", 0.0) or 0.0) + funding_usd
        return funding_usd

    def _persist(self) -> None:
        if not self.persist_path:
            return
        with self._persist_lock:                             # concurrency-safe; no interleaved partial writes
            try:
                import json
                data = {"realized_pnl_usd": self.realized_pnl_usd, "total_fees_usd": self.total_fees_usd,
                        "total_funding_usd": self.total_funding_usd, "total_slippage_usd": self.total_slippage_usd,
                        "positions": {sym: dict(p.__dict__) for sym, p in self._positions.items()},
                        "entry_meta": self._entry_meta, "orders": self._orders, "algo": self._algo,
                        "prices": self._prices, "seq": self._seq, "closed_keys": sorted([list(k) for k in self._closed_keys]), "funding_events": sorted(self._funding_events)}
                os.makedirs(os.path.dirname(os.path.abspath(self.persist_path)) or ".", exist_ok=True)
                tmp = self.persist_path + ".tmp"
                with open(tmp, "w", encoding="utf-8") as f:
                    json.dump(data, f, default=str); f.flush(); os.fsync(f.fileno())
                os.replace(tmp, self.persist_path)           # atomic rename; never partial
                self._persist_failed = False
            except Exception as e:                               # noqa: BLE001
                # NOT silently interpreted as successful persistence; in-memory still works; restart would need re-verify
                self._persist_failed = True
                from fta.log import warn; warn(f"paper persist failed; NOT reported successful: {e}")
                try:
                    if os.path.exists(self.persist_path + ".tmp"): os.remove(self.persist_path + ".tmp")
                except Exception: pass

    def restore(self, persist_path: Optional[str] = None) -> dict:
        """Restart recovery; FAIL CLOSED on corrupted critical state. Returns RestoreResult dict.

        HALT (halted=True, ok=False): invalid JSON/serialization; truncated; invalid/missing CRITICAL account
        (realized_pnl_usd/total_fees/total_funding/total_slippage not finite); corrupted/missing open-position
        records (bad side/qty/entry/stop/target/margin); inconsistent quantities; duplicate position ids;
        invalid protective-order state; inconsistent realized pnl; conflicting persisted state.
        Never silently resets virtual equity; never discards an open position; never resumes with unknown exposure.
        Missing file -> safe fresh start (no prior account; nothing silently reset; equity=starting).
        Missing OPTIONAL fields (e.g. stop_path/stop_at_breakeven/skill_id/skill_version/is_filled; empty orders/algo;
        empty closed_keys/funding_events; missing optional `regime`; absent optional `prices`) -> recover safely.
        """
        path = persist_path or self.persist_path
        if not path or not os.path.exists(path):
            return {"ok": True, "halted": False, "fresh_start": True, "restored_optional": [], "issues": []}
        import json
        issues = []; restored_optional = []
        self.restore_issues = []
        try:
            raw = open(path, encoding="utf-8").read()
            data = json.loads(raw)
            if not isinstance(data, dict):
                raise ValueError("persisted root is not a JSON object")
        except Exception as e:                               # truncated / invalid JSON / serialization
            return self._restore_halt(f"invalid JSON / serialization / truncated persisted state: {e}", issues)
        try:
            # ---- CRITICAL accounting fields (never silently reset) ----
            realized = _finite_num(data, "realized_pnl_usd", default=None, critical=True)
            total_fees = _finite_num(data, "total_fees_usd", default=None, critical=True)
            total_funding = _finite_num(data, "total_funding_usd", default=None, critical=True)
            total_slippage = _finite_num(data, "total_slippage_usd", default=None, critical=True)
            # ---- positions (critical; never silently discard) ----
            raw_positions = data.get("positions", {})
            if raw_positions is None: raw_positions = {}
            if not isinstance(raw_positions, dict):
                return self._restore_halt("positions is not a mapping; corrupted open-position state", issues)
            seen_ids = set(); new_positions = {}
            for sym, pd in raw_positions.items():
                if not isinstance(pd, dict):
                    return self._restore_halt(f"corrupted open-position record for {sym}", issues)
                psym = pd.get("symbol", sym)
                if psym in seen_ids or sym in seen_ids:
                    return self._restore_halt(f"duplicate position identifier {psym}", issues)
                seen_ids.add(psym); seen_ids.add(sym)
                side = pd.get("side")
                if side not in ("long", "short"):
                    return self._restore_halt(f"invalid protective position side {side!r} for {sym}", issues)
                qty = _req_finite(pd, "qty", sym); entry = _req_finite(pd, "entry", sym); stop = _req_finite(pd, "stop", sym)
                target = _req_finite(pd, "target", sym); margin = _finite_or_zero(pd, "margin")
                if qty <= 0 or entry <= 0 or margin < 0:
                    return self._restore_halt(f"inconsistent quantities for {sym} (qty/entry/margin)", issues)
                # invalid protective-order state: stop/target on wrong side of entry for a long/short is unknown exposure
                if (side == "long" and stop > entry) or (side == "short" and stop < entry):
                    return self._restore_halt(f"invalid protective stop side for {sym}", issues)
                pos = Position(symbol=psym, side=side, entry=entry, stop=stop, target=target, qty=qty, margin=margin,
                               opened_ts=_finite_or_zero(pd, "opened_ts"), initial_stop_distance=_finite_or_zero(pd, "initial_stop_distance"))
                pos.stop_path = list(pd.get("stop_path", [])) if isinstance(pd.get("stop_path", []), list) else []   # optional
                pos.stop_at_breakeven = bool(pd.get("stop_at_breakeven", False))
                pos.skill_id = pd.get("skill_id"); pos.skill_version = pd.get("skill_version", "0.1.0")
                new_positions[psym] = pos
                if any(k in pd for k in ("stop_path","stop_at_breakeven","skill_id","skill_version")): restored_optional.append(sym + ".attrs")
            # ---- protective orders (_algo) critical consistency; missing empty OK ----
            algo = data.get("algo", {}) or {}; orders = data.get("orders", {}) or {}
            if not isinstance(algo, dict) or not isinstance(orders, dict):
                return self._restore_halt("invalid protective-order / order persisted state", issues)
            # validate protective stops reference known positions or are bot-owned closePosition; invalid -> halt
            for cid, o in algo.items():
                if not isinstance(o, dict):
                    return self._restore_halt(f"invalid protective-order record {cid}", issues)
                st = str(o.get("algoStatus", "")).upper()
                if st in ("CANCELED","CANCELLED","EXPIRED","FILLED","REJECTED"): continue   # not protective
                sym = o.get("symbol")
                if sym is not None and sym not in new_positions and not o.get("closePosition"):
                    issues.append(f"protective order {cid} references unknown position {sym}")
            if issues:
                return self._restore_halt("invalid protective-order state; unknown exposure", issues)
            # ---- closed keys / funding events (critical for no-double; empty OK; invalid -> halt) ----
            try:
                closed_keys = {tuple(k) for k in data.get("closed_keys", [])}
                funding_events = {str(x) for x in data.get("funding_events", [])}
            except Exception as e:
                return self._restore_halt(f"corrupted closed_keys/funding_events: {e}", issues)
            # ---- inconsistent realized pnl vs persisted equity hint, if provided ----
            if "equity_usd" in data and isinstance(data.get("equity_usd"), (int,float)) and math.isfinite(float(data["equity_usd"])):
                implied = self._starting_capital + realized
                if abs(float(data["equity_usd"]) - implied) > 1e-6 and not new_positions:
                    return self._restore_halt("inconsistent realized pnl vs persisted equity; refusing silent reset", issues)
            # ---- commit (no silent reset) ----
            self.realized_pnl_usd = float(realized); self.total_fees_usd = float(total_fees)
            self.total_funding_usd = float(total_funding); self.total_slippage_usd = float(total_slippage)
            self._entry_meta = data.get("entry_meta", {}) if isinstance(data.get("entry_meta", {}), dict) else {}
            self._orders = orders; self._algo = algo
            self._prices = data.get("prices", {}) if isinstance(data.get("prices", {}), dict) else {}   # optional
            if self._prices: restored_optional.append("prices")
            self._seq = int(data.get("seq", 0) or 0); self._closed_keys = closed_keys; self._funding_events = funding_events
            self._positions = new_positions; self.halted = False; self.restore_failed = False; self._persist_failed = False
            self.restore_issues = list(issues); self.restore_ok = True
            if not restored_optional and (self._orders or self._algo): restored_optional.append("orders")
            return {"ok": True, "halted": False, "restored_optional": restored_optional, "issues": list(issues),
                    "positions": len(new_positions), "equity_usd": self.accounting()["equity_usd"]}
        except _RestoreHalt as h:
            return self._restore_halt(str(h), issues)
        except Exception as e:                               # any unexpected inconsistency -> fail closed
            return self._restore_halt(f"restore failed (unknown exposure): {type(e).__name__}: {e}", issues)

    def _restore_halt(self, reason: str, issues=None) -> dict:
        from fta.log import error
        msg = f"paper restore FAILED CLOSED; HALT paper execution: {reason}"
        error(msg); self.halted = True; self.restore_failed = True; self.restore_ok = False
        self.restore_issues = (issues or []) + [reason]
        # do NOT silently reset equity or discard positions
        return {"ok": False, "halted": True, "reason": reason, "issues": self.restore_issues}

    def balances(self) -> dict:
        return {"USDT": round(self._starting_capital + self.realized_pnl_usd, 8)}

    def on_position_closed(self, symbol: str) -> None:
        self.cancel_own_orders(symbol); self._persist()


class _RestoreHalt(Exception):
    pass


def _finite_num(d: dict, key: str, default=None, critical: bool = False):
    if key not in d:
        if critical:
            raise _RestoreHalt(f"missing critical field {key}; never silently reset equity")
        return default if default is not None else 0.0
    v = d.get(key)
    if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(float(v)):
        raise _RestoreHalt(f"invalid {key}: {v!r}")
    return float(v)


def _req_finite(pd: dict, key: str, sym: str) -> float:
    if key not in pd or isinstance(pd.get(key), bool) or not isinstance(pd.get(key), (int, float)) or not math.isfinite(float(pd[key])):
        raise _RestoreHalt(f"inconsistent/corrupted {key} for open position {sym}")
    return float(pd[key])


def _finite_or_zero(pd: dict, key: str) -> float:
    v = pd.get(key, 0.0)
    if v is None: return 0.0
    if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(float(v)):
        raise _RestoreHalt(f"invalid {key}: {v!r}")
    return float(v)
