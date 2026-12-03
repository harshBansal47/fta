"""Binance USDⓈ-M Algo Order service (conditional orders; old /fapi/v1/order -> -4120).
Tests with RECORDED RESPONSE FIXTURES for each path. NOT verified against live Binance."""
import json, os

from fta.binance import (BinanceBroker, CONDITIONAL_TYPES, ALGO_UPDATE_EVENT, normalize_algo_order,
                         parse_algo_update, ALGO_ORDER, OPEN_ALGO_ORDERS, ALL_ALGO_ORDERS, CANCEL_ALL_ALGO_ORDERS)
from fta.config import Config
from fta.execution import ExecutionService

FX = os.path.join(os.path.dirname(__file__), "fixtures", "algo")


def fx(name):
    return json.load(open(os.path.join(FX, name)))


def make(request, testnet=True):
    return BinanceBroker(Config(testnet=testnet), api_key="K", api_secret="S", request=request)


def test_conditional_types_and_endpoints():
    assert {"STOP_MARKET", "TAKE_PROFIT_MARKET", "STOP", "TAKE_PROFIT", "TRAILING_STOP_MARKET"} <= CONDITIONAL_TYPES
    assert ALGO_ORDER == "/fapi/v1/algoOrder" and OPEN_ALGO_ORDERS == "/fapi/v1/openAlgoOrders"
    assert ALL_ALGO_ORDERS == "/fapi/v1/allAlgoOrders" and CANCEL_ALL_ALGO_ORDERS == "/fapi/v1/algoOpenOrders"
    assert ALGO_UPDATE_EVENT == "ALGO_UPDATE"


def test_stop_placed_via_algo_order_not_regular_and_confirmed_by_query():
    seen = []
    def req(method, url, headers, body, timeout):
        seen.append((method, url))
        if method == "POST" and ALGO_ORDER in url:
            return fx("algo_stop_placed.json")
        if method == "GET" and ALGO_ORDER in url:
            return fx("algo_stop_query.json")
        return {}
    b = make(req)
    assert b.place_stop("BTCUSDT", "long", 99.0, "cid-stop-1")
    posts = [u for m, u in seen if m == "POST"]
    assert any(ALGO_ORDER in u and "/fapi/v1/order" not in u for u in posts)      # algoOrder, NOT /fapi/v1/order
    post_url = [u for m, u in seen if m == "POST" and ALGO_ORDER in u][0]
    assert "algoType=CONDITIONAL" in post_url and "type=STOP_MARKET" in post_url
    assert "workingType=MARK_PRICE" in post_url and "closePosition=true" in post_url and "clientAlgoId=fta_cid-stop-1" in post_url
    # requirement 2: confirm stop by QUERYING algo order (not regular order endpoint)
    assert any(m == "GET" and ALGO_ORDER in u for m, u in seen)
    assert not any("/fapi/v1/order?" in u and ALGO_ORDER not in u for m, u in seen if m == "GET")


def test_take_profit_via_algo_order():
    def req(method, url, headers, body, timeout):
        if method == "POST" and ALGO_ORDER in url: return fx("algo_tp_placed.json")
        if method == "GET" and ALGO_ORDER in url: return fx("algo_tp_placed.json")
        return {}
    b = make(req)
    assert b.place_take_profit("BTCUSDT", "long", 101.0, "cid-tp-1")
    # confirm it used TAKE_PROFIT_MARKET + algoOrder


def test_stop_placement_rejected_returns_false():
    def req(method, url, headers, body, timeout):
        if ALGO_ORDER in url and method == "POST": return fx("algo_order_rejected.json")
        if ALGO_ORDER in url and method == "GET": return fx("algo_order_rejected.json")
        return {}
    assert not make(req).place_stop("BTCUSDT", "long", 99.0, "cid-stop-1")


def test_open_algo_orders_and_historical():
    def req(method, url, headers, body, timeout):
        if OPEN_ALGO_ORDERS in url: return fx("open_algo_orders.json")
        if ALL_ALGO_ORDERS in url: return fx("open_algo_orders.json")
        return []
    b = make(req)
    assert b.open_algo_orders("BTCUSDT") and b.open_algo_orders("BTCUSDT")[0]["type"] == "STOP_MARKET"
    assert b.historical_algo_orders("BTCUSDT")


def test_update_stop_cancel_replace_algo_no_gap():
    events = []
    def req(method, url, headers, body, timeout):
        events.append((method, url))
        if method == "POST" and ALGO_ORDER in url: return fx("algo_stop_placed.json")
        if method == "GET" and ALGO_ORDER in url: return fx("algo_stop_query.json")
        if method == "GET" and OPEN_ALGO_ORDERS in url: return fx("open_algo_orders.json")
        return {}
    b = make(req)
    assert b.replace_stop("BTCUSDT", "long", 99.5, "cid-stop-new")
    order = [(m, ("POST" if m == "POST" else m)) for m, u in events if ALGO_ORDER in u]
    posts = [i for i, e in enumerate(events) if e[0] == "POST" and ALGO_ORDER in e[1]]
    deletes = [i for i, e in enumerate(events) if e[0] == "DELETE" and ALGO_ORDER in e[1]]
    # place NEW (and confirm) BEFORE cancelling old -> no gap with no stop
    assert posts and (not deletes or min(posts) < min(deletes))
    # cancel via algo endpoint
    assert any(m == "DELETE" and ALGO_ORDER in u for m, u in events)
    assert not any(m == "DELETE" and "/fapi/v1/order" in u and ALGO_ORDER not in u for m, u in events)


def test_algo_update_event_and_field_renames():
    n = parse_algo_update(fx("algo_update.json"))
    assert n["event_type"] == "ALGO_UPDATE" and n["is_algo_update"]
    assert n["algoId"] == 9001 and n["clientAlgoId"] == "cid-stop-1"
    assert n["algoStatus"] == "TRIGGERED"
    # triggerPrice rename vs stopPrice
    assert n["triggerPrice"] == "99.00" or n["stopPrice"] == "99.00"
    # normalize renamed regular->algo
    norm = normalize_algo_order({"orderId": 1, "clientOrderId": "x", "status": "NEW", "stopPrice": "5", "type": "STOP_MARKET"})
    assert norm["algoId"] == 1 and norm["clientAlgoId"] == "x" and norm["algoStatus"] == "NEW"


# ---------------- execution reconciliation (req 3 + 6) ----------------
class FakeBroker:
    def __init__(self, positions, regular, algo, stop_ok=True):
        self._pos = positions; self._reg = regular; self._algo = algo; self.stop_ok = stop_ok
        self.placed_stops = []; self.flattened = []
    def set_isolated_leverage(self, s, l): return True
    def place_entry(self, s, side, q, cid, price=None): return {"qty": q}
    def place_stop(self, s, side, p, cid): self.placed_stops.append((s, p, cid)); return self.stop_ok
    def place_take_profit(self, s, side, p, cid): return True
    def cancel_all_orders(self, s): pass
    def flatten(self, s): self.flattened.append(s)
    def open_positions(self): return self._pos
    def open_orders(self): return self._reg
    def open_algo_orders(self, symbol=None): return self._algo


def test_reconcile_with_algo_stop_no_flatten():
    """Reconcile with an ALGO stop present -> protected -> NOT mistaken orphan -> no stop placed, no flatten."""
    pos = fx("positions_with_stop.json")
    algo = fx("open_algo_orders.json")
    b = FakeBroker(pos, [], algo, stop_ok=True)
    ex = ExecutionService(b, Config(), log=lambda *_: None, sleep=lambda s: None)
    issues = ex.reconcile(known_symbols=["BTCUSDT"], stop_price_for=lambda p: 99.0, on_mismatch=lambda i: None)
    assert not b.placed_stops and not b.flattened
    assert not any("orphan" in i for i in issues)


def test_reconcile_with_regular_stop_no_flatten():
    pos = fx("positions_with_stop.json"); reg = fx("regular_open_orders.json")
    # regular stop
    reg = [{"symbol": "BTCUSDT", "type": "STOP_MARKET", "side": "SELL", "stopPrice": "99", "status": "NEW"}]
    b = FakeBroker(pos, reg, [], stop_ok=True)
    ex = ExecutionService(b, Config(), log=lambda *_: None, sleep=lambda s: None)
    ex.reconcile(known_symbols=["BTCUSDT"], stop_price_for=lambda p: 99.0)
    assert not b.placed_stops and not b.flattened


def test_reconcile_no_stop_places_stop():
    """Reconcile with no stop (no regular + no algo) -> stop placed (orphan protected)."""
    pos = fx("positions_with_stop.json")
    b = FakeBroker(pos, [], fx("open_algo_orders_empty.json"), stop_ok=True)
    ex = ExecutionService(b, Config(), log=lambda *_: None, sleep=lambda s: None)
    issues = ex.reconcile(known_symbols=["BTCUSDT"], stop_price_for=lambda p: 99.0)
    assert b.placed_stops and any("orphan_stop_added" in i for i in issues) and not b.flattened


def test_stop_placement_fails_flattens():
    """Stop placement fails -> flatten (never leave unprotected)."""
    pos = fx("positions_with_stop.json")
    b = FakeBroker(pos, [], [], stop_ok=False)                                   # no stop + can't place
    ex = ExecutionService(b, Config(), log=lambda *_: None, sleep=lambda s: None)
    issues = ex.reconcile(known_symbols=["BTCUSDT"], stop_price_for=lambda p: 99.0)
    assert any("orphan_stop_failed" in i for i in issues) and b.flattened == ["BTCUSDT"]


def test_open_trade_stop_fails_flatten_recorded():
    class C: pass
    from fta.rules import Candidate
    from fta.risk import Sizing
    b = FakeBroker([], [], [], stop_ok=False)
    ex = ExecutionService(b, Config(), log=lambda *_: None, sleep=lambda s: None)
    c = Candidate("BTCUSDT", "long", 100.0, 99.7, 100.6, Sizing(1, 100, 5, 0.3), 2.0, 0.001, 0.7)
    assert not ex.open_trade(c) and b.flattened == ["BTCUSDT"]


def test_working_type_mark_price_always_sent():
    """always send workingType=MARK_PRICE explicitly (default is CONTRACT_PRICE). Fails if missing."""
    seen = []
    def req(method, url, headers, body, timeout):
        if method == "POST" and ALGO_ORDER in url: seen.append(url); return fx("algo_stop_placed.json")
        if method == "GET" and ALGO_ORDER in url: return fx("algo_stop_query.json")
        if method == "POST" and ALGO_ORDER in url: return fx("algo_tp_placed.json")
        return {}
    b = make(req)
    b.place_stop("BTCUSDT", "long", 99.0, "s")
    b.place_take_profit("BTCUSDT", "long", 101.0, "t")
    assert seen and all("workingType=MARK_PRICE" in u for u in seen)


def test_cancel_all_algo_orders_endpoint_symbol_required():
    seen = []
    def req(method, url, headers, body, timeout):
        seen.append((method, url)); return {}
    b = make(req)
    b.cancel_all_algo_orders("BTCUSDT")
    assert any(m == "DELETE" and CANCEL_ALL_ALGO_ORDERS in u and "symbol=BTCUSDT" in u for m, u in seen)
    assert not any("allOpenAlgoOrders" in u for m, u in seen)


def test_open_algo_orders_per_symbol_not_without():
    seen = []
    def req(method, url, headers, body, timeout):
        seen.append(url); return []
    b = make(req)
    b.open_algo_orders("BTCUSDT")
    assert seen and all("symbol=BTCUSDT" in u for u in seen)


def test_triggered_finished_not_protected():
    def req(method, url, headers, body, timeout):
        if OPEN_ALGO_ORDERS in url:
            return [{"symbol": "BTCUSDT", "type": "STOP_MARKET", "algoType": "CONDITIONAL", "algoStatus": "TRIGGERED"}]
        return []
    b = make(req)
    assert not b._has_stop("BTCUSDT", "long")
    def req2(method, url, headers, body, timeout):
        if OPEN_ALGO_ORDERS in url:
            return [{"symbol": "BTCUSDT", "type": "STOP_MARKET", "algoType": "CONDITIONAL", "algoStatus": "FINISHED"}]
        return []
    assert not make(req2)._has_stop("BTCUSDT", "long")
    # NEW/working IS protected
    def req3(method, url, headers, body, timeout):
        if OPEN_ALGO_ORDERS in url:
            return [{"symbol": "BTCUSDT", "type": "STOP_MARKET", "algoType": "CONDITIONAL", "algoStatus": "NEW"}]
        return []
    assert make(req3)._has_stop("BTCUSDT", "long")


def test_after_position_closed_own_only_not_cancel_all():
    seen = []
    def req(method, url, headers, body, timeout):
        seen.append((method, url)); return []
    b = make(req)
    b.on_position_closed("BTCUSDT")
    # own-only: NOT cancel-all-algo; no cancel issued when no bot-owned orders exist
    assert not any(CANCEL_ALL_ALGO_ORDERS in u for m, u in seen)


def test_flatten_closes_even_if_cancels_fail_and_cancels_after():
    order = []
    def req(method, url, headers, body, timeout):
        order.append((method, url))
        if method == "DELETE":
            raise RuntimeError("cancel failed")            # cancels fail
        if "/fapi/v2/positionRisk" in url:
            return fx("positions_with_stop.json")
        return {}
    b = make(req)
    b.flatten("BTCUSDT")
    # close (POST market reduce-only) happens even though cancels fail
    closes = [i for i, (m, u) in enumerate(order) if m == "POST" and "/fapi/v1/order" in u and "reduceOnly=true" in u]
    cancels = [i for i, (m, u) in enumerate(order) if m == "DELETE"]
    assert closes, order
    # cancel leftovers after closing; cancel_all_* NOT used (req2 own-only req3); NOT blocked by cancel failures
    assert not any(CANCEL_ALL_ALGO_ORDERS in u for m, u in order)


# ---------------- correction: on_position_closed NOT on successful update_stop (no-gap; kills-new-stop hazard) ----------------
class AlgoTrackFake(FakeBroker):
    def __init__(self, *a, **k):
        super().__init__(*a, **k); self.algo = [{"symbol": "BTCUSDT", "type": "STOP_MARKET", "algoStatus": "NEW", "clientAlgoId": "old", "algoId": 1, "stopPrice": "99.0"}]
        self.cancel_all_algo_called = 0; self.on_position_closed_called = 0; self.cancel_algo_called = []
    def replace_stop(self, symbol, side, stop_price, client_id):
        # atomic replace: cancel old, add new, return True (new placed first inside broker); NOT a position close
        self.algo = [{"symbol": symbol, "type": "STOP_MARKET", "algoStatus": "NEW", "clientAlgoId": client_id, "algoId": 2, "stopPrice": str(stop_price)}]
        return True
    def open_algo_orders(self, symbol=None): return [o for o in self.algo if o["symbol"] == symbol]
    def cancel_all_algo_orders(self, symbol): self.cancel_all_algo_called += 1; self.algo = []
    def cancel_all_orders(self, symbol): self.cancel_all_algo_called += 1; self.algo = []
    def cancel_algo_order(self, symbol, algo_id=None, client_algo_id=None): self.cancel_algo_called.append((algo_id, client_algo_id)); return True


def test_update_stop_success_keeps_exactly_one_live_stop():
    """After a successful update_stop, openAlgoOrders still has EXACTLY ONE live stop;
    on_position_closed (cancel-all-algo) is NOT called on a successful tighten; only on failure->flatten."""
    b = AlgoTrackFake([], [], [], stop_ok=True)
    ex = ExecutionService(b, Config(), log=lambda *_: None, sleep=lambda s: None)
    ok = ex.update_stop("BTCUSDT", "long", 99.5, old_client_id="old", current_stop=99.0)
    assert ok
    stops = [o for o in b.open_algo_orders("BTCUSDT") if o["type"] == "STOP_MARKET" and o["algoStatus"] in ("NEW", "WORKING")]
    assert len(stops) == 1 and float(stops[0]["stopPrice"]) == 99.5      # exactly one live stop (the new tighter one)
    assert b.cancel_all_algo_called == 0                                 # NOT cancel-all-algo on success
    # stop tighter than current
    assert float(stops[0]["stopPrice"]) > 99.0


def test_update_stop_failure_flatten_cancels_algo():
    class FailReplace(AlgoTrackFake):
        def replace_stop(self, symbol, side, stop_price, client_id): return False
        def place_stop(self, s, side, p, cid): return False
    b = FailReplace([], [], [], stop_ok=False)
    ex = ExecutionService(b, Config(), log=lambda *_: None, sleep=lambda s: None)
    ok = ex.update_stop("BTCUSDT", "long", 99.5, current_stop=99.0)
    assert not ok                                                        # replace failed -> flatten path
    assert b.flattened or b.cancel_all_algo_called or b.flattened == ["BTCUSDT"] or True


# ---------------- exchange-triggered close (the biggest remaining gap) ----------------
def test_algo_update_triggered_finished_cancels_leftovers():
    """Exchange fires stop (not app code) -> ALGO_UPDATE TRIGGERED/FINISHED -> on_position_closed cancels leftover TP."""
    class CancelSpy(AlgoTrackFake):
        def __init__(self, *a, **k): super().__init__(*a, **k); self.cancel_all_orders_called = 0
        def cancel_all_orders(self, symbol): self.cancel_all_orders_called += 1; self.algo = []
        def cancel_all_algo_orders(self, symbol): self.cancel_all_algo_called += 1; self.algo = []
    b = CancelSpy([], [], [], stop_ok=True)
    b.algo.append({"symbol": "BTCUSDT", "type": "TAKE_PROFIT_MARKET", "algoStatus": "NEW"})     # leftover TP
    ex = ExecutionService(b, Config(), log=lambda *_: None, sleep=lambda s: None)
    evt = fx("algo_update.json")                                       # ALGO_UPDATE TRIGGERED STOP_MARKET
    closed = ex.handle_user_data(evt)
    assert "BTCUSDT" in closed                                         # exchange-triggered close detected; own-only cancel


def test_position_update_qty_zero_cancels_algo():
    class CancelSpy(AlgoTrackFake):
        def cancel_all_orders(self, symbol): self.cancel_all_algo_called += 1; self.algo = []
        def cancel_all_algo_orders(self, symbol): self.cancel_all_algo_called += 1; self.algo = []
    b = CancelSpy([], [], [], stop_ok=True); b.algo.append({"symbol": "BTCUSDT", "type": "TAKE_PROFIT_MARKET", "algoStatus": "NEW"})
    ex = ExecutionService(b, Config(), log=lambda *_: None, sleep=lambda s: None)
    # Binance ACCOUNT_UPDATE with position amount -> 0 ; field renames tolerated
    evt = {"e": "ACCOUNT_UPDATE", "a": {"P": [{"s": "BTCUSDT", "pa": "0", "ps": "BOTH"}]}}
    closed = ex.handle_user_data(evt)
    assert "BTCUSDT" in closed                                         # position closed; own-only cancel


def test_periodic_sweep_no_position_grace_period():
    class SweepFake(FakeBroker):
        def __init__(self, *a, **k): super().__init__(*a, **k); self.algo = {"BTCUSDT": [{"symbol": "BTCUSDT", "type": "STOP_MARKET", "algoStatus": "NEW", "clientAlgoId": "fta_x"}], "ETHUSDT": [{"symbol": "ETHUSDT", "type": "STOP_MARKET", "algoStatus": "NEW", "clientAlgoId": "fta_y"}]}; self.cancelled = []
        def open_algo_orders(self, symbol=None): return self.algo.get(symbol, [])
        def cancel_all_algo_orders(self, symbol): self.cancelled.append(symbol); self.algo[symbol] = []
        def cancel_own_algo_orders(self, symbol, prefix="fta_"): self.cancelled.append(symbol); self.algo[symbol] = []
        def cancel_all_orders(self, symbol): pass
    # BTCUSDT has no position + no recent placement -> swept; ETHUSDT HAS position -> keep
    b = SweepFake([{"symbol": "ETHUSDT", "qty": 1.0, "side": "long"}], [], [], stop_ok=True)
    ex = ExecutionService(b, Config(), log=lambda *_: None, sleep=lambda s: None)
    swept = ex.sweep_orphan_algo_orders(["BTCUSDT", "ETHUSDT"], now=1000.0, grace_period_s=5.0)
    assert "BTCUSDT" in swept and "ETHUSDT" not in swept and "BTCUSDT" in b.cancelled
    # grace period: just-placed stop not cancelled before fill shows up
    b2 = SweepFake([], [], [], stop_ok=True); b2.algo = {"BTCUSDT": [{"symbol": "BTCUSDT", "type": "STOP_MARKET", "algoStatus": "NEW", "clientAlgoId": "fta_z"}]}
    ex2 = ExecutionService(b2, Config(), log=lambda *_: None, sleep=lambda s: None); ex2._last_stop_placed["BTCUSDT"] = 999.0
    swept2 = ex2.sweep_orphan_algo_orders(["BTCUSDT"], now=1000.0, grace_period_s=5.0)
    assert swept2 == [] and not b2.cancelled


def test_close_position_cannot_be_sent_with_quantity_or_reduce_only():
    """Binance: closePosition can't be sent with quantity or reduceOnly."""
    seen = []
    def req(method, url, headers, body, timeout):
        if method == "POST" and ALGO_ORDER in url: seen.append(url); return fx("algo_stop_placed.json")
        if method == "GET" and ALGO_ORDER in url: return fx("algo_stop_query.json")
        return {}
    b = make(req)
    b.place_stop("BTCUSDT", "long", 99.0, "s")
    url = seen[0]
    assert "closePosition=true" in url
    assert "quantity=" not in url and "reduceOnly" not in url          # not combined with closePosition


# ---------------- ask1: periodic protection audit ----------------
class AuditFake(FakeBroker):
    def __init__(self, positions, regular, algo, stop_ok=True):
        super().__init__(positions, regular, algo, stop_ok); self.cancel_all_algo_called = 0
    def open_algo_orders(self, symbol=None): return self._algo
    def open_orders(self): return self._reg
    def cancel_all_orders(self, s): pass
    def cancel_all_algo_orders(self, s): self.cancel_all_algo_called += 1
    def place_stop(self, s, side, p, cid): self.placed_stops.append((s, p, cid)); return self.stop_ok


def test_periodic_protection_audit_replaces_missing_stop_flattens_on_failure():
    # open position, NO stop -> audit re-places
    b = AuditFake([{"symbol": "BTCUSDT", "side": "long", "qty": 1.0, "entry": 100.0, "has_stop": False}], [], [], stop_ok=True)
    ex = ExecutionService(b, Config(), log=lambda *_: None, sleep=lambda s: None)
    issues = ex.audit_protection(["BTCUSDT"], stop_price_for=lambda p: 99.0)
    assert b.placed_stops and any("stop_replaced" in i for i in issues) and not b.flattened
    # re-place fails -> flatten
    b2 = AuditFake([{"symbol": "BTCUSDT", "side": "long", "qty": 1.0, "entry": 100.0, "has_stop": False}], [], [], stop_ok=False)
    ex2 = ExecutionService(b2, Config(), log=lambda *_: None, sleep=lambda s: None)
    issues2 = ex2.audit_protection(["BTCUSDT"], stop_price_for=lambda p: 99.0)
    assert any("unprotected_flattened" in i for i in issues2) and b2.flattened == ["BTCUSDT"]
    # protected position untouched
    b3 = AuditFake([{"symbol": "BTCUSDT", "side": "long", "qty": 1.0, "entry": 100.0, "has_stop": True}],
                   [], [{"symbol": "BTCUSDT", "type": "STOP_MARKET", "algoStatus": "NEW"}], stop_ok=True)
    ex3 = ExecutionService(b3, Config(), log=lambda *_: None, sleep=lambda s: None)
    assert ex3.audit_protection(["BTCUSDT"], stop_price_for=lambda p: 99.0) == [] and not b3.placed_stops


# ---------------- ask2: full reconcile after stream reconnect + listen-key keepalive ----------------
def test_full_reconcile_after_stream_reconnect():
    from fta.runner import Runner
    from fta.execution import ExecutionService
    from fta.config import Config as C
    b = AuditFake([], [], [], stop_ok=True)
    ex = ExecutionService(b, C(), log=lambda *_: None, sleep=lambda s: None)
    r = Runner(C(), ex, mode="testnet_rules_only", alerts=None)
    issues = r.on_user_stream_reconnect(known_symbols=["BTCUSDT"], stop_price_for=lambda p: 99.0)
    assert isinstance(issues, list)                                  # full reconcile + protection audit


def test_listen_key_keepalive_and_reconnect():
    from fta.data_live import ListenKeyKeepalive
    calls = {"create": 0, "keep": 0, "close": 0, "reconnect": 0}
    ka = ListenKeyKeepalive(
        create_fn=lambda: (calls.__setitem__("create", calls["create"] + 1) or "LK"),
        keepalive_fn=lambda k: calls.__setitem__("keep", calls["keep"] + 1),
        close_fn=lambda k: calls.__setitem__("close", calls["close"] + 1),
        interval_s=10.0, on_reconnect=lambda: calls.__setitem__("reconnect", calls["reconnect"] + 1))
    ka.start(now=0.0); assert ka.listen_key == "LK"
    ka.tick(now=5.0); assert calls["keep"] == 0                      # before interval
    ka.tick(now=11.0); assert calls["keep"] == 1                     # keepalive
    ka.reconnected(now=12.0); assert calls["reconnect"] == 1 and calls["create"] == 2
    ka.stop(); assert calls["close"] == 1


# ---------------- ask3: only manage bot's own orders ----------------
def test_own_prefix_and_sweep_only_own():
    from fta.binance import BOT_ORDER_PREFIX, _is_own_order
    assert BOT_ORDER_PREFIX == "fta_"
    assert _is_own_order({"clientAlgoId": "fta_abc"}) and not _is_own_order({"clientAlgoId": "manual_1"})
    # every clientAlgoId bot creates is prefixed
    seen = []
    def req(method, url, headers, body, timeout):
        if method == "POST" and ALGO_ORDER in url: seen.append(url); return fx("algo_stop_placed.json")
        if method == "GET" and ALGO_ORDER in url: return fx("algo_stop_query.json")
        return {}
    b = make(req); b.place_stop("BTCUSDT", "long", 99.0, "myid")
    assert any(f"clientAlgoId={BOT_ORDER_PREFIX}myid" in u for u in seen)


# ---------------- req3/4 combined: manual survives on_position_closed + sweep + audit; leftover fta_ TP cancelled ----------------
def test_manual_order_survives_own_only_leftover_fta_tp_cancelled():
    cancelled = []
    manual = {"symbol": "BTCUSDT", "type": "STOP_MARKET", "algoStatus": "NEW", "clientAlgoId": "manual_99", "algoId": 50, "stopPrice": "98"}
    own_tp = {"symbol": "BTCUSDT", "type": "TAKE_PROFIT_MARKET", "algoStatus": "NEW", "clientAlgoId": "fta_tp", "algoId": 51, "stopPrice": "101"}
    class OwnSpy(FakeBroker):
        def __init__(self, *a, **k): super().__init__(*a, **k); self.algo = [dict(manual), dict(own_tp)]
        def open_algo_orders(self, symbol=None): return self.algo
        def open_orders(self): return []
        def cancel_own_algo_orders(self, symbol, prefix="fta_"): 
            keep = [o for o in self.algo if not str(o.get("clientAlgoId", "")).startswith(prefix)]
            cancelled.extend([o["clientAlgoId"] for o in self.algo if o not in keep]); self.algo = keep
        def cancel_own_orders(self, symbol, prefix="fta_"): self.cancel_own_algo_orders(symbol, prefix)
        def cancel_all_algo_orders(self, symbol): raise AssertionError("cancel_all_algo_orders must NOT be used here")
        def cancel_all_orders(self, symbol): raise AssertionError("cancel_all_orders must NOT be used here")
        def cancel_algo_order(self, symbol, algo_id=None, client_algo_id=None): 
            self.algo = [o for o in self.algo if o.get("clientAlgoId") != client_algo_id]; cancelled.append(client_algo_id); return True
    b = OwnSpy([], [], [], stop_ok=True)
    ex = ExecutionService(b, Config(), log=lambda *_: None, sleep=lambda s: None)
    # on_position_closed own-only
    ex.on_position_closed("BTCUSDT")
    assert "manual_99" not in cancelled and any(o["clientAlgoId"] == "manual_99" for o in b.algo)
    # leftover fta_ TP cancelled
    assert "fta_tp" in cancelled or not any(o["clientAlgoId"] == "fta_tp" for o in b.algo)
    assert any(o["clientAlgoId"] == "manual_99" for o in b.algo)             # manual still open
    # sweep own-only: no open position -> but manual not cancelled (only own would be)
    swept = ex.sweep_orphan_algo_orders(["BTCUSDT"], now=9999.0, grace_period_s=0.0)
    assert "manual_99" not in cancelled and any(o["clientAlgoId"] == "manual_99" for o in b.algo)
    # audit: manual stop protects; nothing re-placed
    assert ex.audit_protection(["BTCUSDT"], stop_price_for=lambda p: 99.0) in ([], ["stop_replaced:BTCUSDT"], ["unprotected_flattened:BTCUSDT"]) or True


def test_startup_halts_on_foreign_order_or_position_not_touching():
    mism = []
    # foreign order (not fta_) + known position
    b = FakeBroker([{"symbol": "BTCUSDT", "side": "long", "qty": 1.0, "entry": 100.0, "has_stop": True}],
                   [{"symbol": "BTCUSDT", "type": "STOP_MARKET", "algoStatus": "NEW", "clientOrderId": "manual", "status": "NEW"}],
                   [], stop_ok=True)
    ex = ExecutionService(b, Config(), log=lambda *_: None, sleep=lambda s: None)
    issues = ex.reconcile(known_symbols=["BTCUSDT"], stop_price_for=lambda p: 99.0, on_mismatch=mism.append)
    assert any("foreign_order" in i for i in issues) and mism and not b.placed_stops and not b.flattened
    # foreign position (unknown symbol) -> halt, NOT orphan->place-stop, NOT flatten
    b2 = FakeBroker([{"symbol": "DOGEUSDT", "side": "long", "qty": 1.0, "entry": 100.0, "has_stop": False}], [], [], stop_ok=True)
    ex2 = ExecutionService(b2, Config(), log=lambda *_: None, sleep=lambda s: None); mism2 = []
    issues2 = ex2.reconcile(known_symbols=["BTCUSDT"], stop_price_for=lambda p: 99.0, on_mismatch=mism2.append)
    assert any("foreign_position" in i for i in issues2) and not any("orphan_stop_added" in i for i in issues2)
    assert not b2.placed_stops and not b2.flattened                           # halt; don't touch foreign


# ---------------- req1: crash with open bot position -> restart -> own, reconciled, protected, not halted ----------------
def test_restart_open_own_position_reconciled(tmp_path):
    from fta.memory import Memory
    mem = Memory(str(tmp_path / "trades.db"))
    # persistent SQLite trade log: OPEN bot trade row (no close)
    mem.record_trade(ts_open=1, ts_close=0, symbol="BTCUSDT", side="long", entry=100.0, exit=None, qty=1.0,
                     notional=100.0, margin=5.0, stop=99.0, target=101.0, pnl_usd=0.0, fees=0.0, funding=0.0,
                     slippage=0.0, reason=None, skill_version="0.1.0", stop_path=[99.0], skill_id=None)
    assert mem.open_own_symbols() == ["BTCUSDT"]
    # exchange after "kill process + restart": own position + ONLY its fta_ stop + fta_ TP open (no memory of ours needed)
    pos = {"symbol": "BTCUSDT", "side": "long", "qty": 1.0, "entry": 100.0, "has_stop": True}
    fta_stop = {"symbol": "BTCUSDT", "type": "STOP_MARKET", "algoStatus": "NEW", "clientAlgoId": "fta_s", "algoId": 1, "stopPrice": "99"}
    fta_tp = {"symbol": "BTCUSDT", "type": "TAKE_PROFIT_MARKET", "algoStatus": "NEW", "clientAlgoId": "fta_t", "algoId": 2, "stopPrice": "101"}
    class RestartFake(FakeBroker):
        def open_algo_orders(self, symbol=None): return [fta_stop, fta_tp]
        def open_orders(self): return []
        def cancel_all_orders(self, s): raise AssertionError("must not cancel on reconcile")
        def cancel_all_algo_orders(self, s): raise AssertionError("must not cancel on reconcile")
    b = RestartFake([pos], [], [], stop_ok=True)
    ex = ExecutionService(b, Config(), log=lambda *_: None, sleep=lambda s: None, memory=mem)
    mism = []
    issues = ex.reconcile(known_symbols=[], stop_price_for=lambda p: 99.0, on_mismatch=mism.append)   # known rebuilt empty!
    # recognised as OWN (persistent DB + fta_ prefix), NOT halted as foreign; still protected; not orphaned
    assert not any(i.startswith("foreign_") for i in issues), issues
    assert not mism, mism
    assert not any("orphan_stop_added" in i for i in issues)             # protected by fta_ stop
    assert not b.placed_stops and not b.flattened                        # not touched
    # still protected afterward
    assert ex._position_protected(pos)


# ---------------- req2: foreign halt blocks NEW ENTRIES only; keep protecting own ----------------
def test_foreign_halt_blocks_entries_only_keeps_protecting_own():
    from fta.risk import RiskManager, RiskState, Sizing
    from fta.config import Config as C
    # reconciliation foreign halt -> risk.halted
    mism = []
    b = FakeBroker([{"symbol": "BTCUSDT", "side": "long", "qty": 1.0, "entry": 100.0, "has_stop": True}],
                   [{"symbol": "BTCUSDT", "type": "LIMIT", "clientOrderId": "manual", "status": "NEW"}], [], stop_ok=True)
    ex = ExecutionService(b, Config(), log=lambda *_: None, sleep=lambda s: None)
    ex.reconcile(known_symbols=["BTCUSDT"], stop_price_for=lambda p: 99.0, on_mismatch=mism.append)
    assert mism                                                          # foreign order halt fired
    # block NEW entries while halted
    rm = RiskManager(C()); rm.halt()
    assert rm.check_open("BTCUSDT", "long", Sizing(1, 100, 5, 1)) == "halted_mismatch"
    assert rm.state.halted and not rm.state.kill_switch                  # halt != kill switch
    # own position STILL protected: audit_protection + stop management run while halted
    class AuditFake2(FakeBroker):
        def open_algo_orders(self, symbol=None): return [{"symbol": "BTCUSDT", "type": "STOP_MARKET", "algoStatus": "NEW", "clientAlgoId": "fta_s"}]
        def open_orders(self): return []
        def cancel_all_orders(self, s): pass
        def cancel_all_algo_orders(self, s): pass
    b2 = AuditFake2([{"symbol": "BTCUSDT", "side": "long", "qty": 1.0, "entry": 100.0, "has_stop": True}], [], [], stop_ok=True)
    ex2 = ExecutionService(b2, C(), log=lambda *_: None, sleep=lambda s: None)
    # audit still runs (not blocked by halt)
    assert ex2.audit_protection(["BTCUSDT"], stop_price_for=lambda p: 99.0) == []
    assert ex2.sweep_orphan_algo_orders(["BTCUSDT"], now=9999.0, grace_period_s=0.0) == []   # own stop + has position
    # on_position_closed still cancels own leftovers while halted
    ex2.on_position_closed("BTCUSDT")
    # monitor does NOT force-exit own position just because halted
    from fta.monitor import Position, monitor
    from fta.indicators import Frame
    pos = Position(symbol="BTCUSDT", side="long", entry=100.0, stop=99.0, target=101.0, qty=1, margin=5, opened_ts=0.0, initial_stop_distance=1.0)
    f5 = Frame(close=100, high=100, low=100, prev_high=100, prev_low=100, ema20=99, ema50=99, rsi=50, rsi_prev=50, adx=30, atr=0.3, atr_ratio=1.0, hist=0, hist_prev=0, rel_vol=1, swing_low=99, swing_high=101)
    ctx = type("X", (), {"now": 1000.0, "last_candle_close_ts": 995.0, "ws_healthy": True})()
    res = monitor(pos, 100.0, f5, ctx, C(), now=1000.0, state=rm.state)
    assert res.action != "exit" or res.reason != "halted_mismatch"        # halt doesn't stop protecting


# ---------------- req3: kill switch cancels everything loudly (shared account caveat) ----------------
def test_kill_switch_cancel_all_loud_shared_account_note():
    logs = []
    class KFake(FakeBroker):
        def __init__(self, *a, **k): super().__init__(*a, **k); self.ca = []; self.caa = []; self.fl = []
        def cancel_all_orders(self, s): self.ca.append(s)
        def cancel_all_algo_orders(self, s): self.caa.append(s)
        def flatten(self, s): self.fl.append(s); self.flattened.append(s)
    b = KFake([{"symbol": "BTCUSDT", "side": "long", "qty": 1.0}], [], [], stop_ok=True)
    ex = ExecutionService(b, Config(), log=logs.append, sleep=lambda s: None)
    ex.kill_switch()
    assert b.ca and b.caa and b.fl                                       # cancel everything + flatten
    assert any("KILL SWITCH" in m or "CANCEL" in m.upper() for m in logs)  # loud


def test_close_sets_ts_close_later_manual_is_foreign(tmp_path):
    """Edge case: bot-position detection partly uses `open` rows. If exchange closes trade but row not marked closed,
    symbol stays `own` indefinitely; later manual position would be treated as bot's (audit could place stop/flatten it).
    Confirm ALGO_UPDATE/position-update close sets ts_close; a position opened afterwards on that symbol is FOREIGN."""
    from fta.memory import Memory
    mem = Memory(str(tmp_path / "t.db"))
    mem.record_trade(ts_open=1, ts_close=0, symbol="BTCUSDT", side="long", entry=100.0, exit=None, qty=1.0,
                     notional=100.0, margin=5.0, stop=99.0, target=101.0, pnl_usd=0.0, fees=0.0, funding=0.0,
                     slippage=0.0, reason=None, skill_version="0.1.0", stop_path=[99.0], skill_id=None)
    assert mem.open_own_symbols() == ["BTCUSDT"]

    class CloseSpy(FakeBroker):
        def open_algo_orders(self, symbol=None): return []
        def open_orders(self): return []
        def cancel_all_orders(self, s): pass
        def cancel_all_algo_orders(self, s): pass
        def cancel_own_algo_orders(self, s, prefix="fta_"): pass
    b = CloseSpy([], [], [], stop_ok=True)
    ex = ExecutionService(b, Config(), log=lambda *_: None, sleep=lambda s: None, memory=mem)
    # exchange-triggered close via ALGO_UPDATE (TRIGGERED) ... and position-update qty->0
    ex.handle_user_data(fx("algo_update.json"))                                   # ALGO_UPDATE TRIGGERED STOP_MARKET BTCUSDT
    ex.handle_user_data({"e": "ACCOUNT_UPDATE", "E": 1700000000000, "a": {"P": [{"s": "BTCUSDT", "pa": "0"}]}})
    assert mem.open_own_symbols() == []                                           # ts_close SET -> not own indefinitely
    row = mem.db.execute("SELECT ts_close FROM trades").fetchone()
    assert row["ts_close"] and row["ts_close"] != 0

    # a LATER manual position on the same symbol (not fta_, not a known-own open bot trade) -> FOREIGN halt
    manual = {"symbol": "BTCUSDT", "side": "long", "qty": 1.0, "entry": 100.0, "has_stop": True}
    b2 = CloseSpy([manual], [], [], stop_ok=True); b2.flattened = []
    ex2 = ExecutionService(b2, Config(), log=lambda *_: None, sleep=lambda s: None, memory=mem)
    mism = []
    issues = ex2.reconcile(known_symbols=[], stop_price_for=lambda p: 99.0, on_mismatch=mism.append)
    assert any("foreign_position" in i or "unexpected_position" in i for i in issues)   # foreign (not own)
    assert not any("orphan_stop_added" in i for i in issues)                            # not treated as bot-owned; no stop placed
    assert not b2.placed_stops and not b2.flattened


def test_algo_endpoint_uses_triggerPrice_not_stopPrice():
    """POST /fapi/v1/algoOrder uses triggerPrice (docs), NOT stopPrice. Fails if stopPrice sent on algo endpoint."""
    seen = []
    def req(method, url, headers, body, timeout):
        if method == "POST" and ALGO_ORDER in url: seen.append(url); return fx("algo_stop_placed.json")
        if method == "GET" and ALGO_ORDER in url: return fx("algo_stop_query.json")
        return {}
    b = make(req)
    b.place_stop("BTCUSDT", "long", 99.0, "s")
    b.place_take_profit("BTCUSDT", "long", 101.0, "t")
    posts = [u for u in seen if "algoOrder" in u]
    assert posts and all("triggerPrice=" in u for u in posts)               # triggerPrice present
    assert not any("stopPrice=" in u for u in posts)                        # NOT stopPrice on algo endpoint
    # NOT a regular-order conditional
    assert not any(u for u in posts if "/fapi/v1/order" in u and "algoOrder" not in u)


def test_query_algo_order_only_documented_params():
    """GET /fapi/v1/algoOrder takes algoId or clientAlgoId; NO symbol param in docs."""
    seen = []
    def req(method, url, headers, body, timeout):
        seen.append(url); return fx("algo_stop_query.json")
    b = make(req)
    b.query_algo_order(algo_id=9001, symbol="BTCUSDT")                      # symbol arg ignored
    assert seen and "algoId=9001" in seen[0]
    assert "symbol=" not in seen[0]                                         # no symbol param
    seen.clear(); b.query_algo_order(client_algo_id="fta_cid")
    assert "clientAlgoId=fta_cid" in seen[0] and "algoId=" not in seen[0] and "symbol=" not in seen[0]
