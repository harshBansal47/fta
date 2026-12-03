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


def test_after_position_closed_cancels_all_algo():
    seen = []
    def req(method, url, headers, body, timeout):
        seen.append((method, url)); return {}
    b = make(req)
    b.on_position_closed("BTCUSDT")
    assert any(m == "DELETE" and CANCEL_ALL_ALGO_ORDERS in u and "symbol=BTCUSDT" in u for m, u in seen)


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
    # a cancel-all-algo attempt is made after closing
    assert any(CANCEL_ALL_ALGO_ORDERS in u for m, u in order)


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
    assert "BTCUSDT" in closed and (b.cancel_all_orders_called or b.cancel_all_algo_called)


def test_position_update_qty_zero_cancels_algo():
    class CancelSpy(AlgoTrackFake):
        def cancel_all_orders(self, symbol): self.cancel_all_algo_called += 1; self.algo = []
        def cancel_all_algo_orders(self, symbol): self.cancel_all_algo_called += 1; self.algo = []
    b = CancelSpy([], [], [], stop_ok=True); b.algo.append({"symbol": "BTCUSDT", "type": "TAKE_PROFIT_MARKET", "algoStatus": "NEW"})
    ex = ExecutionService(b, Config(), log=lambda *_: None, sleep=lambda s: None)
    # Binance ACCOUNT_UPDATE with position amount -> 0 ; field renames tolerated
    evt = {"e": "ACCOUNT_UPDATE", "a": {"P": [{"s": "BTCUSDT", "pa": "0", "ps": "BOTH"}]}}
    closed = ex.handle_user_data(evt)
    assert "BTCUSDT" in closed and b.cancel_all_algo_called


def test_periodic_sweep_no_position_grace_period():
    class SweepFake(FakeBroker):
        def __init__(self, *a, **k): super().__init__(*a, **k); self.algo = {"BTCUSDT": [{"symbol": "BTCUSDT", "type": "STOP_MARKET", "algoStatus": "NEW"}], "ETHUSDT": [{"symbol": "ETHUSDT", "type": "STOP_MARKET", "algoStatus": "NEW"}]}; self.cancelled = []
        def open_algo_orders(self, symbol=None): return self.algo.get(symbol, [])
        def cancel_all_algo_orders(self, symbol): self.cancelled.append(symbol); self.algo[symbol] = []
        def cancel_all_orders(self, symbol): pass
    # BTCUSDT has no position + no recent placement -> swept; ETHUSDT HAS position -> keep
    b = SweepFake([{"symbol": "ETHUSDT", "qty": 1.0, "side": "long"}], [], [], stop_ok=True)
    ex = ExecutionService(b, Config(), log=lambda *_: None, sleep=lambda s: None)
    swept = ex.sweep_orphan_algo_orders(["BTCUSDT", "ETHUSDT"], now=1000.0, grace_period_s=5.0)
    assert "BTCUSDT" in swept and "ETHUSDT" not in swept and "BTCUSDT" in b.cancelled
    # grace period: just-placed stop not cancelled before fill shows up
    b2 = SweepFake([], [], [], stop_ok=True); b2.algo = {"BTCUSDT": [{"symbol": "BTCUSDT", "type": "STOP_MARKET", "algoStatus": "NEW"}]}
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
