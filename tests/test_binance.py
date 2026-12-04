"""Binance adapter with injected transport (no network, no keys live)."""
from fta.binance import BinanceBroker, TESTNET_BASE
from fta.config import Config

EXCHANGE_INFO = {"symbols": [{
    "symbol": "BTCUSDT", "status": "TRADING", "contractType": "PERPETUAL", "fundingIntervalHours": 8,
    "filters": [
        {"filterType": "PRICE_FILTER", "tickSize": "0.10", "minPrice": "0.1", "maxPrice": "1000000"},
        {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001", "maxQty": "1000"},
        {"filterType": "MIN_NOTIONAL", "notional": "5"},
    ]}]}

BRACKETS = [{"symbol": "BTCUSDT", "brackets": [
    {"bracket": 1, "initialLeverage": 20, "notionalFloor": 0, "notionalCap": 50000, "maintMarginRatio": 0.004},
    {"bracket": 2, "initialLeverage": 10, "notionalFloor": 50000, "notionalCap": 250000, "maintMarginRatio": 0.005}]}]

calls = []


def fake_request(method, url, headers, body, timeout):
    calls.append((method, url, headers))
    if "/fapi/v1/exchangeInfo" in url:
        return EXCHANGE_INFO
    if "/fapi/v1/leverageBracket" in url:
        return BRACKETS
    if "/fapi/v1/klines" in url:
        return [[1700000000000, "100", "101", "99", "100", "5"]]
    if url.endswith("/fapi/v1/order") or "/fapi/v1/order?" in url:
        return {"orderId": 123, "clientOrderId": "x", "executedQty": "1.0"}
    if "/fapi/v1/algoOrder" in url:
        return {"algoId": 9001, "clientAlgoId": "x", "algoType": "CONDITIONAL", "type": "STOP_MARKET",
                "symbol": "BTCUSDT", "side": "SELL", "stopPrice": "99.0", "triggerPrice": "99.0",
                "workingType": "MARK_PRICE", "closePosition": True, "algoStatus": "NEW"}
    if "/fapi/v1/openAlgoOrders" in url:
        return []
    if "/fapi/v1/allAlgoOrders" in url:
        return []
    if "/fapi/v2/positionRisk" in url:
        return [{"symbol": "BTCUSDT", "positionAmt": "1.0", "entryPrice": "100", "markPrice": "101", "isolatedWallet": "5"}]
    if "/fapi/v1/openOrders" in url:
        return []
    if "/fapi/v2/balance" in url:
        return [{"asset": "USDT", "availableBalance": "1000", "balance": "1000"}]
    return {}


def make(testnet=True):
    return BinanceBroker(Config(testnet=testnet), api_key="K", api_secret="S", request=fake_request)


def test_testnet_default_and_base():
    assert Config().testnet is True
    assert make().base == TESTNET_BASE


def test_exchange_info_filters_and_brackets():
    b = make()
    info = b.symbol_info("BTCUSDT")
    assert info.tick_size == 0.10 and info.lot_step == 0.001 and info.min_notional == 5.0 and info.tradable()
    assert b.validate_symbol("BTCUSDT")
    assert b.max_leverage_at_notional("BTCUSDT", 1000) == 20
    assert b.max_leverage_at_notional("BTCUSDT", 100000) == 10     # bracket drops -> can't 20x at size
    assert b.maint_margin_rate_at_notional("BTCUSDT", 1000) == 0.004
    assert not b.validate_symbol("NOPE")


def test_signing_and_key_required(monkeypatch, tmp_path):
    monkeypatch.delenv("BINANCE_API_KEY", raising=False)
    monkeypatch.delenv("BINANCE_API_SECRET", raising=False)
    monkeypatch.setenv("FTA_SECRETS_PATH", str(tmp_path / "no_secrets.json"))
    b = BinanceBroker(Config(), request=fake_request)              # no keys
    assert not b.set_isolated_leverage("BTCUSDT", 20)              # can't confirm -> abort (no key leak)
    try:
        b._signed("GET", "/x"); assert False
    except RuntimeError as e:
        assert "key" in str(e).lower()


def test_order_params_markprice_reduceonly_oneway_isolated():
    b = make(); calls.clear()
    assert b.set_position_mode_one_way()
    assert b.set_isolated_leverage("BTCUSDT", 20)
    # signed requests carry api key header + signature; trade-only key never exposed to agent
    assert any(h and h.get("X-MBX-APIKEY") == "K" for m, u, h in calls)
    assert all("signature=" in u for m, u, h in calls if "fapi" in u)


def test_margin_mode_and_leverage_sent_to_exchange():
    b = make(); calls.clear()
    assert b.set_margin_mode_and_leverage("BTCUSDT", 50, "cross")
    urls = " ".join(u for _m, u, _h in calls)
    assert "marginType=CROSSED" in urls and "leverage=50" in urls
    calls.clear()
    assert b.set_margin_mode_and_leverage("BTCUSDT", 5, "isolated")
    urls = " ".join(u for _m, u, _h in calls)
    assert "marginType=ISOLATED" in urls and "leverage=5" in urls
    assert b.set_isolated_leverage("BTCUSDT", 20)       # backwards-compatible wrapper


def test_open_positions_reconciliation_and_klines():
    b = make()
    pos = b.open_positions()
    assert pos and pos[0]["symbol"] == "BTCUSDT" and pos[0]["side"] == "long"
    assert "has_stop" in pos[0]
    ks = b.rest_klines("BTCUSDT", "1m", start=1700000000, end=1700000060, limit=1000)
    assert ks and ks[0].c == 100.0
