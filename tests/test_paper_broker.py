"""Paper trading: live public data, virtual fills, no real orders."""
import pytest

from fta.config import Config
from fta.paper import PaperBroker, build_broker


class FakeDelegate:
    """Public-data-only stand-in for BinanceBroker; trading calls must never be used."""
    base = "https://public"
    ws_base = "wss://public"
    cfg = Config()

    def __init__(self):
        self.signed_calls = []

    def book_ticker(self, symbol):
        return {"bid": 99.0, "ask": 101.0, "spread_pct": 0.02}

    def funding(self, symbol):
        return {"funding_rate": 0.0001, "next_funding_time_ms": 0, "mark_price": 100.0}

    def order_book_depth_usd(self, symbol, levels=5):
        return 1e9

    def rest_klines(self, symbol, interval="1m", start=None, end=None, limit=1000):
        return []

    def exchange_info(self):
        return {"symbols": []}

    def symbol_info(self, symbol):
        from fta.config import SymbolInfo
        return SymbolInfo(symbol=symbol)

    def __getattr__(self, name):
        # any trading/account method reaching the real delegate is a bug
        raise AssertionError(f"paper mode must not call delegate.{name}")


def _paper():
    cfg = Config(leverage=10, margin_per_trade=50)
    return PaperBroker(cfg, delegate=FakeDelegate()), cfg


def test_entry_stop_target_are_virtual_and_shaped_like_real():
    b, cfg = _paper()
    fill = b.place_entry("BTCUSDT", "long", 0.5, "fta_1-e")
    assert fill["qty"] == 0.5 and fill["order_id"] == "fta_1-e"
    assert b.place_stop("BTCUSDT", "long", 95.0, "fta_1-s") is True
    assert b.place_take_profit("BTCUSDT", "long", 110.0, "fta_1-t") is True
    pos = b.open_positions()[0]
    assert set(pos) >= {"symbol", "side", "qty", "margin", "entry", "has_stop", "mark_price"}
    assert pos["side"] == "long" and pos["has_stop"] is True
    snap = b.reconciliation_snapshot(["BTCUSDT"])
    assert set(snap) == {"positions", "open_orders", "open_algo_orders"}
    assert b.set_margin_mode_and_leverage("BTCUSDT", 10, "isolated") is True
    assert b.set_position_mode_one_way() is True


def test_no_signed_request_is_ever_made():
    b, _ = _paper()
    b.place_entry("BTCUSDT", "long", 1, "fta_2-e")
    b.place_stop("BTCUSDT", "long", 90, "fta_2-s")
    b.open_positions(); b.open_orders(); b.open_algo_orders()
    b.reconciliation_snapshot(); b.balances()
    b.flatten("BTCUSDT")
    assert b.delegate.signed_calls == []


def test_virtual_stop_and_target_exits_detected():
    b, _ = _paper()
    b.place_entry("BTCUSDT", "long", 1, "fta_3-e")
    b.place_stop("BTCUSDT", "long", 95.0, "fta_3-s")
    b.place_take_profit("BTCUSDT", "long", 110.0, "fta_3-t")
    b.update_price("BTCUSDT", 105.0)
    assert b.check_exits() == []
    b.update_price("BTCUSDT", 110.5)
    exits = b.check_exits()
    assert exits and exits[0][2] == "virtual_take_profit"
    b.update_price("BTCUSDT", 94.0)
    assert b.check_exits()[0][2] == "virtual_stop_loss"


def test_flatten_clears_position_and_orders():
    b, _ = _paper()
    b.place_entry("BTCUSDT", "short", 1, "fta_4-e")
    b.place_stop("BTCUSDT", "short", 110, "fta_4-s")
    b.flatten("BTCUSDT")
    assert b.open_positions() == [] and b.open_algo_orders() == []


def test_build_broker_selects_paper_by_config(monkeypatch):
    import fta.paper as paper_mod
    made = {}

    class Real:
        def __init__(self, cfg):
            made["real"] = cfg
            self.cfg = cfg

    monkeypatch.setattr("fta.binance.BinanceBroker", Real)
    assert isinstance(build_broker(Config(paper_trading=True)), PaperBroker)
    assert isinstance(build_broker(Config(paper_trading=False)), Real)


def test_gui_paper_toggle(tmp_path):
    from fastapi.testclient import TestClient
    from fta.gui import create_gui_app
    c = TestClient(create_gui_app(skills_root="skills", memory_db=":memory:",
                                  config_path=str(tmp_path / "cfg.json")))
    assert c.get("/api/paper_trading").json()["paper_trading"] is False
    r = c.post("/api/paper_trading", json={"paper_trading": True})
    assert r.json()["ok"] and r.json()["paper_trading"] is True
    assert c.get("/api/config").json()["paper_trading"] is True
    assert c.get("/api/status").json()["paper_trading"] is True
    assert c.post("/api/paper_trading", json={"paper_trading": "maybe"}).json()["ok"] is False
