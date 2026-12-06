"""Persisted-state safety: valid restore + recoverable optional; corrupted critical -> HALT (fail closed)."""
import json, os
from fta.config import Config
from fta.paper import PaperBroker


class _NoNet:
    def __init__(s, cfg): s.base = ""; s.ws_base = ""; s.cfg = cfg
    def book_ticker(s, sym): return {"bid": 99.99, "ask": 100.01, "spread_pct": 0.0002}
    def symbol_info(s, sym): return None
    def symbol_info_for(s, sym, pn=None): return None
    def rest_klines(s, *a, **k): return []


def _cfg():
    return Config(testnet=False, symbols=("BTCUSDT",), paper_trading=True, total_capital=10.0, margin_per_trade=4.0,
                  leverage=20, taker_fee=0.0005, slippage_pct=0.0003, ui_stop_pct=0.005)


def _broker(tmp, name="p.json"):
    b = PaperBroker(_cfg(), delegate=_NoNet(_cfg())); b.persist_path = str(tmp / name); return b


def _valid_snapshot():
    return {"realized_pnl_usd": 0.5, "total_fees_usd": 0.01, "total_funding_usd": 0.0, "total_slippage_usd": 0.002,
            "positions": {"BTCUSDT": {"symbol": "BTCUSDT", "side": "long", "entry": 100.0, "stop": 99.0, "target": 101.0,
                                       "qty": 0.1, "margin": 0.5, "opened_ts": 1.0, "initial_stop_distance": 1.0}},
            "orders": {}, "algo": {}, "prices": {}, "seq": 1, "closed_keys": [], "funding_events": [], "entry_meta": {}}


def test_valid_state_restores_and_reconciles(tmp_path):
    p = tmp_path / "p.json"; p.write_text(json.dumps(_valid_snapshot()))
    b = _broker(tmp_path); r = b.restore(str(p))
    assert r["ok"] and not r["halted"] and not b.halted and not b.restore_failed
    assert len(b.open_positions()) == 1 and abs(b.realized_pnl_usd - 0.5) < 1e-12 and abs(b.total_fees_usd - 0.01) < 1e-12
    assert b.accounting()["equity_usd"] != 0


def test_valid_with_recoverable_optional_fields(tmp_path):
    snap = _valid_snapshot(); snap["positions"]["BTCUSDT"].pop("stop_path", None); snap["positions"]["BTCUSDT"].pop("stop_at_breakeven", None)
    snap.pop("prices", None); snap["positions"]["BTCUSDT"].pop("skill_id", None)        # optional missing
    p = tmp_path / "p.json"; p.write_text(json.dumps(snap))
    b = _broker(tmp_path); r = b.restore(str(p))
    assert r["ok"] and len(b.open_positions()) == 1 and not b.halted


def test_missing_optional_state_recovers_when_safe(tmp_path):
    snap = _valid_snapshot(); snap.pop("orders", None); snap.pop("algo", None); snap.pop("funding_events", None); snap.pop("closed_keys", None)
    p = tmp_path / "p.json"; p.write_text(json.dumps(snap)); b = _broker(tmp_path); r = b.restore(str(p))
    assert r["ok"] and not b.halted and b.open_positions()


def test_truncated_persistence_file_halts(tmp_path):
    p = tmp_path / "p.json"; p.write_text(json.dumps(_valid_snapshot())[:20])            # truncated
    b = _broker(tmp_path); r = b.restore(str(p))
    assert not r["ok"] and r["halted"] and b.halted and b.restore_failed
    assert b.realized_pnl_usd == 0.0                                                     # NOT silently reset equity path; halted
    assert b.place_entry("BTCUSDT", "long", 0.1, "x", price=100.0) == {}                 # never trade with unknown exposure


def test_invalid_json_or_serialization_halts(tmp_path):
    p = tmp_path / "p.json"; p.write_text("{ this is not valid json !!!"); b = _broker(tmp_path); r = b.restore(str(p))
    assert not r["ok"] and b.halted and not b.restore_ok
    p2 = tmp_path / "p2.json"; p2.write_text(json.dumps([1, 2, 3])); b2 = _broker(tmp_path, "p2.json"); r2 = b2.restore(str(p2))
    assert not r2["ok"] and b2.halted


def test_missing_position_records_halts(tmp_path):
    snap = _valid_snapshot(); snap["positions"] = {"BTCUSDT": {"symbol": "BTCUSDT", "side": "long"}}   # missing qty/entry/stop/target
    p = tmp_path / "p.json"; p.write_text(json.dumps(snap)); b = _broker(tmp_path); r = b.restore(str(p))
    assert not r["ok"] and b.halted and b.open_positions() == []                         # open position not silently discarded


def test_missing_balance_records_halts(tmp_path):
    snap = _valid_snapshot(); snap.pop("realized_pnl_usd", None); p = tmp_path / "p.json"; p.write_text(json.dumps(snap))
    b = _broker(tmp_path); r = b.restore(str(p)); assert not r["ok"] and b.halted
    snap2 = _valid_snapshot(); snap2["total_fees_usd"] = "not-a-number"; (tmp_path / "p2.json").write_text(json.dumps(snap2))
    b2 = _broker(tmp_path, "p2.json"); r2 = b2.restore(str(tmp_path / "p2.json")); assert not r2["ok"] and b2.halted


def test_inconsistent_quantities_halts(tmp_path):
    snap = _valid_snapshot(); snap["positions"]["BTCUSDT"]["qty"] = -5; p = tmp_path / "p.json"; p.write_text(json.dumps(snap))
    b = _broker(tmp_path); r = b.restore(str(p)); assert not r["ok"] and b.halted
    snap2 = _valid_snapshot(); snap2["positions"]["BTCUSDT"]["qty"] = float("nan"); (tmp_path / "p2.json").write_text(json.dumps(snap2))
    b2 = _broker(tmp_path, "p2.json"); assert not b2.restore(str(tmp_path / "p2.json"))["ok"] and b2.halted


def test_invalid_protective_order_state_halts(tmp_path):
    snap = _valid_snapshot(); snap["positions"]["BTCUSDT"]["stop"] = 105.0                 # long stop above entry -> invalid
    p = tmp_path / "p.json"; p.write_text(json.dumps(snap)); b = _broker(tmp_path); r = b.restore(str(p)); assert not r["ok"] and b.halted
    snap2 = _valid_snapshot(); snap2["algo"] = {"x": {"symbol": "UNKNOWN", "algoStatus": "NEW", "type": "STOP_MARKET"}}   # references unknown pos
    (tmp_path / "p2.json").write_text(json.dumps(snap2)); b2 = _broker(tmp_path, "p2.json"); assert not b2.restore(str(tmp_path / "p2.json"))["ok"] and b2.halted
    snap3 = _valid_snapshot(); snap3["algo"] = {"x": "not-a-dict"}; (tmp_path / "p3.json").write_text(json.dumps(snap3))
    b3 = _broker(tmp_path, "p3.json"); assert not b3.restore(str(tmp_path / "p3.json"))["ok"] and b3.halted


def test_duplicate_position_identifiers_halts(tmp_path):
    snap = _valid_snapshot(); p = tmp_path / "p.json"
    # duplicate keys can't exist in JSON; simulate two records same symbol via list-like injection is invalid -> also halt; duplicate inner symbol
    snap["positions"]["BTCUSDT2"] = dict(snap["positions"]["BTCUSDT"]); snap["positions"]["BTCUSDT2"]["symbol"] = "BTCUSDT"
    p.write_text(json.dumps(snap)); b = _broker(tmp_path); r = b.restore(str(p)); assert not r["ok"] and b.halted


def test_inconsistent_realized_pnl_halts(tmp_path):
    snap = _valid_snapshot(); snap["equity_usd"] = 9999.0                                  # inconsistent vs starting+realized (no open... we have open; test no-open variant)
    snap["positions"] = {}; snap["realized_pnl_usd"] = 0.0; p = tmp_path / "p.json"; p.write_text(json.dumps(snap))
    b = _broker(tmp_path); r = b.restore(str(p)); assert not r["ok"] and b.halted
    # non-numeric realized pnl -> halt
    snap2 = _valid_snapshot(); snap2["realized_pnl_usd"] = "NaN"; (tmp_path / "p2.json").write_text(json.dumps(snap2))
    b2 = _broker(tmp_path, "p2.json"); assert not b2.restore(str(tmp_path / "p2.json"))["ok"] and b2.halted


def test_missing_file_safe_fresh_start_not_silent_reset(tmp_path):
    b = _broker(tmp_path); r = b.restore(str(tmp_path / "nope.json"))
    assert r["ok"] and r.get("fresh_start") and b.accounting()["equity_usd"] == 10.0      # nothing silently reset
