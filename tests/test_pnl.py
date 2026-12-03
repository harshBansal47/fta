from types import SimpleNamespace
from fta.pnl import day_pnl, estimated_pnl, unrealized_pnl, ASSUMED_CHANGE_PCT_DEFAULT, day_pnl_text

def _pos(sym="BTCUSDT", side="long", qty=1.0, entry=100.0, margin=5.0):
    return SimpleNamespace(symbol=sym, side=side, qty=qty, entry=entry, margin=margin)

def test_assumed_change_default_is_0_4pct():
    assert ASSUMED_CHANGE_PCT_DEFAULT == 0.004

def test_estimated_pnl_0_4pct_of_notional_per_trade_long_short():
    p = _pos(qty=2, entry=100)
    assert estimated_pnl(p, 0.004, direction=1) == 0.8          # notional 200 * 0.4% = 0.8 (long favorable)
    assert estimated_pnl(p, 0.004, direction=-1) == -0.8        # adverse
    s = _pos(side="short", qty=2, entry=100)
    assert estimated_pnl(s, 0.004, direction=1) == 0.8          # short favorable +0.4% price drop
    assert estimated_pnl(s, 0.004, direction=-1) == -0.8

def test_unrealized_needs_price():
    p = _pos(qty=1, entry=100)
    assert unrealized_pnl(p, None) == 0.0
    assert unrealized_pnl(p, 110.0) == 10.0                     # long
    assert unrealized_pnl(_pos(side="short"), 90.0) == 10.0     # short

def test_day_pnl_running_trades_in_day_plus_assumed_0_4():
    positions = [_pos(qty=1, entry=100), _pos("ETHUSDT", "short", qty=1, entry=100)]
    dp = day_pnl(positions, realized_pnl_today=5.0, total_capital=1000.0, assumed_change_pct=0.004)
    assert dp.open_trades == 2 and dp.open_positions == 2
    assert dp.realized_pnl_today == 5.0
    assert dp.assumed_change_pct == 0.004
    # notional 100 each *0.4% = 0.4 per trade; long +0.4, short favorable +0.4 -> +0.8 total
    assert abs(dp.estimated_change_usd - 0.8) < 1e-9
    assert abs(dp.estimated_adverse_usd - (-0.8)) < 1e-9
    assert abs(dp.total_today_usd - 5.0) < 1e-9                  # no marks -> unrealized 0; realized 5
    assert abs(dp.total_today_with_estimate_usd - 5.8) < 1e-9   # + assumed 0.8
    assert abs(dp.total_today_pct - 0.005) < 1e-9
    assert len(dp.per_trade) == 2 and dp.per_trade[0].estimated_change_pct_of_notional == 0.004

def test_day_pnl_with_marks_unrealized_plus_estimate():
    dp = day_pnl([_pos(qty=1, entry=100)], 0.0, total_capital=1000.0,
                 current_prices={"BTCUSDT": 105.0}, assumed_change_pct=0.004)
    assert abs(dp.unrealized_usd - 5.0) < 1e-9
    assert abs(dp.total_today_usd - 5.0) < 1e-9
    assert abs(dp.total_today_with_estimate_usd - 5.4) < 1e-9   # +0.4% assumed

def test_adverse_direction_and_text():
    dp = day_pnl([_pos(qty=1, entry=100)], 0.0, assumed_change_pct=0.004, assumed_direction=-1)
    assert abs(dp.total_today_with_estimate_usd - (-0.4)) < 1e-9
    txt = day_pnl_text(dp); assert "Day P&L" in txt and "0.4%" in txt and "open 1" in txt

def test_gui_pnl_day_endpoint():
    from fastapi.testclient import TestClient
    from fta.gui import create_gui_app
    c = TestClient(create_gui_app(skills_root="skills", memory_db=":memory:"))
    r = c.get("/api/pnl_day"); assert r.status_code == 200
    j = r.json(); assert j["assumed_change_pct"] == 0.004 and j["open_trades"] == 0
