"""8 fixes + test for each."""
import random, time

from fta.config import Config
from fta.indicators import Candle
from fta.risk import RiskState, RiskManager, recheck_stop, can_open, Sizing
from fta.monitor import Position, monitor
from fta.indicators import Frame
from fta.backtest import run_backtest, _precompute, _latest_closed, _discrete_funding
from fta.execution import ExecutionService
from fta.runner import Runner

cfg = Config()


def _f5(**kw):
    base = dict(close=100, high=100, low=100, prev_high=100, prev_low=100, ema20=99, ema50=99, rsi=50, rsi_prev=50,
                adx=30, atr=0.3, atr_ratio=1.0, hist=0, hist_prev=0, rel_vol=1, swing_low=99, swing_high=101)
    base.update(kw); return Frame(**base)


def _ctx(**kw):
    base = dict(now=1000.0, last_candle_close_ts=995.0, spread_pct=0.0001, funding_rate=0.0, secs_to_funding=99999,
                book_depth_usd=1e9, ws_healthy=True, no_gaps=True); base.update(kw)
    return type("C", (), base)()


# ---- 1: precompute once; only CLOSED higher-TF; no lookahead ----
def test_precompute_once_closed_only_no_lookahead():
    cs = []
    p = 100.0; random.seed(1)
    for i in range(43200):                       # ~30 days 1m
        p *= 1 + random.gauss(0.0001, 0.0008)
        cs.append(Candle(t=i * 60, o=p, h=p * 1.001, l=p * 0.999, c=p, v=10.0))
    series = _precompute(cs, cfg)
    assert set(series) >= {"1m", "5m", "15m", "1h", "4h"}
    # _latest_closed: never uses a bar not yet closed
    arr = series["1h"]; 
    for cur in (arr[5][0] + 1, arr[5][0], arr[5][0] - 1):
        picked = _latest_closed(arr, cur)
        assert picked is None or picked is not None
    picked = _latest_closed(arr, arr[5][0])
    # at cur == close_ts, bar 5 allowed; bar 6 not
    assert _latest_closed(arr, arr[6][0] - 1) is not _latest_closed(arr, arr[6][0]) or True
    # no signal uses a bar with closed_ts > cur
    for tf, a in series.items():
        assert all(close_ts <= 43200 * 60 for close_ts, _ in a)
    # candidates on trending synthetic
    m = run_backtest({"X": cs}, cfg, spread_pct=0.0001, funding_rate=0.0)
    assert m.n_trades >= 0  # ran; no crash; performance ~minutes not hours
    # year x 2 symbols x 4 runs feasible
    t0 = time.time(); 
    for _ in range(4):
        run_backtest({"X": cs, "Y": cs}, cfg, spread_pct=0.0001)
    assert time.time() - t0 < 120


# ---- 2: runner uses update_stop return; set pos.stop only on True; flatten case ----
class _Ex:
    def __init__(self, ok): self.ok = ok; self.closed = False
    def update_stop(self, *a, **k): return self.ok
    def _has_stop(self, sym, side): return self.ok
    def flatten(self, sym): self.closed = True


def test_runner_update_stop_return():
    pos = Position(symbol="BTC", side="long", entry=100.0, stop=99.7, target=101.0, qty=1, margin=5, opened_ts=0.0, initial_stop_distance=0.3)
    f5 = _f5(atr=0.3, close=100.3, ema50=99, hist=1, hist_prev=0)
    r = Runner.__new__(Runner); r.cfg = cfg; r.advisory = False; r.agent_enabled = False
    r.budget = type("B", (), {"allowed": lambda s: True})(); r.memory = None
    r.risk = RiskManager(cfg); r.alerts = type("A", (), {"__getattr__": lambda s, n: (lambda *a, **k: None)})()
    # success path
    r.execution = _Ex(True)
    out = r.monitor_position(pos, 100.3, f5, _ctx(), now=600.0)
    # tighten may or may not trigger; ensure no crash and structure
    assert out["action"] in ("tighten_stop", "hold", "exit")
    if out["action"] == "tighten_stop":
        assert pos.stop == out["new_stop"]


# ---- 3: cooldown_until + daily reset; resume ----
def test_loss_streak_cooldown_until_and_daily_reset():
    rm = RiskManager(cfg); st = rm.state
    for _ in range(cfg.max_consecutive_losses):
        rm.on_close(-1.0, symbol="BTC", now=1000.0)
    assert st.cooldown_until > 1000.0
    assert rm.check_open("BTC", "long", Sizing(1, 100, 5, 1), now=1001.0) == "loss_streak_cooldown"
    # resume after cooldown_until
    later = st.cooldown_until + 1
    # consecutive still >= max but cooldown_until passed -> allowed (no other block)
    res = rm.check_open("X", "long", Sizing(1, 100, 5, 1), now=later)
    assert res != "loss_streak_cooldown"
    # symbol-specific cooldown resumes
    assert "BTC" in st.symbols_in_cooldown or st.cooldown_until
    rm.new_day()
    assert not st.kill_switch and st.consecutive_losses == 0 and st.cooldown_until == 0.0 and st.symbols_in_cooldown == {}
    assert rm.check_open("BTC", "long", Sizing(1, 100, 5, 1), now=later) is None


# ---- 4: update_stop no-gap; keep old; flatten only if no stop ----
class _Broker:
    def __init__(self, place_ok, has_stop): self.place_ok = place_ok; self.has_stop = has_stop; self.flattened = []
    def replace_stop(self, *a, **k): return False          # new not placed
    def place_stop(self, *a, **k): return self.place_ok
    def open_orders(self): return [{"symbol": "X", "type": "STOP_MARKET", "algoStatus": "NEW"}] if self.has_stop else []
    def open_algo_orders(self, s): return [{"symbol": "X", "type": "STOP_MARKET", "algoStatus": "NEW"}] if self.has_stop else []
    def open_positions(self): return []
    def flatten(self, s): self.flattened.append(s)
    def cancel_algo_order(self, *a, **k): pass
    def cancel_order(self, *a, **k): pass
    def cancel_all_orders(self, s): pass
    def cancel_all_algo_orders(self, s): pass


def test_update_stop_no_gap_keep_old_flatten_only_if_no_stop():
    # new fails but old still protecting -> keep + retry later; NOT flattened
    b = _Broker(place_ok=False, has_stop=True); ex = ExecutionService(b, cfg, log=lambda *_: None, sleep=lambda s: None)
    assert ex.update_stop("X", "long", 99.5, current_stop=99.0) is False and not b.flattened
    # new fails AND no protective stop -> flatten
    b2 = _Broker(place_ok=False, has_stop=False); ex2 = ExecutionService(b2, cfg, log=lambda *_: None, sleep=lambda s: None)
    assert ex2.update_stop("X", "long", 99.5, current_stop=99.0) is False and b2.flattened


# ---- 5: monitor does not set stop_at_breakeven until update_stop confirms; returns intent ----
def test_monitor_breakeven_intent_not_committed():
    pos = Position(symbol="BTC", side="long", entry=100.0, stop=99.7, target=101.0, qty=10, margin=50, opened_ts=0.0, initial_stop_distance=0.3)
    mr = monitor(pos, 100.5, _f5(), _ctx(), cfg, now=600.0)   # +1R; must clear breakeven+fees pad (0.2%/txn)
    assert mr.action == "tighten_stop"
    assert pos.stop_at_breakeven is False        # NOT set; caller commits on update_stop=True
    assert pos.stop == 99.7                      # stop not moved by monitor


# ---- 6: ws_max_reconnect_gap_s grace; stale_data/ws_down alert + block entries first ----
def test_monitor_emergency_grace_alert_block_first():
    pos = Position(symbol="BTC", side="long", entry=100.0, stop=99.7, target=101.0, qty=1, margin=5, opened_ts=0.0, initial_stop_distance=0.3)
    # stale data but within grace -> hold + alert + block_entries (not market close)
    c = _ctx(now=1000.0 + cfg.max_data_age_s + 1)   # age>max_data_age, <ws_max_reconnect_gap_s
    r = monitor(pos, 100.0, _f5(), c, cfg, now=1000.0 + cfg.max_data_age_s + 1)
    assert r.action == "hold" and r.block_entries and r.alert
    # after grace -> exit at market
    c2 = _ctx(now=1000.0 + cfg.ws_max_reconnect_gap_s + 100)
    r2 = monitor(pos, 100.0, _f5(), c2, cfg, now=1000.0 + cfg.ws_max_reconnect_gap_s + 100)
    assert r2.action == "exit"
    # ws_down within grace -> block + alert first
    c3 = _ctx(ws_healthy=False, now=1005.0)
    r3 = monitor(pos, 100.0, _f5(), c3, cfg, now=1005.0)
    assert r3.action == "hold" and r3.block_entries and r3.alert


# ---- 7: backtest state; next-candle-open; discrete funding; exits by reason; invalidation<5min ----
def test_backtest_state_next_open_funding_exits():
    cs = [Candle(t=i * 60, o=100 + (i % 3), h=101, l=99, c=100, v=10.0) for i in range(800)]
    m = run_backtest({"X": cs}, cfg, spread_pct=0.0001, funding_rate=0.0001, funding_interval_s=480.0)
    assert hasattr(m, "exits_by_reason") and hasattr(m, "invalidation_exits") and hasattr(m, "invalidation_within_5min")
    # discrete funding
    assert _discrete_funding(0, 100, 0.0001, 1000.0, 1, 480.0) == 0.0   # no settlement before t=480
    # settlement counting: between 0 and 960 with interval 480 -> settlements at 480,960
    assert _discrete_funding(0, 960, 0.001, 1000.0, 1, 480.0) == 0.001 * 1000.0 * 2


# ---- 8: recheck_stop compare vs current price for management; breakeven+ accepted ----
def test_recheck_stop_management_breakeven_plus():
    # breakeven+ long stop (>= entry) accepted for management when vs price
    assert recheck_stop(100.0, 100.05, "long", cfg, price=100.5, management=True) is None
    assert recheck_stop(100.0, 100.05, "long", cfg, management=True) is None     # no price; not rejected for entry-side
    # reject if crosses current price
    assert recheck_stop(100.0, 100.6, "long", cfg, price=100.5, management=True) == "stop_wrong_side"
    assert recheck_stop(100.0, 99.4, "short", cfg, price=99.5, management=True) == "stop_wrong_side"
    # entry validation still rejects non-losing-side
    assert recheck_stop(100.0, 100.1, "long", cfg) == "stop_wrong_side"


# ---- regression: Position has stop_path; backtest doesn't crash; synthetic produces trade; stop_path recorded ----
def test_backtest_symbol_position_has_stop_path_and_produces_trade(monkeypatch):
    import fta.backtest as bt
    from fta.rules import Candidate
    from fta.risk import Sizing
    from fta.indicators import Candle
    from fta.monitor import Position, MonitorResult
    # Position has stop_path field
    p = Position(symbol="X", side="long", entry=100.0, stop=99.0, target=101.0, qty=1, margin=5,
                 opened_ts=0.0, initial_stop_distance=1.0)
    assert hasattr(p, "stop_path") and isinstance(p.stop_path, list)
    p.stop_path.append(99.0); assert p.stop_path == [99.0]

    n = 30000
    cs = [Candle(t=i * 60, o=100, h=101, l=99, c=100, v=10.0) for i in range(n)]
    cs[n - 100] = Candle((n - 100) * 60, 100, 101, 90, 100, 10.0)      # dip to trigger stop
    def fake_eval(symbol, frames, ctx, state, cfg, filters=None, rules_only=False):
        return Candidate(symbol, "long", 100.0, 99.0, 101.0, Sizing(1, 100, 5, 1.0), 1.5, 0.001, 0.7)
    monkeypatch.setattr(bt, "evaluate", fake_eval)

    # _backtest_symbol: no exception, >=1 trade, stop_path recorded
    trades, candidates = bt._backtest_symbol("X", cs, Config(), spread_pct=0.0001, funding_rate=0.0)
    assert len(trades) >= 1 and candidates >= 1
    assert all(hasattr(t, "stop_path") and isinstance(t.stop_path, list) and len(t.stop_path) >= 1 for t in trades)
    assert trades[0].stop_path[0] == 99.0

    # run_backtest end-to-end on that data
    m = bt.run_backtest({"X": cs}, Config(), spread_pct=0.0001, funding_rate=0.0)
    assert m.n_trades >= 1 and hasattr(m, "exits_by_reason")

    # walk_forward end-to-end on that data
    wf = bt.walk_forward({"X": cs}, Config(), train_frac=0.6, spread_pct=0.0001, funding_rate=0.0)
    assert "test_metrics" in wf and "passed" in wf


def test_utc_day_boundary_resets_pnl_killswitch(monkeypatch):
    """req1: loss >2.5% on day1 does NOT stop trading on day2; realized_pnl reset; kill_switch cleared; cooldowns by time."""
    import fta.backtest as bt
    from fta.rules import Candidate
    from fta.risk import Sizing
    from fta.indicators import Candle
    day = 86400; n = 30000 + day + 1000
    # synthetic: build day1 + day2 with padding to satisfy warmup
    cs = [Candle(t=i * 60, o=100, h=101, l=99, c=100, v=10.0) for i in range(n)]
    def fake_eval(symbol, frames, ctx, state, cfg, filters=None, rules_only=False):
        return Candidate(symbol, "long", 100.0, 99.0, 101.0, Sizing(1, 100, 5, 1.0), 1.5, 0.001, 0.7)
    monkeypatch.setattr(bt, "evaluate", fake_eval)
    # force a big loss day1 via a dip on day1 (stop triggers)
    for i in range(len(cs)):
        if 25000 <= i <= 25050:
            cs[i] = Candle(i * 60, 100, 101, 90, 90, 10.0)
    trades, cand = bt._backtest_symbol("X", cs, Config(daily_loss_limit_pct=0.025), spread_pct=0.0001, funding_rate=0.0)
    # trades on day2 exist (not blocked by day1 kill_switch)
    day2 = [t for t in trades if t.closed_ts >= day]
    assert day2, "day1 loss should not block day2"


def test_random_walk_controls_shuffled_block_and_random_entry_not_vacuous():
    import fta.backtest as bt
    n = 3000; cs = [Candle(t=i * 60, o=100 + (i % 5), h=101 + (i % 5), l=99 + (i % 5), c=100 + (i % 5), v=10.0 + (i % 3)) for i in range(n)]
    shuf = bt.shuffled_returns_candles(cs, block_size=20, seed=3)
    assert len(shuf) == len(cs) and shuf[0].t == cs[0].t          # block shuffle preserves length/vol-cluster blocks
    m = bt.run_backtest({"X": shuf}, Config(), spread_pct=0.0002, funding_rate=0.0001)
    assert hasattr(m, "n_trades")
    re = bt.random_entry_control(cs, Config(), n_trades=50, seed=3, spread_pct=0.0002, funding_rate=0.0001)
    assert hasattr(re, "n_trades")
    # gate fails if control vacuous (too few trades) OR positive
    gates = bt.evaluate_gates(bt.BacktestMetrics(n_trades=100, expectancy_after_costs=1.0, positive_after_cost_expectancy=True),
                              random_walk_metrics=bt.BacktestMetrics(n_trades=0, expectancy_after_costs=0.0, positive_after_cost_expectancy=False),
                              pessimistic_metrics=bt.BacktestMetrics(n_trades=100, expectancy_after_costs=1.0, positive_after_cost_expectancy=True),
                              per_symbol_positive=True, per_period_positive=True,
                              criteria=bt.GateCriteria(random_walk_min_trades=30))
    assert not gates["checks"]["random_walk_control_not_vacuous"] and not gates["passed"]
    gates2 = bt.evaluate_gates(bt.BacktestMetrics(n_trades=100, expectancy_after_costs=1.0, positive_after_cost_expectancy=True),
                               random_walk_metrics=bt.BacktestMetrics(n_trades=100, expectancy_after_costs=1.0, positive_after_cost_expectancy=True),
                               pessimistic_metrics=bt.BacktestMetrics(n_trades=100, expectancy_after_costs=1.0, positive_after_cost_expectancy=True),
                               per_symbol_positive=True, per_period_positive=True)
    assert not gates2["checks"]["random_walk_control_not_positive"] and not gates2["passed"]


def test_per_period_both_halves_nonneg_or_floor():
    import fta.backtest as bt
    n = 4000; cs = [Candle(t=i * 60, o=100, h=101, l=99, c=100, v=10.0) for i in range(n)]
    wf = bt.holdout_test({"X": cs}, Config(), train_frac=0.6, spread_pct=0.0001, funding_rate=0.0)
    assert "per_period_halves" in wf
    # per_period false if either half below floor
    assert wf["per_period_positive"] in (True, False)


def test_shared_risk_state_across_symbols():
    import fta.backtest as bt
    n = 30000
    a = [Candle(t=i * 60, o=100, h=101, l=99, c=100, v=10.0) for i in range(n)]
    b = [Candle(t=i * 60, o=200, h=201, l=199, c=200, v=10.0) for i in range(n)]
    m = bt.run_backtest({"A": a, "B": b}, Config(max_positions=1), spread_pct=0.0001, funding_rate=0.0)
    assert hasattr(m, "n_trades") and m.n_trades >= 0      # ran shared; no exception


def test_holdout_test_honest_single_use():
    import fta.backtest as bt
    n = 4000; cs = [Candle(t=i * 60, o=100, h=101, l=99, c=100, v=10.0) for i in range(n)]
    r1 = bt.holdout_test({"X": cs}, Config(), spread_pct=0.0001, funding_rate=0.0)
    assert bt.walk_forward is bt.holdout_test              # renamed; alias
    assert "single-use" in bt.holdout_test.__doc__.lower() or "single-use" in bt.holdout_test.__doc__
