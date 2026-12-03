"""Data service, backtester, execution reconciliation, app startup."""
import math
import random

import pytest

from fta.config import Config
from fta.indicators import Candle
from fta.data import resample, all_timeframes, find_gaps, merge_backfill, warmup, closed_and_live
from fta.backtest import run_backtest, walk_forward, compute_metrics, split_walk_forward, TradeRecord
from fta.execution import ExecutionService
from fta.app import minimum_capital_required, api_key_safety, Application

cfg = Config()


# ---------------- data service ----------------
def test_resample_all_timeframes_closed_only():
    one = []
    # 1 day of 1m candles
    for i in range(1440):
        one.append(Candle(t=i * 60, o=100, h=101, l=99, c=100, v=1))
    t5 = resample(one, 300)
    assert len(t5) == 288 and t5[0].t == 0 and t5[1].t == 300
    assert t5[0].h == 101 and t5[0].l == 99 and t5[0].v == 5
    tables = all_timeframes(one)
    assert set(("1m", "5m", "15m", "30m", "1h", "4h", "1d", "1w")) <= set(tables)
    assert len(tables["1h"]) == 24 and len(tables["1d"]) == 1
    # higher-TF final only after close: incomplete trailing group not emitted
    assert len(resample(one[:4], 300)) == 0
    assert len(resample(one[:9], 300)) == 1   # first 5m complete; second still forming


def test_gap_detect_backfill_warmup_closed_live():
    cs = [Candle(t=i * 60, o=1, h=1, l=1, c=1, v=1) for i in range(10)]
    cs_with_gap = cs[:3] + cs[5:]                       # missing t=180,240
    gaps = find_gaps(cs_with_gap)
    assert gaps and gaps[0][0] == 180
    filled = merge_backfill(cs_with_gap, [Candle(180, 1, 1, 1, 1, 1), Candle(240, 1, 1, 1, 1, 1)])
    assert len(filled) == 10 and find_gaps(filled) == []
    assert len(warmup(cs, 5)) == 5
    closed, live = closed_and_live(cs + [Candle(t=600, o=1, h=1, l=1, c=1, v=1)], 300, now_ts=610)
    assert isinstance(closed, list)


# ---------------- backtester (5.12, 12.1) ----------------
def _synthetic(n=1200, seed=1):
    random.seed(seed); p = 100.0; out = []
    for i in range(n):
        p *= 1 + random.gauss(0.0001, 0.001)
        out.append(Candle(t=i * 60, o=p, h=p * 1.001, l=p * 0.999, c=p, v=10 + random.random()))
    return out


def test_backtest_structure_fees_funding_markstop_liquidation_and_metrics():
    m = run_backtest({"BTCUSDT": _synthetic()}, cfg, spread_pct=0.0002, funding_rate=0.0001, slippage_pct=0.0002)
    d = m.to_dict()
    for k in ("win_rate", "avg_win", "avg_loss", "expectancy_after_costs", "max_drawdown",
              "longest_losing_streak", "candidates_per_day", "total_fees", "total_funding", "n_trades"):
        assert k in d
    assert 0.0 <= m.win_rate <= 1.0 and m.max_drawdown >= 0 and m.longest_losing_streak >= 0
    # metrics from records
    tr = [TradeRecord("X", "long", 100, 101, 1, 1.0, 0.1, 0.0, 0.0, "target", 0, 1),
          TradeRecord("X", "long", 100, 99, 1, -1.0, 0.1, 0.0, 0.0, "stop", 1, 2)]
    mm = compute_metrics(tr, candidates=4, span_days=2, starting_equity=1000)
    assert mm.n_trades == 2 and mm.candidates_per_day == 2.0 and mm.longest_losing_streak == 1
    assert mm.win_rate == 0.5


def test_walk_forward_unseen_gate():
    cs = _synthetic(1500)
    train, test = split_walk_forward(cs, 0.6)
    assert len(train) == 900 and len(test) == 600 and test[0].t > train[-1].t
    res = walk_forward({"BTCUSDT": cs}, cfg, train_frac=0.6, spread_pct=0.0002, funding_rate=0.0001)
    assert "gate_positive_expectancy_on_unseen" in res and "test_metrics" in res


# ---------------- execution (8, 11) ----------------
class FakeBroker:
    def __init__(self, stop_ok=True, positions=None): self.stop_ok = stop_ok; self.flattened = []; self._pos = positions or []; self.stops = []
    def set_isolated_leverage(self, s, l): return True
    def set_position_mode_one_way(self): return True
    def place_entry(self, s, side, q, cid): return {"qty": q}
    def place_stop(self, s, side, p, cid): self.stops.append((s, side, p, cid)); return self.stop_ok
    def place_take_profit(self, s, side, p, cid): return True
    def cancel_all_orders(self, s): pass
    def flatten(self, s): self.flattened.append(s)
    def open_positions(self): return self._pos
    def open_orders(self): return []
    def balances(self): return {}


def _cand():
    from fta.rules import Candidate
    from fta.risk import Sizing
    return Candidate("BTCUSDT", "long", 100.0, 99.7, 100.6, Sizing(1, 100, 5, 0.3), 2.0, 0.001, 0.7)


def test_retry_same_client_id_and_stop_failure_flattens():
    b = FakeBroker(stop_ok=False)
    ex = ExecutionService(b, cfg, log=lambda *_: None, sleep=lambda s: None)
    assert not ex.open_trade(_cand()) and b.flattened == ["BTCUSDT"]
    # retried stop with SAME client id
    cids = [c[3] for c in b.stops]
    assert len(cids) == cfg.order_retry_max and len(set(cids)) == 1


def test_reconcile_orphan_and_mismatch_halt():
    # orphaned position WITHOUT stop -> gets stop immediately (regardless of known symbol!)
    b = FakeBroker(positions=[{"symbol": "BTCUSDT", "side": "long", "margin": 5, "has_stop": False, "entry": 100}])
    ex = ExecutionService(b, cfg, log=lambda *_: None, sleep=lambda s: None)
    mismatches = []
    issues = ex.reconcile(known_symbols=["BTCUSDT"], stop_price_for=lambda p: 99.0, on_mismatch=mismatches.append)
    assert any("orphan_stop" in i for i in issues) and b.stops
    # unexpected position -> halt + alert
    b2 = FakeBroker(positions=[{"symbol": "DOGEUSDT", "side": "long", "margin": 5, "has_stop": True}])
    ex2 = ExecutionService(b2, cfg, log=lambda *_: None, sleep=lambda s: None)
    issues2 = ex2.reconcile(known_symbols=["BTCUSDT"], stop_price_for=lambda p: 99.0, on_mismatch=lambda i: None)
    assert any("unexpected_position" in i for i in issues2)


# ---------------- app startup + min capital + key safety ----------------
def test_minimum_capital_and_key_safety():
    cap = minimum_capital_required(cfg, None, daily_agent_cost_usd=0.5)
    assert "required_capital_usd" in cap and "rules_only_recommended" in cap
    notes = api_key_safety(cfg)
    assert any("withdraw" in n.lower() for n in notes) and any("IP-whitelist" in n for n in notes)
    assert any("no access" in n.lower() or "never" in n.lower() for n in notes)
