"""Data service (design doc 4).

- Historical loader: ~1yr of 1m per coin (~525k rows). Bulk data.binance.vision
  for the bulk, REST for the recent gap; respect rate limits.
- Timeframes 1w,1d,4h,1h,30m,15m,5m,1m all RESAMPLED from the 1m base so they
  stay consistent. Higher-timeframe candles count as final only after they close.
- Keep two views: CLOSED-candle values (signals) and LIVE forming candle
  (monitoring/exits only). No repainting signals.
- WebSocket: Binance disconnects ~24h. Auto-reconnect, detect gaps by timestamp,
  backfill missing candles via REST, recompute affected indicators.
- Warmup: drop first ~100 candles of each table.

The pure pieces (resample, gap detection, closed/live split, warmup) are
network-free and tested; REST/WS calls take injected fetchers so no keys are
needed to test.
"""
from __future__ import annotations

import csv
import os
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Tuple

from fta_data.models import Candle, WARMUP

TIMEFRAME_SECONDS: Dict[str, int] = {
    "1m": 60, "5m": 300, "15m": 900, "30m": 1800,
    "1h": 3600, "4h": 14400, "1d": 86400, "1w": 604800,
}
TIMEFRAMES = ("1w", "1d", "4h", "1h", "30m", "15m", "5m", "1m")
BASE_SECONDS = 60


# ---------------- resampling ----------------
def resample(one_minute: List[Candle], tf_seconds: int, base_seconds: int = BASE_SECONDS) -> List[Candle]:
    """Resample closed 1m candles into CLOSED tf_seconds candles.

    A higher-timeframe candle is emitted only once it has closed (i.e. a base
    candle at/after its end boundary has been seen). The trailing, still-forming
    group is NOT emitted.
    """
    if tf_seconds <= base_seconds:
        return list(one_minute)
    if not one_minute:
        return []
    groups: Dict[int, List[Candle]] = {}
    order: List[int] = []
    for c in sorted(one_minute, key=lambda x: x.t):
        k = (c.t // tf_seconds) * tf_seconds
        if k not in groups:
            groups[k] = []; order.append(k)
        groups[k].append(c)
    last_base_end = max(c.t for c in one_minute) + base_seconds
    out: List[Candle] = []
    for k in order:
        members = groups[k]
        if k + tf_seconds <= last_base_end:            # this TF candle has closed
            out.append(Candle(
                t=k,
                o=members[0].o,
                h=max(m.h for m in members),
                l=min(m.l for m in members),
                c=members[-1].c,
                v=sum(m.v for m in members),
            ))
    return out


def closed_and_live(one_minute: List[Candle], tf_seconds: int, now_ts: float) -> Tuple[List[Candle], Optional[Candle]]:
    """Return (closed TF candles, live forming TF candle or None).

    Signals use closed only; live is for monitoring/exits. The current minute
    itself is never 'closed' unless its end boundary has passed.
    """
    closed = resample(one_minute, tf_seconds)
    # split off a forming base candle at the end
    live = None
    if one_minute:
        last = sorted(one_minute, key=lambda x: x.t)[-1]
        if last.t + BASE_SECONDS > now_ts:                 # currently forming
            live = last
    return closed, live


def all_timeframes(one_minute_closed: List[Candle]) -> Dict[str, List[Candle]]:
    """Build every timeframe table from the 1m base. Closed candles only."""
    tables: Dict[str, List[Candle]] = {}
    for tf in TIMEFRAMES:
        sec = TIMEFRAME_SECONDS[tf]
        tables[tf] = list(one_minute_closed) if sec == BASE_SECONDS else resample(one_minute_closed, sec)
    return tables


def warmup(table: List[Candle], n: int = WARMUP) -> List[Candle]:
    """Drop the first ~n candles of a table before using indicator values."""
    return table[n:] if len(table) > n else table


# ---------------- gap detection / backfill ----------------
def find_gaps(one_minute_closed: List[Candle], expected_step: int = BASE_SECONDS) -> List[Tuple[int, int]]:
    """Return list of (gap_start_ts, gap_end_ts) missing spans in the 1m series."""
    ts = sorted(c.t for c in one_minute_closed)
    gaps = []
    for a, b in zip(ts, ts[1:]):
        if b - a > expected_step:
            gaps.append((a + expected_step, b))     # [start, end) of missing candles
    return gaps


def merge_backfill(existing: List[Candle], backfill: List[Candle]) -> List[Candle]:
    """Merge refetched candles; dedupe by timestamp; sort. Recompute affected indicators upstream."""
    by_t = {c.t: c for c in existing}
    for c in backfill:
        by_t[c.t] = c
    return [by_t[t] for t in sorted(by_t)]


# ---------------- historical loader ----------------
def load_csv_1m(path: str) -> List[Candle]:
    """Load 1m candles from CSV (t,o,h,l,c,v). t in ms or s; normalized to seconds."""
    out = []
    with open(path) as f:
        for row in csv.reader(f):
            if not row or row[0].lower() in ("t", "timestamp", "open_time"):
                continue
            t = float(row[0]); t = t / 1000.0 if t > 1e12 else t
            out.append(Candle(int(t), float(row[1]), float(row[2]), float(row[3]), float(row[4]), float(row[5])))
    return sorted(out, key=lambda c: c.t)


class HistoricalLoader:
    """Bulk + REST historical loader. Inject `rest_klines` to hit Binance REST
    (also provided by BinanceBroker). Bulk daily/monthly zips from
    data.binance.vision are read via `load_csv_1m` on extracted files.
    """

    def __init__(self, rest_klines: Optional[Callable[..., List[Candle]]] = None):
        self.rest_klines = rest_klines

    def bulk_dir(self, root: str, symbol: str) -> List[Candle]:
        """Read all 1m CSVs under root/... for a symbol (bulk data.binance.vision layout)."""
        out: List[Candle] = []
        for dirpath, _, files in os.walk(root):
            for fn in files:
                if fn.endswith(".csv") and (symbol in fn or symbol in dirpath):
                    out.extend(load_csv_1m(os.path.join(dirpath, fn)))
        return merge_backfill(out, [])

    def fill_rest_gap(self, symbol: str, have: List[Candle], start_ts: int, end_ts: int,
                      limit: int = 1000) -> List[Candle]:
        """Fetch missing 1m candles via REST (respects caller-side rate limits), then merge."""
        if not self.rest_klines:
            return have
        fetched: List[Candle] = []
        cursor = start_ts
        while cursor < end_ts:
            batch = self.rest_klines(symbol=symbol, interval="1m", start=cursor, end=end_ts, limit=limit)
            if not batch:
                break
            fetched.extend(batch)
            cursor = batch[-1].t + BASE_SECONDS
        return merge_backfill(have, fetched)

    def backfill_gaps(self, symbol: str, have: List[Candle]) -> List[Candle]:
        """Detect gaps and backfill via REST; then recompute indicators upstream."""
        out = list(have)
        for gap_start, gap_end in find_gaps(out):
            out = self.fill_rest_gap(symbol, out, gap_start, gap_end)
        return out


# ---------------- websocket reconnect (skeleton) ----------------
@dataclass
class StreamHealth:
    last_msg_ts: float = 0.0
    connected: bool = False
    reconnects: int = 0

    def stale(self, now: float, max_gap_s: float) -> bool:
        return (not self.connected) or (self.last_msg_ts and now - self.last_msg_ts > max_gap_s)

    def on_connect(self, now: float):
        self.connected = True; self.last_msg_ts = now

    def on_disconnect(self, now: float):
        self.connected = False

    def on_message(self, now: float):
        self.last_msg_ts = now


class ReconnectingStream:
    """Auto-reconnect WS with gap backfill hook. `connect`/`on_closed_candle`
    injected so this is testable without a live socket. Binance disconnects
    streams ~24h; we reconnect and backfill gaps via REST.
    """

    def __init__(self, symbol: str, on_closed_candle: Callable[[Candle], None],
                 backfill: Callable[[int, int], List[Candle]], max_gap_s: float = 300.0):
        self.symbol = symbol
        self.on_closed_candle = on_closed_candle
        self.backfill = backfill
        self.max_gap_s = max_gap_s
        self.health = StreamHealth()
        self.last_candle_ts: Optional[int] = None

    def handle_closed_candle(self, c: Candle, now: float):
        # detect gap by timestamp -> backfill missing candles via REST
        if self.last_candle_ts is not None and c.t - self.last_candle_ts > BASE_SECONDS:
            missing = self.backfill(self.last_candle_ts + BASE_SECONDS, c.t)
            for m in sorted(missing, key=lambda x: x.t):
                if self.last_candle_ts is None or m.t > self.last_candle_ts:
                    self.on_closed_candle(m); self.last_candle_ts = m.t
        self.on_closed_candle(c)
        self.last_candle_ts = c.t
        self.health.on_message(now)

    def should_reconnect(self, now: float) -> bool:
        return self.health.stale(now, self.max_gap_s)

    def entries_blocked(self, now: float) -> bool:
        """Block new entries until data is consistent again (design doc 11)."""
        return self.should_reconnect(now)
