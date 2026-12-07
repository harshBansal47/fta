"""Engine-side candle book / frame computation (moved out of fta_data in 1e)."""
from __future__ import annotations

import threading
import time
from typing import Dict, List, Optional

from fta.models import Candle, WARMUP
from fta.indicators import compute_frame
from fta_data.store import (CandleStore, BASE_MS, BASE_S, TF_SECONDS, DERIVED_TFS,
                            WEEKLY_FRAME_WARMUP, required_1m, _now_ms, _bucket_start_ms)

class CandleBook:
    """Per-symbol in-memory ring buffer hydrated from Parquet; incremental on closed 1m."""

    def __init__(self, store: CandleStore, symbol: str, warmup: int = WARMUP, maxlen: Optional[int] = None,
                 need_1m: Optional[int] = None):
        self.store = store
        self.symbol = symbol
        self.warmup = warmup
        self.need = int(need_1m) if need_1m else required_1m(warmup)       # contiguous 1m candles required for health
        self.maxlen = int(maxlen) if maxlen else self.need + 1560           # keep a little more than needed
        self._lock = threading.Lock()
        self._m1: List[Candle] = []
        self.healthy = False
        self.last_open_time_ms: Optional[int] = None
        self.confirmed_holes: set = set()
        self._history_frame_cache = {}
        self._tf_series_cache: Dict[str, tuple] = {}        # tf -> (m1_epoch, strict series); exact-equivalent to _derive_strict
        self._frame_cache: Dict[str, tuple] = {}             # tf -> (series, tf_warmup, Frame); recompute only when series changed
        self._m1_epoch = 0                                  # bumped on every in-memory 1m mutation

    def hydrate(self, end_ms: Optional[int] = None) -> None:
        end_ms = int(end_ms or _now_ms())
        start_ms = end_ms - self.maxlen * BASE_MS
        rows = self.store.fetch_range(self.symbol, start_ms, end_ms, "1m")
        with self._lock:
            self._m1 = rows[-self.maxlen:]
            self.last_open_time_ms = int(self._m1[-1].t) * 1000 if self._m1 else None
            self.healthy = self._is_contiguous_locked(end_ms)
            self._bump_epoch()

    def _is_contiguous_locked(self, end_ms: int) -> bool:
        """Healthy only if the WHOLE window needed for the slowest frame is gap-free. A hole anywhere in it would
        silently shift higher-timeframe bars and distort EMA/ATR/ADX. Filled candles are kept for continuity but
        block entries (treated as unhealthy for trading)."""
        if len(self._m1) < self.need:
            return False
        tail = self._m1[-self.need:]
        if any(bool(getattr(c, "is_filled", False)) for c in tail):
            return False
        for a, b in zip(tail, tail[1:]):
            if int(b.t) - int(a.t) != 60:
                return False
        return True

    def missing_runs(self, start_ms: int, end_ms: int) -> List[tuple]:
        """[(a_ms, b_ms)) runs of missing 1m candles inside [start_ms, end_ms). Used to drive REST backfill."""
        with self._lock:
            ts = [int(c.t) * 1000 for c in self._m1 if start_ms <= int(c.t) * 1000 < end_ms]
        if not ts:
            return [(start_ms, end_ms)] if end_ms > start_ms else []
        runs = []
        if ts[0] > start_ms:
            runs.append((start_ms, ts[0]))
        for a, b in zip(ts, ts[1:]):
            if b - a > BASE_MS:
                runs.append((a + BASE_MS, b))
        if ts[-1] + BASE_MS < end_ms:
            runs.append((ts[-1] + BASE_MS, end_ms))
        return runs

    def merge_closed(self, candles: Iterable[Candle], replace: bool = False, end_ms: Optional[int] = None) -> int:
        """Insert closed 1m candles (sorted, de-duplicated). replace=True lets REST values overwrite (REST is
        authoritative). Returns how many existing candles had DIFFERENT values (REST/WS mismatches)."""
        mismatches = 0
        with self._lock:
            by_t = {int(c.t): c for c in self._m1}
            for c in candles:
                old = by_t.get(int(c.t))
                if old is not None:
                    if (old.o, old.h, old.l, old.c, old.v) != (c.o, c.h, c.l, c.c, c.v):
                        mismatches += 1
                        if replace:
                            by_t[int(c.t)] = c
                    continue
                by_t[int(c.t)] = c
            self._m1 = [by_t[t] for t in sorted(by_t)][-self.maxlen:]
            self.last_open_time_ms = int(self._m1[-1].t) * 1000 if self._m1 else None
            self.healthy = self._is_contiguous_locked(int(end_ms or _now_ms()))
            self._bump_epoch()
        return mismatches

    def on_closed_1m(self, c: Candle, end_ms: Optional[int] = None) -> bool:
        ot = int(c.t) * 1000
        with self._lock:
            if self.last_open_time_ms is not None:
                if ot == self.last_open_time_ms:
                    return False
                if ot != self.last_open_time_ms + BASE_MS:
                    self.healthy = False
            if self.last_open_time_ms is None or ot > self.last_open_time_ms:
                self._m1.append(c)
                if len(self._m1) > self.maxlen:
                    self._m1 = self._m1[-self.maxlen:]
                self.last_open_time_ms = ot
                self._bump_epoch()
            else:
                return False
            self.healthy = self._is_contiguous_locked(int(end_ms or _now_ms()))
            return True

    def snapshot_1m(self) -> List[Candle]:
        with self._lock:
            return list(self._m1)

    def _bump_epoch(self) -> None:
        self._m1_epoch += 1

    def _derive_strict_cached(self, m1: List[Candle], tf: str) -> List[Candle]:
        """Exact-equivalent to _derive_strict, memoized per tf and bumped on any 1m mutation; rebuild once per change."""
        ent = self._tf_series_cache.get(tf)
        if ent is not None and ent[0] == self._m1_epoch:
            return ent[1]
        series = self._derive_strict(m1, tf)
        self._tf_series_cache[tf] = (self._m1_epoch, series)
        return series

    def _derive_strict(self, m1: List[Candle], tf: str) -> List[Candle]:
        # exclude filled candles from signal/indicator data (they create gaps -> no entry)
        m1 = [c for c in m1 if not bool(getattr(c, "is_filled", False))]
        if tf == "1m":
            return list(m1)
        sec = TF_SECONDS[tf]
        bucket_ms = sec * 1000
        by_bucket: Dict[int, List[Candle]] = {}
        for c in m1:
            b = _bucket_start_ms(int(c.t) * 1000, tf)
            by_bucket.setdefault(b, []).append(c)
        out = []
        if not by_bucket:
            return out
        last_end = int(m1[-1].t) * 1000 + BASE_MS
        for b in sorted(by_bucket):
            if b + bucket_ms > last_end:
                continue
            members = by_bucket[b]
            expected = sec // 60
            if len(members) != expected:
                continue
            members.sort(key=lambda x: x.t)
            if not all(int(m.t) * 1000 == b + i * BASE_MS for i, m in enumerate(members)):
                continue
            out.append(Candle(t=b // 1000, o=members[0].o, h=max(m.h for m in members), l=min(m.l for m in members), c=members[-1].c, v=sum(m.v for m in members)))
        return out

    def frames_with_status(self, warmup: Optional[int] = None, *,
                           history_start_ms: Optional[int] = None,
                           history_end_ms: Optional[int] = None) -> tuple[Dict[str, object], dict]:
        with self._lock:
            m1 = list(self._m1)
        warm = warmup or self.warmup
        frames = {}; status = {}
        for tf in TF_SECONDS.keys():
            tf_warmup = WEEKLY_FRAME_WARMUP if tf == "1w" else warm
            history_frame = tf in ("1d", "1w") and history_start_ms is not None
            if history_frame:
                end_ms = int(history_end_ms or
                             ((int(m1[-1].t) + 1) * 1000 if m1 else _now_ms()))
                cache_key = (tf, int(history_start_ms), end_ms // (TF_SECONDS[tf] * 1000))
                cached = self._history_frame_cache.get(tf)
                if cached and cached["key"] == cache_key:
                    series = cached["series"]
                else:
                    series = self.store.derive_tf(self.symbol, tf, int(history_start_ms), end_ms)
                    self._history_frame_cache[tf] = {"key": cache_key, "series": series}
            else:
                if len(m1) < (tf_warmup + 5) * (TF_SECONDS[tf] // 60):
                    continue
                series = self._derive_strict_cached(m1, tf)
            if len(series) < tf_warmup + 5:
                continue            # cannot warm up from this much history; do not waste time deriving it
            # ---- per-tf gating + Frame memoization (exact): recompute ONLY when this tf's closed series changed ----
            cached_frame = self._frame_cache.get(tf)
            if cached_frame is not None and cached_frame[0] == series and cached_frame[1] == tf_warmup:
                fr = cached_frame[2]                                    # series unchanged -> compute_frame would return same Frame
            else:
                fr = compute_frame(series, swing_lookback=10, warmup=tf_warmup)
                if fr is not None:
                    self._frame_cache[tf] = (list(series), tf_warmup, fr)
            if fr is not None:
                frames[tf] = fr
                last_open_ms = int(series[-1].t) * 1000
                status[tf] = {"candles": len(series), "last_open_time_ms": last_open_ms,
                              "last_close_time_ms": last_open_ms + TF_SECONDS[tf] * 1000}
        return frames, status

    def frames(self, warmup: Optional[int] = None) -> Dict[str, object]:
        return self.frames_with_status(warmup)[0]

    def data_healthy(self) -> bool:
        with self._lock:
            return bool(self.healthy)



