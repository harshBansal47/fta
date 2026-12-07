"""ds-1c-sync-equivalence: raw vs book-coupled sync/backfill produce identical stored rows.

Guard test for 1e (wrapper should delegate to raw and delete duplicate).
"""
from __future__ import annotations

import os
import tempfile

from fta_data.models import Candle
from fta_data.store import CandleStore, backfill_range_raw, sync_closed_1m_raw, BASE_MS
from fta.features import CandleBook
from fta.live_adapters import backfill_range, sync_closed_1m
from fta_data.manifest import build_manifest


class FakeSource:
    def __init__(self, candles):
        self._by_sec = {int(c.t): c for c in candles}

    def rest_klines(self, symbol, interval="1m", start=None, end=None, limit=1000):
        start = int(start or 0); end = int(end or 10**15)
        out = [c for sec, c in sorted(self._by_sec.items()) if start <= sec <= end]
        return out[: int(limit or 1000)]


def _candles(start_sec=None, n=10):
    if start_sec is None:
        start_sec = 1_700_000_000 // 60 * 60  # minute-aligned
    out = []
    price = 100.0
    for i in range(n):
        t = start_sec + i * 60
        o = price
        c = price + 0.1
        h = max(o, c) + 0.05
        l = min(o, c) - 0.05
        v = 10 + i
        out.append(Candle(t=t, o=o, h=h, l=l, c=c, v=v))
        price = c
    return out


def _rows(store, symbol="BTCUSDT"):
    # read everything
    rows = store.fetch_range(symbol, 0, 10**15 * 1000, "1m")
    return [(int(c.t), c.o, c.h, c.l, c.c, c.v) for c in rows]


def test_backfill_range_raw_vs_book_coupled_identical_store_rows(tmp_path):
    start_sec = 1_700_000_000 // 60 * 60
    candles = _candles(start_sec, 20)
    src = FakeSource(candles)
    start_ms = start_sec * 1000
    end_ms = start_ms + 20 * BASE_MS

    # raw
    s1 = CandleStore(str(tmp_path / "raw.db"))
    got_raw = backfill_range_raw(src, s1, "BTCUSDT", start_ms, end_ms)
    rows_raw = _rows(s1)
    m1 = build_manifest(str(tmp_path / "raw.db"), str(tmp_path / "raw_meta.db"), "BTCUSDT", "1m")

    # book-coupled
    s2 = CandleStore(str(tmp_path / "book.db"))
    book = CandleBook(s2, "BTCUSDT")
    got_book_n = backfill_range(src, s2, book, "BTCUSDT", start_ms, end_ms)
    rows_book = _rows(s2)
    m2 = build_manifest(str(tmp_path / "book.db"), str(tmp_path / "book_meta.db"), "BTCUSDT", "1m")

    assert rows_raw == rows_book
    assert m1.get("content_hash") == m2.get("content_hash")
    # returned candles equivalence (count/identity)
    assert len(got_raw) == got_book_n
    assert [(int(c.t), c.o, c.h, c.l, c.c, c.v) for c in got_raw] == rows_book


def test_sync_raw_vs_book_coupled_identical_store_rows(tmp_path):
    start_sec = 1_700_000_000 // 60 * 60
    candles = _candles(start_sec, 10)
    src = FakeSource(candles)
    start_ms = start_sec * 1000
    now_ms = start_ms + 10 * BASE_MS

    # raw (no last_open_time means it won't gap-fill, but will reconcile recent window)
    s1 = CandleStore(str(tmp_path / "raw2.db"))
    res_raw = sync_closed_1m_raw(src, s1, "BTCUSDT", last_open_time_ms=start_ms - BASE_MS, now_ms=now_ms, lookback_minutes=3)
    rows_raw = _rows(s1)
    m1 = build_manifest(str(tmp_path / "raw2.db"), str(tmp_path / "raw2_meta.db"), "BTCUSDT", "1m")

    # book-coupled
    s2 = CandleStore(str(tmp_path / "book2.db"))
    book = CandleBook(s2, "BTCUSDT")
    res_book = sync_closed_1m(src, s2, book, "BTCUSDT", now_ms=now_ms)
    rows_book = _rows(s2)
    m2 = build_manifest(str(tmp_path / "book2.db"), str(tmp_path / "book2_meta.db"), "BTCUSDT", "1m")

    assert rows_raw == rows_book
    assert m1.get("content_hash") == m2.get("content_hash")
    # both should have stored recent candles
    assert len(rows_raw) > 0
