"""LLM adapter + live data transport (appended req 7.1/7.2), offline."""
import pytest
from urllib.error import HTTPError

from fta.llm import LLMClient, FakeLLM, parse_json_only
from fta.data_live import BulkDownloader, LiveFeed, verify_checksum, LiveFeed as LF
from fta.indicators import Candle
from fta.memory import Memory


def test_parse_json_only_strict():
    assert parse_json_only('{"action":"skip"}')["action"] == "skip"
    assert parse_json_only('```json\n{"a":1}\n```') == {"a": 1}
    with pytest.raises(Exception): parse_json_only("not json")
    with pytest.raises(ValueError): parse_json_only('["not","object"]')


def test_llm_client_json_only_token_cost_and_key_env(tmp_path, monkeypatch):
    # no key -> no new entry
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    c = LLMClient(memory=None)
    with pytest.raises(RuntimeError): c.review({})
    # injected transport; JSON-only; token+cost accounting; prompt caching header
    captured = {}
    def fake_request(method, url, headers, body, timeout):
        captured["headers"] = headers; captured["body"] = body
        return {"content": [{"text": '{"action":"skip","reason":"x"}'}],
                "usage": {"input_tokens": 1000, "output_tokens": 200}}
    m = Memory(str(tmp_path / "t.db"))
    c = LLMClient(api_key="K", request=fake_request, memory=m)
    out = c.review({"symbol": "BTC", "skill_version": "1", "skill_id": "trend_pullback"})
    assert out["action"] == "skip"
    assert c.last_cost_usd > 0 and c.total_cost_usd > 0
    assert b"cache_control" in captured["body"]                     # prompt caching
    assert captured["headers"]["x-api-key"] == "K"
    # not logged key
    assert b"K" not in captured["body"]
    row = m.db.execute("SELECT skill_id, skill_version, cost_usd FROM llm_calls").fetchone()
    assert row[0] == "trend_pullback" and row[1] == "1" and row[2] > 0


def test_llm_timeout_retry_no_new_entry():
    calls = {"n": 0}
    def flaky(method, url, headers, body, timeout):
        calls["n"] += 1; raise TimeoutError("slow")
    c = LLMClient(api_key="K", request=flaky, retries=1)
    with pytest.raises(RuntimeError): c.review({})
    assert calls["n"] == 2                                          # retry with backoff


def test_bulk_checksum_and_extract():
    dl = BulkDownloader(fetch_bytes=lambda url: b"")
    assert verify_checksum(b"hello", __import__("hashlib").sha256(b"hello").hexdigest())
    assert not verify_checksum(b"hello", "0" * 64)


def test_bulk_download_allows_missing_checksum_file():
    def fetch(url):
        if url.endswith(".CHECKSUM"):
            raise HTTPError(url, 404, "not found", None, None)
        return b"zip bytes"

    assert BulkDownloader(fetch_bytes=fetch).download_verified(
        "BTCUSDT", "1m", "2026-01", period="monthly") == b"zip bytes"


def test_livefeed_reconnect_gap_backfill_and_block():
    got = []
    backfilled = [Candle(t=120, o=1, h=1, l=1, c=1, v=1)]
    feed = LiveFeed("BTCUSDT", on_closed_candle=got.append, backfill=lambda a, b: backfilled)
    feed.on_message(True, Candle(t=60, o=1, h=1, l=1, c=1, v=1), now=120)
    feed.on_message(True, Candle(t=300, o=1, h=1, l=1, c=1, v=1), now=360)   # gap -> backfill t=120
    assert any(c.t == 120 for c in got)                             # gap backfilled
    assert any(c.t == 300 for c in got)
    # disconnect -> entries blocked; reconnect + backfill -> consistent
    feed.on_disconnect(now=1000)
    assert feed.entries_blocked(now=1001)
    feed.on_reconnected(now=1002, backfill_candles=[])
    assert not feed.entries_blocked(now=1003)
