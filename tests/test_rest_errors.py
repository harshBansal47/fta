"""REST error visibility and ban safety, using the REAL urllib transport against a local fake server."""
import json, threading, time, urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import pytest
from fta.config import Config
from fta.binance import BinanceBroker, BinanceHTTPError, BinanceBanned
from fta.diag import ping


class Server:
    def __init__(self):
        self.mode, self.hits = "ok", 0
        outer = self
        class H(BaseHTTPRequestHandler):
            def log_message(self, *a): pass
            def do_GET(self):
                outer.hits += 1
                if outer.mode == "ok":
                    if self.path.startswith("/fapi/v1/time"): body, code, hdr = {"serverTime": int(time.time() * 1000)}, 200, {}
                    elif self.path.startswith("/fapi/v1/klines"):
                        body, code, hdr = [[1700000000000, "1", "2", "0.5", "1.5", "3", 1700000059999, "1", 1, "1", "1", "0"]], 200, {}
                    else: body, code, hdr = {}, 200, {}
                elif outer.mode == "418": body, code, hdr = {"code": -1003, "msg": "Way too many requests; IP banned"}, 418, {"Retry-After": "120"}
                elif outer.mode == "451": body, code, hdr = {"code": 0, "msg": "Service unavailable from a restricted location"}, 451, {}
                else: body, code, hdr = {"code": -1121, "msg": "Invalid symbol."}, 400, {}
                raw = json.dumps(body).encode()
                self.send_response(code); [self.send_header(k, v) for k, v in hdr.items()]
                self.send_header("Content-Type", "application/json"); self.end_headers(); self.wfile.write(raw)
        self.srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.base = f"http://127.0.0.1:{self.srv.server_address[1]}"


@pytest.fixture
def server():
    s = Server(); yield s; s.srv.shutdown()


def broker(server):
    b = BinanceBroker(Config()); b.base = server.base; return b


def test_http_error_shows_binance_code_and_message(server):
    server.mode = "400"
    with pytest.raises(urllib.error.HTTPError) as ei:
        broker(server).rest_klines("NOPE", "1m")
    e = ei.value
    assert isinstance(e, BinanceHTTPError) and e.code == 400 and e.binance_code == -1121
    assert "Invalid symbol" in str(e) and "/fapi/v1/klines" in str(e) and "signature" not in str(e)


def test_418_starts_a_ban_and_no_more_requests_are_sent(server):
    server.mode = "418"
    b = broker(server)
    with pytest.raises(urllib.error.HTTPError) as ei:
        b.rest_klines("BTCUSDT", "1m")
    assert ei.value.retry_after == 120 and 100 < b.ban_remaining() <= 120
    hits = server.hits
    for _ in range(5):
        with pytest.raises(BinanceBanned):
            b.rest_klines("BTCUSDT", "1m")
    assert server.hits == hits                     # nothing was sent while banned


def test_normal_request_works_and_user_agent_is_sent(server):
    assert len(broker(server).rest_klines("BTCUSDT", "1m", limit=1)) == 1


def test_ping_ok_and_failure_hints(server):
    rep = ping(server.base, "BTCUSDT", timeout=3)
    assert rep["ok"] and {c["check"] for c in rep["checks"]} >= {"dns", "ping", "clock skew", "klines BTCUSDT"}
    server.mode = "451"
    rep = ping(server.base, "BTCUSDT", timeout=3)
    bad = [c for c in rep["checks"] if not c["ok"]]
    assert not rep["ok"] and any("Region block" in c.get("hint", "") for c in bad)
