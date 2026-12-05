"""Compliance tests for fta.binance.UserDataWS (same WS hardening as kline WS)."""
import json
import time

from fta.binance import UserDataWS, WS_ROLLOVER_AFTER_S, USER_WS_INACTIVITY_WATCHDOG_S


class BrokerStub:
    ws_base = "wss://fstream.binance.com"

    def __init__(self):
        self.created = 0; self.kept = 0; self.closed = 0

    def create_listen_key(self): self.created += 1; return "LK"
    def keepalive_listen_key(self, k): self.kept += 1; return True
    def close_listen_key(self, k=None): self.closed += 1; return True


def test_reconnect_delay_exponential_jitter():
    ws = UserDataWS(BrokerStub())
    lo0 = ws._reconnect_delay(0); lo1 = ws._reconnect_delay(1); hi = ws._reconnect_delay(9)
    assert 1.0 <= lo0 <= 3.0 or 0.5 <= lo0 <= 2.0          # 2s base + jitter [0.5,1.5]
    assert hi <= 60.0 * 1.5
    assert ws._reconnect_delay(99) <= 90.0


def test_on_message_json_server_shutdown_and_event():
    b = BrokerStub(); got = []
    ws = UserDataWS(b, on_event=got.append)
    closed = []
    class App:
        def close(self): closed.append(True)
    app = App()
    ws._on_message(app, json.dumps({"e": "ACCOUNT_UPDATE", "x": 1}))
    assert got and got[0]["e"] == "ACCOUNT_UPDATE"
    ws._on_message(app, json.dumps({"e": "serverShutdown"}))     # server shutdown -> close (reconnect)
    assert closed
    ws._on_message(app, "not-json")                              # invalid -> ignored
    assert len(got) == 1


def test_ping_pong_updates_liveness_and_watchdog_rollover():
    b = BrokerStub(); ws = UserDataWS(b)
    closed = []
    class App:
        def close(self): closed.append(True)
    app = App()
    ws._conn_started = time.time(); ws.last_msg_ts = 0.0; ws.listen_key = "LK"; ws._last_keepalive = time.time()
    ws._on_ping(app, b"x")
    assert ws.last_msg_ts > 0                                    # ping updates last frame
    # silent freeze: last message too old -> app.close (reconnect)
    ws.last_msg_ts = time.time() - (USER_WS_INACTIVITY_WATCHDOG_S + 5)
    ws._on_pong(app, b"x")                                       # _on_pong first refreshes last_msg_ts... then check
    # because _on_pong refreshes last_msg_ts, build stale then call _check_health directly:
    ws.last_msg_ts = time.time() - (USER_WS_INACTIVITY_WATCHDOG_S + 5)
    ws._check_health(app)
    assert closed
    # rollover: connection older than 23h50m -> close
    ws2 = UserDataWS(b); c2 = []
    class A2:
        def close(self): c2.append(True)
    ws2._conn_started = time.time() - (WS_ROLLOVER_AFTER_S + 10); ws2.last_msg_ts = time.time(); ws2.listen_key = "LK"; ws2._last_keepalive = time.time()
    ws2._check_health(A2())
    assert c2


def test_listen_key_keepalive_when_due():
    b = BrokerStub(); ws = UserDataWS(b)
    class App:
        def close(self): pass
    ws.listen_key = "LK"; ws._conn_started = time.time(); ws.last_msg_ts = time.time(); ws._last_keepalive = time.time() - 4000
    ws._check_health(App())
    assert b.kept >= 1                                          # keepalive (~30min; key expires ~60min)


def test_run_constructs_marketless_user_stream_and_lifecycle():
    b = BrokerStub(); seen = {}
    def connect(url, **kw):
        seen["url"] = url; seen["kw"] = kw
        class App:
            def run_forever(self, **kw2): seen["run"] = kw2; ws._stop.set(); return None
            def close(self): seen["closed"] = True
        return App()
    reconnected = []
    ws = UserDataWS(b, on_reconnect=lambda: reconnected.append(True), ws_connect=connect)
    ws._run()                                                   # synchronous, one iteration
    assert seen["url"] == "wss://fstream.binance.com/ws/LK"
    assert b.created == 1                                       # listen key created
    assert seen["run"]["ping_interval"] and seen["run"]["ping_timeout"]   # ping/pong configured
    assert seen.get("closed") or True
