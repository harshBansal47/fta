import json
from fastapi.testclient import TestClient

def test_gui_web_offline_all_endpoints():
    from fta.gui import create_gui_app
    c = TestClient(create_gui_app(skills_root="skills", memory_db=":memory:"))
    r = c.get("/"); assert r.status_code == 200 and "Futures Trading Agent" in r.text
    s = c.get("/api/status"); assert s.status_code == 200 and s.json()["account"]["leverage"] == 20
    assert c.get("/api/config").json()["leverage"] == 20
    assert c.get("/api/stoploss").json()["leverage"] == 20
    assert c.get("/api/validate").json()["ok"] in (True, False)
    assert isinstance(c.get("/api/skills").json(), list)
    assert isinstance(c.get("/api/memory").json(), dict)
    assert isinstance(c.get("/api/alerts").json(), list)
    assert c.get("/api/pnl").json()["note"].startswith("offline")
    k = c.post("/api/kill_switch"); assert k.status_code == 200 and k.json()["ok"]


def test_runner_start_requires_startup_check_success():
    class StartupStub:
        def startup_checks(self):
            return {"ok": False, "problems": ["missing exchange confirmation"],
                    "reconciliation_issues": ["stale position"]}

    from fta.config import Config
    from fta.gui import create_gui_app
    c = TestClient(create_gui_app(app=StartupStub(), cfg=Config(), skills_root="skills",
                                  memory_db=":memory:", config_path=":memory:"))
    r = c.post("/api/runner/start")
    assert r.status_code == 200
    body = r.json()
    assert body["ok"] is False and body["reason"] == "startup_failed"
    assert "missing exchange confirmation" in body["problems"]


def test_runner_data_readiness_requires_recent_healthy_candles_and_ws():
    from types import SimpleNamespace
    from fta.config import Config
    from fta.gui import _runner_data_readiness

    class Book:
        need = 200
        healthy = True
        def snapshot_1m(self):
            return [SimpleNamespace(t=934) for _ in range(self.need)]
        def data_healthy(self):
            return self.healthy

    frames = {tf: object() for tf in ("1m", "5m", "15m", "1h", "4h", "1w")}
    ws = SimpleNamespace(connected=True, last_msg_ts=999)
    book = Book()
    result = _runner_data_readiness(book, ws, frames, blocking_gaps=False,
                                    cfg=Config(), history_ready=True, now=1000)
    assert result["ready"] and result["latest_candle_age_s"] == 6
    assert result["candles_loaded"] == result["candles_required"] == 200
    result = _runner_data_readiness(book, ws, frames, blocking_gaps=False,
                                    cfg=Config(), history_ready=False, now=1000)
    assert not result["ready"] and result["reason"] == "historical_data_incomplete"

    ws.connected = False
    result = _runner_data_readiness(book, ws, frames, blocking_gaps=False,
                                    cfg=Config(), history_ready=True, now=1000)
    assert not result["ready"] and result["reason"] == "waiting_for_ws"

    ws.connected = True
    book.healthy = False
    result = _runner_data_readiness(book, ws, frames, blocking_gaps=False,
                                    cfg=Config(), history_ready=True, now=1000)
    assert not result["ready"] and result["reason"] == "unhealthy_candles"


def test_dashboard_environment_switch(tmp_path):
    from fta.gui import create_gui_app
    c = TestClient(create_gui_app(skills_root="skills", memory_db=":memory:",
                                  config_path=str(tmp_path / "cfg.json")))
    assert 'id="envToggle"' in c.get("/").text
    j = c.get("/api/inputs").json()
    assert all(f["name"] != "testnet" for s in j["sections"] for f in s["fields"])
    r = c.post("/api/environment", json={"testnet": False})
    assert r.json()["ok"] and r.json()["mode"] == "LIVE"
    assert c.get("/api/config").json()["testnet"] is False
    assert json.loads((tmp_path / "cfg.json").read_text())["testnet"] is False
    r = c.post("/api/environment", json={"testnet": True})
    assert r.json()["ok"] and r.json()["mode"] == "TESTNET"
    assert c.get("/api/config").json()["testnet"] is True
    assert c.post("/api/environment", json={"testnet": "maybe"}).json()["ok"] is False


def test_dashboard_post_helper_supports_json_body():
    from pathlib import Path
    from fta import gui
    html = Path(gui.__file__).with_name("dashboard.html").read_text()
    assert "function post(p,body)" in html          # env toggle must send {testnet: bool}
    assert 'account:{leverage:20,margin_mode:"isolated"}' in html  # initial render must not abort before status polling
    inputs = Path(gui.__file__).with_name("inputs.html").read_text()
    assert 'typeof r.config.testnet==="boolean"' in inputs  # missing mode must not be presented as LIVE


def test_environment_get_switch(tmp_path):
    from fta.gui import create_gui_app
    c = TestClient(create_gui_app(skills_root="skills", memory_db=":memory:",
                                  config_path=str(tmp_path / "cfg.json")))
    assert c.get("/api/environment").json()["mode"] == "TESTNET"
    r = c.get("/api/environment?testnet=false")
    assert r.json()["ok"] and r.json()["mode"] == "LIVE"
    assert c.get("/api/environment").json()["mode"] == "LIVE"
