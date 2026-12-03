from fastapi.testclient import TestClient

def test_gui_web_offline_all_endpoints():
    from fta.gui import create_gui_app
    c = TestClient(create_gui_app(skills_root="skills", memory_db=":memory:"))
    r = c.get("/"); assert r.status_code == 200 and "Futures Trading Agent" in r.text
    s = c.get("/api/status"); assert s.status_code == 200 and s.json()["fixed_safety"]["leverage"] == 20
    assert c.get("/api/config").json()["leverage"] == 20
    assert c.get("/api/stoploss").json()["leverage"] == 20
    assert c.get("/api/validate").json()["ok"] in (True, False)
    assert isinstance(c.get("/api/skills").json(), list)
    assert isinstance(c.get("/api/memory").json(), dict)
    assert isinstance(c.get("/api/alerts").json(), list)
    assert c.get("/api/pnl").json()["note"].startswith("offline")
    k = c.post("/api/kill_switch"); assert k.status_code == 200 and k.json()["ok"]
