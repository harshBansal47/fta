"""Optional local, gitignored secrets store — separate from trading config; never leaked."""
import json, os, stat
from fta.secrets import (save_secrets, load_secrets, clear_secret, status, resolve_secrets,
                         SECRET_KEYS, DEFAULT_SECRETS_PATH)


def test_save_allowlist_0600_and_never_in_config(tmp_path):
    p = tmp_path / "secrets.json"
    stored = save_secrets({"BINANCE_API_KEY": "K", "BINANCE_API_SECRET": "S", "EVIL": "x", "leverage": "1"}, str(p))
    assert stored == ["BINANCE_API_KEY", "BINANCE_API_SECRET"]
    data = json.loads(p.read_text()); assert set(data) <= set(SECRET_KEYS)
    assert data["BINANCE_API_KEY"] == "K" and "EVIL" not in data
    assert (os.stat(p).st_mode & 0o777) == stat.S_IRUSR | stat.S_IWUSR   # 0600
    assert "fta_config.json" not in str(p)


def test_per_mode_keys_and_resolution(tmp_path, monkeypatch):
    p = tmp_path / "s.json"
    save_secrets({"BINANCE_TESTNET_API_KEY": "TK", "BINANCE_TESTNET_API_SECRET": "TS",
                  "BINANCE_LIVE_API_KEY": "LK", "BINANCE_LIVE_API_SECRET": "LS"}, str(p))
    for name in ("BINANCE_API_KEY", "BINANCE_API_SECRET", "BINANCE_TESTNET_API_KEY",
                 "BINANCE_TESTNET_API_SECRET", "BINANCE_LIVE_API_KEY", "BINANCE_LIVE_API_SECRET"):
        monkeypatch.delenv(name, raising=False)
    assert resolve_secrets(str(p), testnet=True) == ("TK", "TS")
    assert resolve_secrets(str(p), testnet=False) == ("LK", "LS")
    st = status(str(p), env={}, testnet=True)
    assert st["active_mode"] == "testnet"
    assert st["modes"]["testnet"]["api_key_present"] and st["modes"]["live"]["api_secret_present"]
    assert st["modes"]["testnet"]["own_api_key_saved"]
    assert "TK" not in json.dumps(st) and "LK" not in json.dumps(st) and "LS" not in json.dumps(st)
    # explicit env for a mode wins over the file, without affecting the other mode
    monkeypatch.setenv("BINANCE_LIVE_API_KEY", "ENV_LK")
    assert resolve_secrets(str(p), testnet=False)[0] == "ENV_LK"
    assert resolve_secrets(str(p), testnet=True)[0] == "TK"


def test_legacy_pair_falls_back_for_both_modes(tmp_path, monkeypatch):
    p = tmp_path / "s.json"
    save_secrets({"BINANCE_API_KEY": "K", "BINANCE_API_SECRET": "S"}, str(p))
    for name in ("BINANCE_API_KEY", "BINANCE_API_SECRET", "BINANCE_TESTNET_API_KEY",
                 "BINANCE_LIVE_API_KEY"):
        monkeypatch.delenv(name, raising=False)
    assert resolve_secrets(str(p), testnet=True) == ("K", "S")
    assert resolve_secrets(str(p), testnet=False) == ("K", "S")


def test_broker_switches_credentials_with_testnet(tmp_path, monkeypatch):
    from fta.config import Config
    from fta.binance import BinanceBroker
    from dataclasses import replace
    p = tmp_path / "s.json"
    save_secrets({"BINANCE_TESTNET_API_KEY": "TK", "BINANCE_TESTNET_API_SECRET": "TS",
                  "BINANCE_LIVE_API_KEY": "LK", "BINANCE_LIVE_API_SECRET": "LS"}, str(p))
    monkeypatch.setenv("FTA_SECRETS_PATH", str(p))
    for name in ("BINANCE_API_KEY", "BINANCE_API_SECRET", "BINANCE_TESTNET_API_KEY",
                 "BINANCE_TESTNET_API_SECRET", "BINANCE_LIVE_API_KEY", "BINANCE_LIVE_API_SECRET"):
        monkeypatch.delenv(name, raising=False)
    b = BinanceBroker(Config(testnet=True))
    assert (b.api_key, b.api_secret) == ("TK", "TS")
    b2 = BinanceBroker(Config(testnet=False))
    assert (b2.api_key, b2.api_secret) == ("LK", "LS")
    # same broker switched by GUI: endpoint + credentials together
    b.cfg = replace(b.cfg, testnet=False)
    b.refresh_credentials()
    assert (b.api_key, b.api_secret) == ("LK", "LS")


def test_load_setdefault_env_wins_and_returns_names_only(tmp_path):
    p = tmp_path / "s.json"; save_secrets({"BINANCE_API_KEY": "FILE_K", "BINANCE_API_SECRET": "FILE_S"}, str(p))
    env = {}
    names = load_secrets(str(p), env=env)
    assert env["BINANCE_API_KEY"] == "FILE_K" and env["BINANCE_API_SECRET"] == "FILE_S"
    assert "FILE_K" not in names and "FILE_S" not in names               # names, never values
    env2 = {"BINANCE_API_KEY": "ENV_K"}
    load_secrets(str(p), env=env2)
    assert env2["BINANCE_API_KEY"] == "ENV_K"                            # existing env always wins


def test_custom_env_names(tmp_path):
    p = tmp_path / "s.json"; save_secrets({"BINANCE_API_KEY": "K", "BINANCE_API_SECRET": "S"}, str(p))
    env = {}; load_secrets(str(p), env=env, key_env="MY_KEY", sec_env="MY_SEC")
    assert env["MY_KEY"] == "K" and env["MY_SEC"] == "S"


def test_status_presence_only_no_values(tmp_path):
    p = tmp_path / "s.json"; save_secrets({"BINANCE_API_KEY": "k123value", "BINANCE_API_SECRET": "s456value"}, str(p))
    st = status(str(p), env={})
    assert st["binance_api_key_present"] is True and st["binance_api_secret_present"] is True
    assert "k123value" not in json.dumps(st) and "s456value" not in json.dumps(st)


def test_clear(tmp_path):
    p = tmp_path / "s.json"; save_secrets({"BINANCE_API_KEY": "K", "BINANCE_API_SECRET": "S"}, str(p))
    assert clear_secret("BINANCE_API_KEY", str(p)) == ["BINANCE_API_SECRET"]
    assert clear_secret(None, str(p)) == [] and json.loads(p.read_text()) == {}


def test_gui_write_only_secrets(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from fta.gui import create_gui_app
    sp = tmp_path / "secrets.json"
    monkeypatch.setenv("FTA_SECRETS_PATH", str(sp))
    monkeypatch.delenv("BINANCE_API_KEY", raising=False); monkeypatch.delenv("BINANCE_API_SECRET", raising=False)
    c = TestClient(create_gui_app(skills_root="skills", memory_db=":memory:", config_path=str(tmp_path / "cfg.json")))
    r = c.post("/api/secrets", json={"binance_api_key": "KEYX", "binance_api_secret": "SECY"})
    assert r.json()["ok"] and "KEYX" not in r.text and "SECY" not in r.text
    assert json.loads(sp.read_text())["BINANCE_API_KEY"] == "KEYX"
    # never in trading config
    assert not (tmp_path / "cfg.json").exists() or "KEYX" not in (tmp_path / "cfg.json").read_text()
    # status presence only, no GET of values
    assert "KEYX" not in c.get("/api/secrets/status").text and "SECY" not in c.get("/api/secrets/status").text
    assert c.get("/api/secrets").status_code == 405 or c.get("/api/secrets").status_code == 404
    # not a Config field; rejected by apply_overrides
    assert c.post("/api/inputs", json={"values": {"api_key": "X", "api_secret": "Y"}}).json()["ok"] is False
    # not in Inputs page output
    assert "KEYX" not in c.get("/api/inputs").text and "SECY" not in c.get("/api/inputs").text


def test_gui_separate_testnet_live_credentials(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from fta.gui import create_gui_app
    sp = tmp_path / "secrets.json"
    monkeypatch.setenv("FTA_SECRETS_PATH", str(sp))
    for name in ("BINANCE_API_KEY", "BINANCE_API_SECRET", "BINANCE_TESTNET_API_KEY",
                 "BINANCE_TESTNET_API_SECRET", "BINANCE_LIVE_API_KEY", "BINANCE_LIVE_API_SECRET"):
        monkeypatch.delenv(name, raising=False)
    c = TestClient(create_gui_app(skills_root="skills", memory_db=":memory:",
                                  config_path=str(tmp_path / "cfg.json")))
    r = c.post("/api/secrets", json={"binance_testnet_api_key": "TKEY",
                                     "binance_testnet_api_secret": "TSEC",
                                     "binance_live_api_key": "LKEY",
                                     "binance_live_api_secret": "LSEC"})
    assert r.json()["ok"] is True
    raw = json.loads(sp.read_text())
    assert raw["BINANCE_TESTNET_API_KEY"] == "TKEY" and raw["BINANCE_LIVE_API_KEY"] == "LKEY"
    st = c.get("/api/secrets/status").json()
    assert st["modes"]["testnet"]["api_key_present"] and st["modes"]["live"]["api_key_present"]
    for secret in ("TKEY", "TSEC", "LKEY", "LSEC"):
        assert secret not in json.dumps(st)
    # clearing only testnet leaves live intact
    c.post("/api/secrets/clear", json={"key": "BINANCE_TESTNET_API_KEY"})
    c.post("/api/secrets/clear", json={"key": "BINANCE_TESTNET_API_SECRET"})
    raw = json.loads(sp.read_text())
    assert "BINANCE_TESTNET_API_KEY" not in raw and raw["BINANCE_LIVE_API_SECRET"] == "LSEC"
