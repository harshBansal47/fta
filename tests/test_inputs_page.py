"""Standalone Inputs page: separate page, sections, config-backed defaults, set-before-start."""
import dataclasses
import json

import pytest

from fta.config import Config, ConfigError
from fta.inputs_spec import (
    SECTIONS, READ_ONLY_FIELDS, apply_overrides, inputs_schema, _ALL_FIELDS, _SECTION_FIELDS,
    CREDENTIAL_FIELDS,
)


# ---------------- schema ----------------

def test_every_config_field_in_exactly_one_section():
    assert _SECTION_FIELDS and len(_SECTION_FIELDS) == len(set(_SECTION_FIELDS))
    # two env-name fields are hidden from the UI; two write-only credential pseudo-fields stand in
    assert set(CREDENTIAL_FIELDS) <= set(_SECTION_FIELDS)
    assert set(n for n in _SECTION_FIELDS if n not in CREDENTIAL_FIELDS) == _ALL_FIELDS - {"api_key_env", "api_secret_env", "testnet", "paper_trading"}
    assert _ALL_FIELDS == {f.name for f in dataclasses.fields(Config)}


def test_sections_group_related_entries():
    ids = [s[0] for s in SECTIONS]
    assert len(ids) == len(set(ids)) and len(ids) >= 5
    # representative grouping sanity
    sec = {s[0]: set(s[3]) for s in SECTIONS}
    # simple view: the few relevant inputs, grouped by purpose
    assert {"symbols"} == sec["basic_market"]
    assert {"total_capital", "margin_per_trade"} == sec["basic_money"]
    assert {"ui_stop_pct", "max_positions", "daily_loss_limit_pct", "max_daily_loss_action"} == sec["basic_risk"]
    assert {"agent_enabled", "daily_api_budget_usd"} == sec["basic_agent"]
    assert {"position_mode"} == sec["basic_fixed"]
    assert {"leverage", "margin_mode"} == sec["basic_account"]
    assert sum(len(sec[k]) for k in sec if k.startswith("basic_")) <= 15
    assert {"risk_per_trade_pct", "max_margin_fraction", "max_same_side"} <= sec["position_sizing"]
    assert {"agent_advisory_mode", "max_llm_calls_per_day", "routine_model"} <= sec["agent_layer"]
    assert {"stop_atr_mult", "target_atr_mult", "min_adx"} <= sec["rule_engine"]
    assert {"min_rr", "taker_fee", "maker_fee"} <= sec["fees_costs"]


def test_schema_defaults_come_from_config_and_are_json_safe():
    schema = inputs_schema(Config())
    flat = {f["name"]: f for s in schema for f in s["fields"]}
    assert flat["total_capital"]["value"] == Config().total_capital == 1000.0
    assert flat["total_capital"]["default"] == 1000.0
    assert flat["leverage"]["value"] == 20 and not flat["leverage"]["read_only"]
    assert flat["margin_mode"]["value"] == "isolated" and not flat["margin_mode"]["read_only"]
    assert flat["position_mode"]["value"] == "one_way" and flat["position_mode"]["read_only"]
    assert flat["kill_switch"]["read_only"]
    assert flat["symbols"]["value"] == "BTCUSDT"
    assert flat["atr_ratio_range"]["value"] == "0.5,3.0"
    assert json.dumps(schema)                       # no inf/nan


def test_read_only_fields_rejected():
    cfg = Config()
    for name in READ_ONLY_FIELDS:
        new, problems = apply_overrides(cfg, {name: "x"})
        assert new is None and any("read-only" in p or "read_only" in p for p in problems), name


def test_cannot_weaken_fixed_safety():
    cfg = Config()
    for payload in ({"position_mode": "hedge"}, {"kill_switch": True}, {"exchange": "x"},
                    {"leverage": 4}, {"leverage": 101}, {"margin_mode": "hedge"}):
        new, problems = apply_overrides(cfg, payload)
        assert new is None and problems, payload
    # leverage/margin are human-editable and validated; agent skills still cannot touch them
    new, problems = apply_overrides(cfg, {"leverage": 50, "margin_mode": "cross"})
    assert new is not None and not problems and new.leverage == 50 and new.margin_mode == "cross"
    new.validate_consistency()


# ---------------- apply_overrides ----------------

def test_apply_builds_new_validated_config_original_untouched():
    cfg = Config()
    new, problems = apply_overrides(cfg, {
        "total_capital": "2500", "margin_per_trade": 100, "symbols": "BTCUSDT, ethusdt",
        "agent_enabled": True, "max_positions": "3", "min_score": "0.6",
    })
    assert not problems and new is not None
    assert cfg.total_capital == 1000.0                 # original frozen cfg unchanged
    assert new.total_capital == 2500.0 and new.margin_per_trade == 100.0
    assert new.symbols == ("BTCUSDT", "ethusdt")
    assert new.agent_enabled is True and new.max_positions == 3 and new.min_score == 0.6
    assert new.leverage == 20 and new.margin_mode == "isolated"
    new.validate_consistency()


def test_unknown_field_rejected_nothing_applied():
    new, problems = apply_overrides(Config(), {"total_capital": 2000, "bogus": 1})
    assert new is None and any("unknown" in p for p in problems)


def test_type_coercion_and_bad_values_rejected():
    cfg = Config()
    assert apply_overrides(cfg, {"max_positions": 1.5})[0] is None
    assert apply_overrides(cfg, {"total_capital": "abc"})[0] is None
    assert apply_overrides(cfg, {"agent_enabled": "notabool"})[0] is None
    assert apply_overrides(cfg, {"atr_ratio_range": "1,2,3"})[0] is None
    assert apply_overrides(cfg, {"skill_bounds": "{not json"})[0] is None
    ok, _ = apply_overrides(cfg, {"agent_enabled": "true", "testnet": "false", "total_capital": "1500"})
    assert ok.agent_enabled is True and ok.testnet is False and ok.total_capital == 1500.0


def test_empty_and_null_keep_current():
    cfg = Config()
    for empty in ("", "   ", None):
        new, problems = apply_overrides(cfg, {"total_capital": empty})
        assert not problems and new.total_capital == cfg.total_capital


def test_skill_bounds_and_pairs_round_trip():
    cfg = Config()
    new, problems = apply_overrides(cfg, {"skill_bounds": json.dumps({"min_score": [0.5, 0.9]}),
                                          "atr_ratio_range": "0.4,2.5"})
    assert not problems
    assert new.skill_bounds == {"min_score": [0.5, 0.9]}
    assert new.atr_ratio_range == (0.4, 2.5)


def test_consistency_enforced_reward_to_risk():
    # stop/target/min_rr mutually satisfiable; impossible combo rejected, nothing applied
    new, problems = apply_overrides(Config(), {"stop_atr_mult": 1.5, "target_atr_mult": 2.0})
    assert new is None and problems
    with pytest.raises(ConfigError):
        Config(stop_atr_mult=1.5, target_atr_mult=2.0)


def test_ui_validation_enforced_margin_within_capital():
    new, problems = apply_overrides(Config(), {"margin_per_trade": 999999})
    assert new is None and problems


def test_persist_round_trip(tmp_path):
    cfg = Config()
    new, problems = apply_overrides(cfg, {"total_capital": 4242, "agent_enabled": True})
    assert not problems
    p = tmp_path / "cfg.json"
    new.save(str(p))
    loaded = Config.from_file(str(p))
    assert loaded.total_capital == 4242.0 and loaded.agent_enabled is True
    assert loaded == new


# ---------------- FastAPI interface ----------------

def _client(tmp_path, app=None):
    from fastapi.testclient import TestClient
    from fta.gui import create_gui_app
    return TestClient(create_gui_app(app=app, skills_root="skills", memory_db=":memory:",
                                     config_path=str(tmp_path / "cfg.json")))


def test_separate_inputs_page_and_link(tmp_path):
    c = _client(tmp_path)
    r = c.get("/inputs"); assert r.status_code == 200 and "Inputs" in r.text and "Save" in r.text
    assert "/inputs" in c.get("/").text                         # linked from dashboard


def test_api_inputs_schema_and_apply_and_persist(tmp_path):
    c = _client(tmp_path)
    j = c.get("/api/inputs").json()
    assert len(j["sections"]) >= 5
    n = sum(len(s["fields"]) for s in j["sections"]); assert n == len(_ALL_FIELDS) - 2  # testnet + paper_trading on dashboard
    assert j["config"]["leverage"] == 20

    r = c.post("/api/inputs", json={"values": {"total_capital": 5000, "margin_per_trade": 100,
                                               "symbols": "BTCUSDT,ETHUSDT", "agent_enabled": True}})
    body = r.json(); assert body["ok"] and not body["problems"]
    assert body["applied"]["total_capital"] == 5000.0
    # applied in-memory on subsequent reads
    assert c.get("/api/config").json()["total_capital"] == 5000.0
    assert c.get("/api/inputs").json()["config"]["agent_enabled"] is True
    # persisted to disk
    saved = json.loads((tmp_path / "cfg.json").read_text())
    assert saved["total_capital"] == 5000.0 and saved["symbols"] == ["BTCUSDT", "ETHUSDT"]
    assert saved["leverage"] == 20 and saved["margin_mode"] == "isolated"


def test_api_inputs_rejects_without_applying(tmp_path):
    c = _client(tmp_path)
    before = c.get("/api/config").json()
    for values in ({"leverage": 4}, {"margin_mode": "hedge"}, {"bogus": 1}, {"total_capital": "nope"},
                   {"stop_atr_mult": 1.5, "target_atr_mult": 2.0}, {"margin_per_trade": 1e9}):
        r = c.post("/api/inputs", json={"values": values})
        assert r.json()["ok"] is False and r.json()["problems"], values
    assert c.get("/api/config").json() == before           # nothing applied on any problem
    assert not (tmp_path / "cfg.json").exists()            # nothing persisted


def test_start_applies_config_then_runs_startup_offline(tmp_path):
    c = _client(tmp_path)
    r = c.post("/api/inputs/start", json={"values": {"total_capital": 8000, "agent_enabled": True}})
    j = r.json()
    assert j["applied"] and j["config_path"].endswith("cfg.json")
    assert j["ok"] and (tmp_path / "cfg.json").exists()    # saved config before starting agent
    assert c.get("/api/config").json()["total_capital"] == 8000.0
    assert c.get("/api/config").json()["agent_enabled"] is True


def test_start_rejects_invalid_and_does_not_start(tmp_path):
    c = _client(tmp_path)
    r = c.post("/api/inputs/start", json={"values": {"margin_per_trade": 1e9}})
    j = r.json()
    assert j["ok"] is False and j["started"] is False and j["problems"]
    assert not (tmp_path / "cfg.json").exists()


def test_cold_reload_persisted_config(tmp_path):
    c = _client(tmp_path)
    assert c.post("/api/inputs", json={"values": {"total_capital": 7777, "min_score": 0.6}}).json()["ok"]
    c2 = _client(tmp_path)                                  # new instance, same config_path
    j = c2.get("/api/inputs").json()
    assert j["config"]["total_capital"] == 7777.0 and j["config"]["min_score"] == 0.6


def test_app_backed_start_syncs_app_and_startup_checks(tmp_path):
    from fta.app import Application
    from fta.risk import RiskManager

    class StubExec:
        def __init__(self, cfg): self.cfg = cfg; self.memory = None; self.b = None
        def ensure_one_way(self): return True
        def setup_symbol(self, s): return True
        def reconcile(self, known_symbols=None, stop_price_for=None, on_mismatch=None): return []
        def kill_switch(self): pass
        def emergency_flatten_all(self): pass

    cfg = Config(); app = Application(cfg, StubExec(cfg), risk=RiskManager(cfg))
    c = _client(tmp_path, app=app)
    r = c.post("/api/inputs/start", json={"values": {"total_capital": 3000, "agent_enabled": True}})
    j = r.json()
    assert j["ok"] and j["started"] and j["startup"]["ok"]
    assert app.cfg.total_capital == 3000.0 and app.cfg.agent_enabled is True
    assert app.risk.cfg.total_capital == 3000.0 and app.execution.cfg.total_capital == 3000.0
    assert app._started is True


def test_fixed_safety_unchanged_after_apply(tmp_path):
    c = _client(tmp_path)
    c.post("/api/inputs", json={"values": {"total_capital": 9000, "agent_enabled": True}})
    cfg = c.get("/api/config").json()
    assert cfg["leverage"] == 20 and cfg["margin_mode"] == "isolated"
    assert cfg["position_mode"] == "one_way" and cfg["kill_switch"] is False


def test_persistence_failure_does_not_apply_or_sync(tmp_path):
    missing_parent = tmp_path / "missing" / "cfg.json"
    from fastapi.testclient import TestClient
    from fta.gui import create_gui_app
    c = TestClient(create_gui_app(skills_root="skills", memory_db=":memory:",
                                  config_path=str(missing_parent)))
    before = c.get("/api/config").json()
    r = c.post("/api/inputs", json={"values": {"total_capital": 8000}})
    assert r.status_code == 200
    body = r.json()
    assert body["ok"] is False
    assert any("could not persist config" in problem for problem in body["problems"])
    assert c.get("/api/config").json() == before




def test_schema_levels_basic_first_advanced_rest():
    schema = inputs_schema(Config())
    levels = [s["level"] for s in schema]
    assert levels[:6] == ["basic"] * 6 and set(levels[6:]) == {"advanced"}
    basic = [f["name"] for s in schema if s["level"] == "basic" for f in s["fields"]]
    assert len(basic) == 12 and len(schema) > 5
    flat = {f["name"]: f for s in schema for f in s["fields"]}
    assert flat["ui_stop_pct"]["scale"] == 100 and flat["ui_stop_pct"]["unit"] == "% price"
    assert not flat["leverage"]["read_only"] and flat["max_positions"]["label"] == "Max open trades"


def test_stoploss_wider_than_liquidation_share_is_rejected():
    new, probs = apply_overrides(Config(), {"ui_stop_pct": 0.4})       # 40% price move, a unit mistake
    assert new is None and any("too wide" in p for p in probs)
    ok, probs = apply_overrides(Config(), {"ui_stop_pct": 0.004})
    assert ok is not None and not probs


def test_credentials_are_write_only_and_follow_testnet_toggle(tmp_path, monkeypatch):
    sp = tmp_path / "secrets.json"
    monkeypatch.setenv("FTA_SECRETS_PATH", str(sp))
    for name in ("BINANCE_API_KEY", "BINANCE_API_SECRET", "BINANCE_TESTNET_API_KEY",
                 "BINANCE_TESTNET_API_SECRET", "BINANCE_LIVE_API_KEY", "BINANCE_LIVE_API_SECRET"):
        monkeypatch.delenv(name, raising=False)
    c = _client(tmp_path)
    schema = c.get("/api/inputs").json()
    flat = {f["name"]: f for s in schema["sections"] for f in s["fields"]}
    assert flat["binance_api_key"]["write_only"] and flat["binance_api_key"]["secret"]
    assert flat["binance_api_key"]["value"] == "" and flat["binance_api_secret"]["value"] == ""

    body = {"values": {"total_capital": 2000, "binance_api_key": "TK", "binance_api_secret": "TS"}}
    r = c.post("/api/inputs", json=body)
    assert r.json()["ok"] is True
    raw = json.loads(sp.read_text())
    assert raw["BINANCE_TESTNET_API_KEY"] == "TK" and raw["BINANCE_TESTNET_API_SECRET"] == "TS"
    saved = json.loads((tmp_path / "cfg.json").read_text())
    for secret in ("TK", "TS"):
        assert secret not in json.dumps(saved) and secret not in r.text and secret not in c.get("/api/inputs").text

    # same two inputs store LIVE credentials when the toggle is OFF
    r = c.post("/api/inputs", json={"values": {"testnet": False,
                                              "binance_api_key": "LK", "binance_api_secret": "LS"}})
    assert r.json()["ok"] is True
    raw = json.loads(sp.read_text())
    assert raw["BINANCE_LIVE_API_KEY"] == "LK" and raw["BINANCE_LIVE_API_SECRET"] == "LS"
    assert c.get("/api/inputs").json()["config"]["testnet"] is False

    # invalid config: nothing applied and credentials are NOT saved
    r = c.post("/api/inputs", json={"values": {"leverage": 4, "binance_api_key": "BAD"}})
    assert r.json()["ok"] is False
    assert "BAD" not in json.dumps(json.loads(sp.read_text()))


def test_extract_credentials_uses_submitted_toggle():
    from fta.config import Config
    from fta.inputs_spec import extract_credentials
    assert extract_credentials(Config(), {"binance_api_key": "K"}) == {"BINANCE_TESTNET_API_KEY": "K"}
    assert extract_credentials(Config(), {"testnet": "false", "binance_api_key": "K"}) == {"BINANCE_LIVE_API_KEY": "K"}
