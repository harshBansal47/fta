from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from fta_data.settings import DataSettings, load_data_settings
from fta_data.client import PublicBinanceClient


def test_data_settings_precedence_cli_over_env_over_toml(tmp_path):
    toml = tmp_path / "data.toml"
    toml.write_text("""[data]
data_dir = "from_toml"
symbols = ["BTCUSDT"]
rest_base_url = "https://toml.example"
ws_url = "wss://toml.example/ws"
history_days = 7
request_timeout_s = 11
retry_budget_s = 22
weight_budget_per_min = 333
proxy = "http://toml"
""")
    env = {
        "FTA_DATA_DIR": str(tmp_path / "envdir"),
        "FTA_DATA_SYMBOLS": "ETHUSDT",
        "FTA_DATA_REST_BASE_URL": "https://env.example",
        "FTA_DATA_WEIGHT_BUDGET_PER_MIN": "444",
    }
    argv = ["--config", str(toml), "--data-dir", str(tmp_path / "cli"), "--symbols", "SOLUSDT", "--weight-budget-per-min", "555"]
    s = load_data_settings(argv=argv, env=env)
    assert s.data_dir == str((tmp_path / "cli").resolve())
    assert s.symbols == ("SOLUSDT",)  # CLI wins over env
    assert s.rest_base_url == "https://env.example"  # env wins over toml
    assert s.ws_url == "wss://toml.example/ws"  # toml fallback
    assert s.history_days == 7
    assert s.request_timeout_s == 11.0
    assert s.retry_budget_s == 22.0
    assert s.weight_budget_per_min == 555.0  # CLI wins
    assert s.proxy == "http://toml"


def test_data_settings_defaults_public_no_keys():
    s = DataSettings(data_dir="./data")
    assert s.rest_base_url == "https://fapi.binance.com"
    assert "testnet" not in s.rest_base_url
    assert s.ws_url.startswith("wss://")
    # no secrets/keys fields
    for name in ("api_key", "api_secret", "key", "secret", "order", "paper"):
        assert not hasattr(s, name)


def test_public_client_has_no_order_methods():
    s = DataSettings(data_dir="./data")
    c = PublicBinanceClient(s)
    forbidden = [n for n in dir(c) if any(x in n.lower() for x in ("order", "cancel", "position", "leverage", "margin", "balance", "sign"))]
    assert forbidden == []


def test_fta_data_has_no_fta_config_import():
    root = Path(__file__).resolve().parents[1]
    src = root / "packages" / "fta-data" / "src" / "fta_data"
    bad = []
    for p in src.rglob("*.py"):
        txt = p.read_text()
        if "fta.config" in txt or "fta_config.json" in txt:
            bad.append(str(p))
    assert bad == []
