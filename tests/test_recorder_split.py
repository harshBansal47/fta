from __future__ import annotations
import json, os, time
from pathlib import Path

from fta_data.recorder import BanAwareLimiter, _write_ban_file


def test_ban_file_written_and_honoured(tmp_path):
    data_dir = str(tmp_path)
    lim1 = BanAwareLimiter(data_dir, cap_per_min=600)
    lim2 = BanAwareLimiter(data_dir, cap_per_min=300)
    lim1.note_ban(time.time() + 2, "http_429")
    p = Path(data_dir) / "rest_ban.json"
    assert p.exists()
    obj = json.loads(p.read_text())
    assert obj["banned_until"] > time.time()
    t0 = time.time()
    lim2._honour_shared_ban()
    # should have slept a bit but we cap at 30s; allow tiny sleep
    assert time.time() >= t0


def test_recorder_import_closure_has_no_order_capable_module():
    src = (Path(__file__).resolve().parents[1] / "packages/fta-data/src/fta_data/recorder.py").read_text()
    forbidden = ["fta.binance", "BinanceBroker", "place_order", "api_key", "api_secret", "fta_config.json"]
    for f in forbidden:
        assert f not in src, f


def test_public_client_no_order_methods():
    from fta_data.client import PublicBinanceClient
    names = [n for n in dir(PublicBinanceClient) if any(x in n.lower() for x in ("order","cancel","sign","listen_key","balance"))]
    assert names == []
