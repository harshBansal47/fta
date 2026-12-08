"""Small data-only settings (no engine config, no secrets)."""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional, Sequence
import os

try:
    import tomllib
except Exception:  # pragma: no cover
    tomllib = None  # type: ignore


@dataclass(frozen=True)
class DataSettings:
    data_dir: str
    symbols: tuple[str, ...] = ("BTCUSDT",)
    rest_base_url: str = "https://fapi.binance.com"
    ws_url: str = "wss://fstream.binance.com"
    history_days: int = 30
    request_timeout_s: float = 30.0
    retry_budget_s: float = 120.0
    weight_budget_per_min: float = 1200.0
    proxy: Optional[str] = None
    mode: str = "all"  # all|ws|rest (independent processes)

    def __post_init__(self):
        object.__setattr__(self, "data_dir", str(Path(self.data_dir).expanduser().resolve()))
        object.__setattr__(self, "symbols", tuple(str(s).upper() for s in self.symbols))

    @property
    def ws_base(self) -> str:
        # KlineStream expects .ws_base
        return self.ws_url.rstrip("/")

    def log_summary(self) -> str:
        return f"data_dir={self.data_dir} symbols={','.join(self.symbols)} rest={self.rest_base_url} ws={self.ws_url}"


def _from_toml(path: Optional[str]) -> dict:
    if not path:
        return {}
    p = Path(path).expanduser()
    if not p.exists() or tomllib is None:
        return {}
    with p.open("rb") as f:
        data = tomllib.load(f)
    # accept top-level or [data] table
    if isinstance(data.get("data"), dict):
        data = data["data"]
    return dict(data)


def _from_env(env: Optional[dict] = None) -> dict:
    e = os.environ if env is None else env
    out = {}
    mapping = {
        "FTA_DATA_DIR": ("data_dir", str),
        "FTA_DATA_SYMBOLS": ("symbols", lambda v: tuple(x.strip() for x in str(v).split(",") if x.strip())),
        "FTA_DATA_REST_BASE_URL": ("rest_base_url", str),
        "FTA_DATA_WS_URL": ("ws_url", str),
        "FTA_DATA_HISTORY_DAYS": ("history_days", int),
        "FTA_DATA_REQUEST_TIMEOUT_S": ("request_timeout_s", float),
        "FTA_DATA_RETRY_BUDGET_S": ("retry_budget_s", float),
        "FTA_DATA_WEIGHT_BUDGET_PER_MIN": ("weight_budget_per_min", float),
        "FTA_DATA_PROXY": ("proxy", str),
    }
    for k, (name, cast) in mapping.items():
        if k in e and e[k] != "":
            out[name] = cast(e[k])
    return out


def _from_cli(argv: Optional[Sequence[str]]) -> dict:
    # minimal: --data-dir, --symbols, --rest-base-url, --ws-url, --history-days,
    # --request-timeout-s, --retry-budget-s, --weight-budget-per-min, --proxy, --config
    if not argv:
        return {}
    out = {}
    it = iter(argv)
    for tok in it:
        if tok in ("--config", "-c"):
            out["_config"] = next(it, None)
            continue
        if not tok.startswith("--"):
            continue
        key = tok[2:].replace("-", "_")
        val = next(it, None)
        if val is None:
            continue
        if key == "symbols":
            out["symbols"] = tuple(x.strip() for x in val.split(",") if x.strip())
        elif key in ("history_days",):
            out[key] = int(val)
        elif key in ("request_timeout_s", "retry_budget_s", "weight_budget_per_min"):
            out[key] = float(val)
        elif key in ("data_dir", "rest_base_url", "ws_url", "proxy"):
            out[key] = val
    return out


def load_data_settings(*, argv: Optional[Sequence[str]] = None, env: Optional[dict] = None,
                       toml_path: Optional[str] = None) -> DataSettings:
    """Load order: CLI > env (FTA_DATA_*) > TOML > defaults."""
    cli = _from_cli(argv)
    cfg_path = cli.pop("_config", None) or toml_path or (os.environ if env is None else env).get("FTA_DATA_CONFIG")
    file_cfg = _from_toml(cfg_path)
    env_cfg = _from_env(env)
    merged = {}
    merged.update(file_cfg)
    merged.update(env_cfg)
    merged.update(cli)
    if "data_dir" not in merged or not merged["data_dir"]:
        merged["data_dir"] = "./data"
    # normalize symbols from string
    syms = merged.get("symbols")
    if isinstance(syms, str):
        merged["symbols"] = tuple(x.strip() for x in syms.split(",") if x.strip())
    return DataSettings(**{k: v for k, v in merged.items() if k in DataSettings.__dataclass_fields__})
