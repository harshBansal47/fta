"""OPTIONAL local secrets store — **separate from trading config** (NOT `fta.config.Config`,
NOT `fta_config.json`, NOT the Inputs page, NOT notes/logs/messages, NOT agent-reachable).

The user's request: enter Binance keys ONCE and don't re-type every start. This is the safe
form of it:

- keys live in a **separate** JSON file `fta_secrets.json` (or `FTA_SECRETS_PATH`), gitignored,
- file written with permissions **0600** (owner read/write only),
- read ONLY to populate `os.environ`; `BinanceBroker` still reads keys from **env**,
- **existing env vars take precedence** (`os.environ.setdefault`, never override),
- allow-listed secret keys only; nothing else can be smuggled in,
- **never** returned by any API/`public_view`, **never** logged, **never** in notes,
  **never** persisted into `fta_config.json`, **never** sent to the agent, **never** committed,
- can be removed any time; env-only usage (set env vars yourself) still works exactly as before.

Key hygiene is unchanged: trade-permission-only, no withdrawals, IP-whitelist, testnet first.
"""
from __future__ import annotations

import json
import os
import stat

# allow-listed secret env-var names this store may populate. NOTHING else.
SECRET_KEYS = ("BINANCE_API_KEY", "BINANCE_API_SECRET")

DEFAULT_SECRETS_PATH = "fta_secrets.json"


def secrets_path(path: str | None = None) -> str:
    return path or os.environ.get("FTA_SECRETS_PATH") or DEFAULT_SECRETS_PATH


def _read_raw(path: str) -> dict:
    try:
        with open(path) as f:
            data = json.load(f)
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def load_secrets(path: str | None = None, env: dict | None = None,
                 key_env: str = "BINANCE_API_KEY", sec_env: str = "BINANCE_API_SECRET") -> list[str]:
    """Populate `env` (default os.environ) from the local secrets file.

    File key is the canonical `BINANCE_API_KEY`/`BINANCE_API_SECRET`; it is exposed to the
    broker under `key_env`/`sec_env` (the configured env-var names). `setdefault`:
    **existing env vars always win; never override.** Returns NAMES set (never values).
    """
    target = os.environ if env is None else env
    p = secrets_path(path)
    raw = _read_raw(p)
    names_set = []
    pairs = (("BINANCE_API_KEY", key_env), ("BINANCE_API_SECRET", sec_env))
    for file_key, env_key in pairs:
        val = raw.get(file_key)
        if isinstance(val, str) and val.strip() and env_key not in target:
            target[env_key] = val
            names_set.append(env_key)
        elif target.get(env_key):
            names_set.append(env_key)
    return names_set


def save_secrets(values: dict, path: str | None = None) -> list[str]:
    """Write allow-listed secrets to the local file (chmod 600). Returns NAMES stored. Never logs values."""
    p = secrets_path(path)
    raw = _read_raw(p)
    stored = []
    for key in SECRET_KEYS:
        if key in values and isinstance(values[key], str) and values[key].strip():
            raw[key] = values[key]
            stored.append(key)
    # never persist anything outside the allow-list
    raw = {k: v for k, v in raw.items() if k in SECRET_KEYS}
    with open(p, "w") as f:
        json.dump(raw, f, indent=2)
    try:
        os.chmod(p, stat.S_IRUSR | stat.S_IWUSR)            # 0600
    except OSError:
        pass
    return sorted(k for k in raw if raw.get(k))


def clear_secret(key: str | None = None, path: str | None = None) -> list[str]:
    """Remove one allow-listed secret, or all. Returns remaining stored NAMES."""
    p = secrets_path(path)
    raw = _read_raw(p)
    if key is None:
        raw = {}
    else:
        raw.pop(key, None)
    with open(p, "w") as f:
        json.dump({k: v for k, v in raw.items() if k in SECRET_KEYS}, f, indent=2)
    try:
        os.chmod(p, stat.S_IRUSR | stat.S_IWUSR)
    except OSError:
        pass
    return sorted(k for k in raw if k in SECRET_KEYS and raw.get(k))


def status(path: str | None = None, env: dict | None = None,
           key_env: str = "BINANCE_API_KEY",
           sec_env: str = "BINANCE_API_SECRET") -> dict:
    """Presence ONLY — never reveal key material."""
    target = os.environ if env is None else env
    p = secrets_path(path)
    raw = _read_raw(p)
    out = {"path": p, "secret_keys": list(SECRET_KEYS)}
    for key, env_name in (("BINANCE_API_KEY", key_env), ("BINANCE_API_SECRET", sec_env)):
        in_env = bool(target.get(env_name))
        in_file = bool(isinstance(raw.get(key), str) and raw.get(key).strip())
        out[key.lower() + "_present"] = in_env or in_file
        out[key.lower() + "_source"] = "env" if in_env else ("file" if in_file else "none")
    return out
