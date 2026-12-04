"""OPTIONAL local secrets store — **separate from trading config** (NOT `fta.config.Config`,
NOT `fta_config.json`, NOT the Inputs page, NOT notes/logs/messages, NOT agent-reachable).

The user's request: enter Binance keys ONCE per environment and never re-type them. This
is the safe form of it:

- keys live in a **separate** JSON file `fta_secrets.json` (or `FTA_SECRETS_PATH`), gitignored,
- file is written with permissions **0600** (owner read/write only),
- **testnet and live keys are stored separately** (`BINANCE_TESTNET_*` / `BINANCE_LIVE_*`),
  so flipping the testnet toggle in the GUI switches credentials with the endpoint,
- legacy `BINANCE_API_KEY`/`BINANCE_API_SECRET` still work as a fallback for either mode,
- allow-listed names only; nothing else can be smuggled in,
- **never** returned by any API/`public_view`, **never** logged, **never** in notes,
  **never** persisted into `fta_config.json`, **never** sent to the agent, **never** committed,
- env-only usage (set env vars yourself) still works exactly as before.

Key hygiene is unchanged: trade-permission-only, no withdrawals, IP-whitelist.
"""
from __future__ import annotations

import json
import os
import stat

# canonical file/env names. Mode-specific keys take precedence over the legacy pair.
LEGACY_SECRETS = ("BINANCE_API_KEY", "BINANCE_API_SECRET")
MODE_SECRETS = {
    "testnet": ("BINANCE_TESTNET_API_KEY", "BINANCE_TESTNET_API_SECRET"),
    "live": ("BINANCE_LIVE_API_KEY", "BINANCE_LIVE_API_SECRET"),
}
SECRET_KEYS = LEGACY_SECRETS + tuple(k for pair in MODE_SECRETS.values() for k in pair)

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


def _mode_names(testnet: bool | None) -> tuple[str, str]:
    if testnet is None:
        return LEGACY_SECRETS
    return MODE_SECRETS["testnet" if testnet else "live"]


def load_secrets(path: str | None = None, env: dict | None = None,
                 key_env: str = "BINANCE_API_KEY", sec_env: str = "BINANCE_API_SECRET",
                 testnet: bool | None = None) -> list[str]:
    """Populate `env` (default os.environ) for the requested mode.

    `testnet=None` keeps the legacy behaviour (generic pair only). With `testnet=True/False`
    the mode-specific file keys are used, falling back to the legacy pair. `setdefault`:
    existing env vars always win. Returns NAMES set (never values).
    """
    target = os.environ if env is None else env
    raw = _read_raw(secrets_path(path))
    file_keys = _mode_names(testnet)
    names_set = []
    for i, env_key in enumerate((key_env, sec_env)):
        val = raw.get(file_keys[i]) or raw.get(LEGACY_SECRETS[i])
        if isinstance(val, str) and val.strip() and env_key not in target:
            target[env_key] = val
            names_set.append(env_key)
        elif target.get(env_key):
            names_set.append(env_key)
    return names_set


def resolve_secrets(path: str | None = None, *, testnet: bool | None = None,
                    key_env: str = "BINANCE_API_KEY", sec_env: str = "BINANCE_API_SECRET",
                    env: dict | None = None) -> tuple[str, str]:
    """Return (key, secret) for a mode WITHOUT mutating the environment.

    Precedence: mode-specific env > mode-specific file > generic env > legacy file.
    This lets a running process switch modes cleanly (stale generic env values from an
    earlier mode cannot override the newly selected mode's keys).
    """
    target = os.environ if env is None else env
    raw = _read_raw(secrets_path(path))
    if testnet is None:
        mode_env = None
        file_keys = LEGACY_SECRETS
    else:
        mode = "testnet" if testnet else "live"
        mode_env = MODE_SECRETS[mode]
        file_keys = mode_env
    out = []
    for i, generic_env in enumerate((key_env, sec_env)):
        val = ""
        if mode_env and target.get(mode_env[i]):
            val = target[mode_env[i]]
        elif raw.get(file_keys[i]):
            val = raw[file_keys[i]]
        elif target.get(generic_env):
            val = target[generic_env]
        elif raw.get(LEGACY_SECRETS[i]):
            val = raw[LEGACY_SECRETS[i]]
        out.append(str(val).strip() if isinstance(val, str) else "")
    return out[0], out[1]


def save_secrets(values: dict, path: str | None = None) -> list[str]:
    """Write allow-listed secrets to the local file (chmod 600). Returns NAMES stored. Never logs values."""
    p = secrets_path(path)
    raw = _read_raw(p)
    for key in SECRET_KEYS:
        if key in values and isinstance(values[key], str) and values[key].strip():
            raw[key] = values[key]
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
           sec_env: str = "BINANCE_API_SECRET",
           testnet: bool | None = None) -> dict:
    """Presence ONLY — never reveal key material."""
    target = os.environ if env is None else env
    raw = _read_raw(secrets_path(path))
    out = {"path": secrets_path(path), "secret_keys": list(SECRET_KEYS),
           "active_mode": ("testnet" if testnet else "live") if testnet is not None else None}
    # legacy top-level fields (backwards compatible with older dashboard/tests)
    for key, env_name in zip(LEGACY_SECRETS, (key_env, sec_env)):
        in_env = bool(target.get(env_name))
        in_file = bool(isinstance(raw.get(key), str) and raw.get(key).strip())
        out[key.lower() + "_present"] = in_env or in_file
        out[key.lower() + "_source"] = "env" if in_env else ("file" if in_file else "none")
    # per-mode view: own saved keys + effective availability (legacy/env fallback included)
    out["modes"] = {}
    for mode, (key_file, sec_file) in MODE_SECRETS.items():
        out["modes"][mode] = {
            "own_api_key_saved": bool(isinstance(raw.get(key_file), str) and raw.get(key_file).strip()),
            "own_api_secret_saved": bool(isinstance(raw.get(sec_file), str) and raw.get(sec_file).strip()),
            "api_key_present": bool(target.get(key_file) or raw.get(key_file)
                                    or target.get(key_env) or raw.get(LEGACY_SECRETS[0])),
            "api_secret_present": bool(target.get(sec_file) or raw.get(sec_file)
                                       or target.get(sec_env) or raw.get(LEGACY_SECRETS[1])),
        }
    return out
