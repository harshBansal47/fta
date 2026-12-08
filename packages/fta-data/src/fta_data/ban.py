"""Shared REST ban file (cross-process)."""
from __future__ import annotations

import json
import os
import time
from typing import Optional


def ban_path(data_dir: str) -> str:
    return os.path.join(data_dir, "rest_ban.json")


def write_ban(data_dir: str, banned_until: float, reason: str = "") -> None:
    path = ban_path(data_dir)
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp = path + ".tmp"
    obj = {"banned_until": float(banned_until), "reason": reason, "ts": time.time()}
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)
        f.flush(); os.fsync(f.fileno())
    os.replace(tmp, path)


def read_ban(data_dir: str) -> Optional[dict]:
    try:
        with open(ban_path(data_dir), "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def is_banned(data_dir: str, now: Optional[float] = None) -> tuple[bool, Optional[dict]]:
    b = read_ban(data_dir)
    if not b:
        return False, None
    until = float(b.get("banned_until", 0) or 0)
    t = time.time() if now is None else float(now)
    return until > t, b
