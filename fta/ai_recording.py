"""Append-only JSONL recorder for AI analyst requests/responses/outcomes.

No DB schema change; no keys are stored. Each line is one event so shadow mode,
rejections and later outcomes can be compared chronologically without look-ahead.
"""
from __future__ import annotations

import json
import os
import threading
import time
from typing import Optional


class AIRecorder:
    def __init__(self, path: Optional[str] = None):
        self.path = path
        self._lock = threading.Lock()

    def record(self, event: str, **fields) -> dict:
        if not self.path:
            return {"recorded": False}
        row = {"ts": time.time(), "event": event, **fields}
        try:
            d = os.path.dirname(os.path.abspath(self.path))
            if d:
                os.makedirs(d, exist_ok=True)
            with self._lock:
                with open(self.path, "a", encoding="utf-8") as f:
                    f.write(json.dumps(row, sort_keys=True, default=str) + "\n")
            return {"recorded": True}
        except OSError:
            return {"recorded": False}

    @staticmethod
    def read(path: str) -> list:
        out = []
        if not os.path.exists(path):
            return out
        with open(path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line:
                    try:
                        out.append(json.loads(line))
                    except ValueError:
                        continue
        return out
