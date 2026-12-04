"""Alerts (appended requirement 7.8). Desktop notifications for critical events.

Kinds: reconciliation mismatch, stop placement failure, daily loss limit, kill switch,
data gaps, skill auto-rollback. Sink injectable (print default; wire to desktop notifier in UI).
"""
from __future__ import annotations

from typing import Callable, List

KINDS = {"reconciliation_mismatch", "stop_placement_failure", "daily_loss_limit", "kill_switch",
         "data_gap", "skill_auto_rollback", "order_placement_error", "ws_down", "unexpected_position", "exchange_triggered_close"}


class Alerts:
    def __init__(self, sink: Callable[[str, str], None] = None):
        if sink is None:
            from fta.log import error
            sink = lambda kind, msg: error(f"ALERT {kind}: {msg}")
        self.sink = sink
        self.history: List[tuple] = []

    def emit(self, kind: str, message: str):
        kind = kind if kind in KINDS else "unexpected_position"
        self.history.append((kind, message))
        self.sink(kind, message)

    # convenience
    def reconciliation_mismatch(self, msg): self.emit("reconciliation_mismatch", msg)
    def stop_placement_failure(self, msg): self.emit("stop_placement_failure", msg)
    def daily_loss_limit(self, msg): self.emit("daily_loss_limit", msg)
    def kill_switch(self, msg): self.emit("kill_switch", msg)
    def data_gap(self, msg): self.emit("data_gap", msg)
    def skill_auto_rollback(self, msg): self.emit("skill_auto_rollback", msg)
