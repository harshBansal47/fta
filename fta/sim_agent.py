"""TEMPORARY isolated simulated trading-intelligence provider.

Stands in for an external Agent Model API for verification only. It implements the
EXISTING `fta.agent.Agent` contract (`review(packet) -> dict`) and returns valid
responses per `fta.decision.validate_decision`, derived FROM the packet -- NOT
hardcoded successes. It has NO order/risk authority: `run_agent` validates +
`RiskManager` has final veto + execution still requires confirmed stop. Anything
unknown/invalid should be rejected downstream; it never fabricates a trade.

A future real model API can replace this class behind the same `review` boundary.
"""
from __future__ import annotations

from typing import Callable, Optional


class SimulatedAgent:
    """Deterministic temporary agent. `mode` selects behavior for testing fallbacks."""

    def __init__(self, mode: str = "enter", *, skill_id: Optional[str] = None,
                 reason: str = "simulated agent", overrides: Optional[dict] = None,
                 on_review: Optional[Callable[[dict], None]] = None):
        self.mode = mode
        self.skill_id = skill_id
        self.reason = reason
        self.overrides = overrides or {}
        self.on_review = on_review
        self.calls = 0
        self.last_packet = None

    def review(self, packet: dict) -> dict:
        self.calls += 1
        self.last_packet = packet
        if self.on_review:
            self.on_review(packet)
        if self.mode == "raise_timeout":
            raise TimeoutError("simulated agent API timeout")
        if self.mode == "raise_error":
            raise RuntimeError("simulated agent API error")
        if self.mode == "non_json":
            return "not-a-dict"
        if self.mode == "stand_aside":
            return {"action": "skip", "reason": self.reason or "insufficient_evidence"}

        proposal = packet.get("proposal") or None
        # management events (open position): conservative hold; no new entry; can't widen
        if proposal is None and packet.get("side") is not None and packet.get("stop") is not None:
            if self.mode == "tighten_stop":
                return {"action": "tighten_stop", "stop_price": self._tighter(packet), "reason": self.reason}
            if self.mode == "exit":
                return {"action": "exit", "reason": self.reason}
            return {"action": "hold", "reason": self.reason}

        # candidate events: schema-valid 'enter' INSIDE proposal when genuinely matching; else stand_aside
        if self.mode in ("enter", "advisory_enter") and proposal is not None:
            d = {
                "action": "enter",
                "side": proposal.get("side"),
                "confidence": 0.66,
                "reason": self.reason or "simulated: proposal matches; verifying engine path",
                "notes_for_log": "simulated temporary agent; not a real model",
            }
            if self.skill_id is not None:
                d["skill_id"] = self.skill_id
            # never enlarge/widen/change target/fixed-layer: no extra keys; stop only tighten (we omit -> proposal stop)
            d.update({k: v for k, v in self.overrides.items() if k in
                      ("side", "confidence", "reason", "stop_price", "notes_for_log", "skill_id", "target_price")})
            return d

        return {"action": "skip", "reason": "no_suitable_opportunity"}

    @staticmethod
    def _tighter(packet: dict):
        sgn = 1 if packet.get("side") == "long" else -1
        stop = float(packet.get("stop", 0.0))
        px = float(packet.get("price", packet.get("entry", 0.0)) or 0.0)
        return stop + sgn * abs(stop - px) * 0.5 if px else stop + sgn * 1e-9
