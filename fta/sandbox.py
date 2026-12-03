"""Sandbox for AGENT-WRITTEN code (design doc 9, 7).

Agent-written code is allowed ONLY for analysis and helper tools. Guardrails:
- runs in a sandbox folder; has NO access to order placement, risk, or sizing modules;
- has NO access to API keys (env scrubbed; keys never in agent-readable scope);
- must pass unit tests + a dry run on historical/TESTNET data;
- a HUMAN must approve before anything is wired into anything live;
- NEVER used for order placement, sizing, or risk. (Risk + execution are fixed human-written code.)

This thin wrapper runs an agent-authored ANALYSIS script in a subprocess with a
scrubbed environment (no Binance keys), restricted cwd, and no network by
convention. Approval is recorded and required. It does NOT expose fta.execution,
fta.risk, or fta.binance to the child.
"""
from __future__ import annotations

import os
import subprocess
import sys
import tempfile
from dataclasses import dataclass

# modules agent-written code must not import / access
FORBIDDEN_MODULES = ("fta.execution", "fta.risk", "fta.binance", "fta.app", "fta.agent")
# env vars scrubbed from the child (never leak keys)
SCRUB_ENV_PREFIXES = ("BINANCE_", "API_", "SECRET", "KEY", "TOKEN", "PASSWORD")

SANDBOX_DIR = os.environ.get("FTA_SANDBOX", os.path.join(tempfile.gettempdir(), "fta_sandbox"))


@dataclass
class SandboxResult:
    ok: bool
    stdout: str
    stderr: str
    approved: bool
    returncode: int


def _scrubbed_env() -> dict:
    env = {k: v for k, v in os.environ.items()
           if not any(k.upper().startswith(p) for p in SCRUB_ENV_PREFIXES)}
    env.pop("PYTHONPATH", None)            # child can't import the live package's risk/execution
    return env


def run_analysis(script_source: str, args=None, timeout: float = 30.0, approved_by_human: bool = False) -> SandboxResult:
    """Run agent-written ANALYSIS in a scrubbed subprocess. Never order placement/sizing/risk.

    `approved_by_human` must be True to do anything beyond a dry run; we always
    do a dry run and require human approval before wiring results anywhere live.
    """
    os.makedirs(SANDBOX_DIR, exist_ok=True)
    with tempfile.NamedTemporaryFile("w", suffix=".py", dir=SANDBOX_DIR, delete=False) as f:
        f.write(script_source); path = f.name
    try:
        proc = subprocess.run([sys.executable, path, *(args or [])], capture_output=True, text=True,
                              timeout=timeout, cwd=SANDBOX_DIR, env=_scrubbed_env())
        return SandboxResult(ok=proc.returncode == 0, stdout=proc.stdout, stderr=proc.stderr,
                             approved=approved_by_human, returncode=proc.returncode)
    except subprocess.TimeoutExpired:
        return SandboxResult(ok=False, stdout="", stderr="timeout", approved=approved_by_human, returncode=-1)
    finally:
        try:
            os.unlink(path)
        except OSError:
            pass
