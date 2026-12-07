"""Ratchet: fta_data must not gain new fta.* imports. End state: empty.

Each sub-step must shrink ALLOWED. Fails if a new violation appears or if a listed
violation is no longer present (remove it from ALLOWED when fixed).
"""
from __future__ import annotations
import ast, os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] / "packages" / "fta-data" / "src" / "fta_data"

# Current known violations (file -> sorted forbidden fta.* module imports). Shrink to {}.
ALLOWED = {
    "candles.py": ["fta.data.store", "fta.data.ws"],
    "fetch.py": ["fta.async_utils", "fta.binance", "fta.data.connectivity", "fta.data.store"],
    "history_build.py": ["fta.data.connectivity", "fta.data.fetch", "fta.data.store"],
    "log.py": ["fta.log"],
    "rest.py": ["fta.data.fetch", "fta.data.history_build", "fta.data.store"],
    "store.py": ["fta.data.connectivity", "fta.data.manifest", "fta.indicators"],
}

def _violations():
    found = {}
    for path in sorted(ROOT.rglob("*.py")):
        rel = str(path.relative_to(ROOT))
        try:
            tree = ast.parse(path.read_text())
        except SyntaxError:
            continue
        viol = []
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for a in node.names:
                    if a.name == "fta" or a.name.startswith("fta."):
                        viol.append(a.name)
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                if mod == "fta" or mod.startswith("fta."):
                    viol.append(mod)
        if viol:
            found[rel] = sorted(set(viol))
    return found


def test_no_new_fta_imports_in_fta_data():
    found = _violations()
    for rel, mods in found.items():
        allowed = set(ALLOWED.get(rel, []))
        new = [m for m in mods if m not in allowed]
        assert not new, f"NEW fta.* import(s) in fta_data/{rel}: {new} (add to fix, not to ALLOWED)"


def test_allowed_entries_still_exist():
    found = _violations()
    stale = {}
    for rel, mods in ALLOWED.items():
        present = set(found.get(rel, []))
        gone = [m for m in mods if m not in present]
        if gone:
            stale[rel] = gone
    assert not stale, f"ALLOWED entries no longer present (remove from ALLOWED): {stale}"
