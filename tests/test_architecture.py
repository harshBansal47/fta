"""Appended req 8: static check that agent-reachable modules do NOT import
risk, execution, binance, or config mutators. Safety fixed layer is unreachable."""
import os, re

ROOT = os.path.join(os.path.dirname(__file__), "..", "fta")

# agent-reachable modules
AGENT_REACHABLE = ["agent.py", "sandbox.py", os.path.join("skills", "schema.py"),
                   os.path.join("skills", "dsl.py"), os.path.join("skills", "registry.py"),
                   os.path.join("skills", "selector.py"), os.path.join("skills", "review.py"),
                   os.path.join("skills", "__init__.py"), "situation.py", "llm.py"]

FORBIDDEN_IMPORTS = [
    r"from\s+\.?\.?(risk|execution|binance)\b", r"from\s+fta\.(risk|execution|binance)\b",
    r"import\s+fta\.(risk|execution|binance)\b", r"from\s+\.(risk|execution|binance)\s+import",
    r"from\s+\.\.(risk|execution|binance)\s+import",
]
FORBIDDEN_MUTATORS = [r"setattr\s*\(\s*(cfg|self\.cfg|config)\b", r"replace\s*\(\s*(cfg|self\.cfg)\b",
                      r"cfg\.\w+\s*=", r"config\.\w+\s*=", r"fta\.config\.Config\s*\("]


def _imports_and_body(path):
    return open(path).read()


def test_agent_reachable_do_not_import_fixed_layer():
    for mod in AGENT_REACHABLE:
        path = os.path.join(ROOT, mod)
        if not os.path.exists(path):
            continue
        src = _imports_and_body(path)
        for pat in FORBIDDEN_IMPORTS:
            assert not re.search(pat, src), f"{mod} matches forbidden import {pat}"
        for pat in FORBIDDEN_MUTATORS:
            assert not re.search(pat, src), f"{mod} matches forbidden config mutator {pat}"


def test_risk_and_execution_are_fixed_human_written():
    # agent module never exposes order placement / sizing / risk as agent-callable tools
    src = open(os.path.join(ROOT, "agent.py")).read()
    for forbidden in ("place_stop", "place_entry", "flatten", "size_position", "set_isolated_leverage"):
        assert forbidden not in src, f"agent.py should not reference {forbidden}"
