from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path


def test_clean_interpreter_imports_fta_data_only():
    root = Path(__file__).resolve().parents[1]
    src = root / "packages" / "fta-data" / "src"
    # include venv site-packages for declared deps (pyarrow/websocket-client), but not project root
    site = [p for p in sys.path if "site-packages" in p]
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join([str(src)] + site)
    code = r'''
import importlib, pkgutil, sys
import fta_data
mods = []
for m in pkgutil.walk_packages(fta_data.__path__, fta_data.__name__ + "."):
    mods.append(m.name)
for name in sorted(set(mods)):
    importlib.import_module(name)
bad = [n for n in sys.modules if n == "fta" or n.startswith("fta.")]
print("MODS", len(mods))
print("BAD", bad)
raise SystemExit(1 if bad else 0)
'''
    r = subprocess.run([sys.executable, "-I", "-c", code], env=env, capture_output=True, text=True)
    assert r.returncode == 0, f"clean import failed\nstdout:\n{r.stdout}\nstderr:\n{r.stderr}"
    assert "BAD []" in r.stdout
