"""`python -m fta ...` -> simple CLI. See fta.cli."""
from __future__ import annotations

from fta.cli import main
from fta.log import setup_logging

if __name__ == "__main__":
    setup_logging()
    raise SystemExit(main())
