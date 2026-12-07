## ds-1a — move core/rate_limit/bulk into fta_data (leaf modules)
- Commit: 0cc10d6 (tag ds-1a)
- Files: moved `fta/data/{core,rate_limit,bulk}.py` -> `packages/fta-data/src/fta_data/` (git mv); left one-way shims in `fta/data/`. Ported moved files to `fta_data.models`/`fta_data.log`. Updated fta_data consumers (live/fetch/history_build/rest) to import moved modules from `fta_data.*`. Added `tests/test_fta_data_boundary.py` (ratchet) and `tests/test_frame_digest.py` (G3 baseline df90ccf).
- Tests (Python 3.13.13, `.venv/bin/python -m pytest -q`): **384 passed, 1 warning** (baseline 381). Ratchet + frame-digest: 3 passed.
- Ran: full suite, ratchet, frame digest. Read-only: n/a.
- Gates: G1 pass, G2 pass (unchanged), G3 pass (baseline 1da1011.../30000-6000-2000-500-125), G4 shrank (live/core removed; fetch/history_build/rest bulk+rate_limit removed), G5 pass (no forbidden engine files touched), G6 pass.
- Surprising: none. `bulk.py`/`core.py` had fta.* imports that were ported; consumers updated to shrink ratchet.

