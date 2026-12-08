"""M2 hermetic guard.

Enforced by session-scoped fixture in tests/conftest.py:
- snapshot repo-root entries at session start/end; fail only on NEW entries (logs/caches ignored)
- if real ./data existed at session start, fail if its (path,size,mtime) listing changed
"""

def test_m2_guard_placeholder():
    # Real enforcement happens in conftest session fixture.
    assert True
