from __future__ import annotations

def test_one_call_emits_exactly_one_line():
    from fta_data import log as dlog
    msgs = []
    old = dlog._sink
    dlog.set_sink(lambda msg, level=None: msgs.append((level, msg)))
    try:
        dlog.info("hello")
    finally:
        dlog.set_sink(old)
    assert len(msgs) == 1
    assert msgs[0][1] == "hello"
    assert msgs[0][0] == "info"


def test_level_honoured():
    from fta_data import log as dlog
    msgs = []
    old = dlog._sink
    dlog.set_sink(lambda msg, level=None: msgs.append((level, msg)))
    try:
        dlog.warn("w")
        dlog.error("e")
        dlog.debug("d")
    finally:
        dlog.set_sink(old)
    assert [m[0] for m in msgs] == ["warn", "error", "debug"]
