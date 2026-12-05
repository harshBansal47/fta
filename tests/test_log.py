import time
"""Coloured console logger: plain when piped, ANSI when forced, NO_COLOR wins."""
from fta.log import format_line, color_enabled, log


def test_plain_when_not_tty():
    class S:
        def isatty(self): return False
    assert color_enabled(S()) is False
    assert format_line("hi", "info", color=False) == "[INFO] hi"
    assert format_line("boom", "error", color=False) == "[ERROR] boom"


def test_no_color_and_force_color(monkeypatch):
    monkeypatch.setenv("NO_COLOR", "1")
    monkeypatch.setenv("FORCE_COLOR", "1")
    assert color_enabled() is False                  # NO_COLOR wins
    monkeypatch.delenv("NO_COLOR")
    assert color_enabled() is True                   # forced even when piped
    monkeypatch.delenv("FORCE_COLOR")


def test_log_writes_level_and_message(capsys):
    log("hello", "ok", color=False)
    out = capsys.readouterr().out
    assert "[OK] hello" in out


def test_warn_and_error_go_to_stderr(capsys):
    log("careful", "warn", color=False)
    log("bad", "error", color=False)
    cap = capsys.readouterr()
    assert "[WARN] careful" in cap.err and "[ERROR] bad" in cap.err and cap.out == ""


def test_level_filter_via_env(capsys, monkeypatch):
    from fta.log import debug, warn
    debug("hidden-debug", color=False)
    assert "hidden-debug" in capsys.readouterr().out          # default shows everything
    monkeypatch.setenv("FTA_LOG_LEVEL", "info")
    debug("quiet-debug", color=False)
    warn("loud-warn", color=False)
    cap = capsys.readouterr()
    assert "quiet-debug" not in cap.out and "loud-warn" in cap.err


def test_rules_and_skill_selection_logged(capsys):
    from fta.config import Config
    from fta.rules import evaluate
    from fta.risk import RiskState
    from fta.rules import MarketCtx
    out = evaluate("BTCUSDT", {}, MarketCtx(now=0, last_candle_close_ts=0, spread_pct=0.0, funding_rate=0.0, secs_to_funding=0.0), RiskState(), Config())
    assert out == "insufficient_data"
    assert "rules BTCUSDT: reject insufficient_data" in capsys.readouterr().out


class _BrokenStream:
    """Mimics a debugger/non-blocking console: TextIOWrapper write fails oddly."""
    def write(self, s):
        raise AttributeError("characters_written")

    def flush(self):
        pass

    def isatty(self):
        return False

    def fileno(self):
        raise OSError("no fd")


def test_logging_never_raises_on_broken_console(monkeypatch):
    import sys
    from fta.log import debug, warn, exception
    monkeypatch.setattr(sys, "stdout", _BrokenStream())
    monkeypatch.setattr(sys, "stderr", _BrokenStream())
    debug("must not raise")
    warn("must not raise either")
    try:
        raise RuntimeError("boom")
    except RuntimeError:
        exception("with traceback")          # must not raise


def test_logging_survives_non_blocking_stdout(monkeypatch, tmp_path):
    import sys, os
    from fta.log import info
    path = tmp_path / "out.txt"
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_NONBLOCK)

    class NonBlocking:
        def write(self, s):
            raise BlockingIOError(11, "try again")

        def flush(self):
            pass

        def isatty(self):
            return False

        def fileno(self):
            return fd

    monkeypatch.setattr(sys, "stdout", NonBlocking())
    info("fallback line")
    os.close(fd)
    assert "fallback line" in path.read_text()


def test_stalled_console_does_not_block_producer(monkeypatch):
    import sys
    from fta import log
    from fta.log import info, console_health

    class Stall:
        def write(self, s):
            time.sleep(0.7)                       # simulates a briefly blocked debugger console

        def flush(self):
            pass

        def isatty(self):
            return False

    # reset circuit breaker for this test only
    monkeypatch.setattr(sys, "stdout", Stall())
    old = log._console_broken[0]
    log._console_broken[0] = False
    t0 = time.monotonic()
    info("first (stalled)", color=False)
    info("second (skipped)", color=False)
    elapsed = time.monotonic() - t0
    assert elapsed < 1.2                          # producers did not block on the stalled write
    assert console_health()["console_ok"] is False
    time.sleep(0.8)                                # let the worker drain the stalled line
    log._console_q.join()
    log._console_broken[0] = old
