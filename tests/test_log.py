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
