"""Simple CLI to manage + display Futures Trading Agent state. `python -m fta ...`

Offline-first: `config`, `stoploss`, `validate`, `skills`, `skill-*`, `memory`, `backtest`, `status`
need NO Binance keys and NO network. `kill`, `reconcile`, `startup`, `serve` need keys/env for the
Binance testnet/live broker (and `serve` needs `fastapi` + `uvicorn`).

Fixed safety is NOT configurable here; CLI can only read config + manage non-risk things
(skills, notes, kill switch) — it cannot weaken risk. Risk-affecting `Config` fields are set
programmatically and still validated on `Application` startup.
"""
from __future__ import annotations

import argparse
import dataclasses
import json
import os
import sys
import time
from typing import List, Optional

from fta.config import Config


def _print(obj) -> None:
    print(json.dumps(obj, indent=2, default=str, sort_keys=True))


def _cfg(args) -> Config:
    # allow harmless display overrides; risk hard-lines remain validated downstream.
    # Config is frozen; overrides build a NEW validated Config (dataclasses.replace).
    overrides = {}
    if getattr(args, "testnet", None) is not None:
        overrides["testnet"] = args.testnet
    if getattr(args, "capital", None) is not None:
        overrides["total_capital"] = args.capital
    if getattr(args, "margin", None) is not None:
        overrides["margin_per_trade"] = args.margin
    if getattr(args, "stop_pct", None) is not None:
        overrides["ui_stop_pct"] = args.stop_pct
    if getattr(args, "symbols", None):
        syms = args.symbols
        if isinstance(syms, str):
            syms = syms.split(",")
        overrides["symbols"] = tuple(str(s).strip() for s in syms if str(s).strip())
    return dataclasses.replace(Config(), **overrides)


# ---------------- display ----------------

def cmd_config(args) -> int:
    cfg = _cfg(args)
    _print({"config": dataclasses.asdict(cfg),
            "notional_per_trade": cfg.notional_per_trade(),
            "margin_loss_pct_on_stop": cfg.margin_loss_pct_on_stop(),
            "target_atr_mult": cfg.target_atr_mult,
            "stop_atr_mult": cfg.stop_atr_mult,
            "min_rr": cfg.min_rr,
            "min_target_over_stop": cfg.target_atr_mult / cfg.stop_atr_mult if cfg.stop_atr_mult else None,
            "leverage": cfg.leverage, "margin_mode": cfg.margin_mode,
            "position_mode": cfg.position_mode, "testnet": cfg.testnet})
    return 0


def cmd_stoploss(args) -> int:
    from fta.ui import stoploss_preview
    _print(dataclasses.asdict(stoploss_preview(_cfg(args))))
    return 0


def cmd_validate(args) -> int:
    from fta.ui import validate_inputs
    cfg = _cfg(args)
    problems = validate_inputs(cfg)
    try:
        cfg.validate_consistency()
    except Exception as e:                                  # noqa: BLE001
        problems.append(str(e))
    _print({"ok": not problems, "problems": problems})
    return 0 if not problems else 1


def cmd_status(args) -> int:
    from fta.ui import validate_inputs, stoploss_preview
    from fta.app import api_key_safety
    cfg = _cfg(args)
    _print({"fixed_safety": {
                "leverage": cfg.leverage, "margin_mode": cfg.margin_mode, "position_mode": cfg.position_mode,
                "testnet_default": True, "reject_not_clamp": True, "every_entry_has_exchange_side_mark_price_reduce_only_stop": True,
                "daily_loss_limit_pct": cfg.daily_loss_limit_pct, "kill_switch": "available", "fta_prefix_own_orders_only": True},
            "config": {"testnet": cfg.testnet, "symbols": cfg.symbols, "total_capital": cfg.total_capital,
                       "margin_per_trade": cfg.margin_per_trade, "max_positions": cfg.max_positions},
            "stoploss_preview": dataclasses.asdict(stoploss_preview(cfg)),
            "validation_problems": validate_inputs(cfg),
            "api_key_safety": api_key_safety(cfg),
            "note": "Offline status. No network / keys used. Verify testnet separately; nothing here contacts Binance."})
    return 0


# ---------------- skills management ----------------

def _registry(args):
    from fta.skills.registry import SkillRegistry
    root = args.root or os.environ.get("FTA_SKILLS_ROOT", "skills")
    reg = SkillRegistry(root).load()
    if args.seed:
        reg.seed_starters()
    return reg


def cmd_skills(args) -> int:
    reg = _registry(args)
    skills = reg.active_skills() if args.active_only else reg.active_skills() + []
    # list ALL skills (active + others) simply
    all_ids = sorted({s.id for s in reg.active_skills()})
    out = []
    for sid in all_ids:
        for v in reg.versions(sid):
            sk = reg.get(sid, v)
            out.append({"id": sk.id, "version": sk.version, "status": sk.status, "parent": sk.parent_version,
                        "author": sk.author, "timeframe": sk.timeframe, "metrics": dataclasses.asdict(sk.metrics)})
    _print(out)
    return 0


def cmd_skill_status(args) -> int:
    reg = _registry(args)
    reg.set_status(args.id, args.version, args.status)
    _print({"ok": True, "id": args.id, "version": args.version, "status": args.status})
    return 0


def cmd_skill_promote(args) -> int:
    reg = _registry(args)
    reg.promote(args.id, args.version)
    _print({"ok": True, "promoted": {"id": args.id, "version": args.version}})
    return 0


def cmd_skill_rollback(args) -> int:
    reg = _registry(args)
    sk = reg.rollback(args.id)
    _print({"ok": sk is not None, "active": None if sk is None else {"id": sk.id, "version": sk.version}})
    return 0 if sk is not None else 1


# ---------------- memory / cost display ----------------

def cmd_memory(args) -> int:
    from fta.memory import Memory
    from fta.ui import cost_vs_pnl_panel
    db = args.db or os.environ.get("FTA_MEMORY_DB", ":memory:")
    mem = Memory(db_path=db)
    _print({"trade_count": mem.trade_count(),
            "open_trades": mem.open_trades(),
            "open_own_symbols": mem.open_own_symbols(),
            "cost_vs_pnl": cost_vs_pnl_panel(mem.total_llm_cost_today(0.0), mem.realized_pnl_since(0.0))})
    return 0


# ---------------- backtest ----------------

def _load_csv(path: str):
    from fta.indicators import Candle
    cs = []
    with open(path) as f:
        for ln, line in enumerate(f):
            line = line.strip()
            if not line or (ln == 0 and not line[0].isdigit()):
                continue                                        # skip header
            parts = [p.strip() for p in line.split(",")]
            ts, o, h, l, c, v = parts[:6]
            t = float(ts)
            if t > 1e12:
                t = t / 1000.0                                  # ms -> s
            cs.append(Candle(t=t, o=float(o), h=float(h), l=float(l), c=float(c), v=float(v)))
    return sorted(cs, key=lambda c: c.t)


def cmd_backtest(args) -> int:
    from fta.backtest import holdout_test
    cfg = _cfg(args)
    candles_by_symbol = {}
    for spec in args.csv:
        if "=" in spec:
            sym, path = spec.split("=", 1)
        else:
            sym, path = os.path.splitext(os.path.basename(spec))[0].upper(), spec
        candles_by_symbol[sym] = _load_csv(path)
    result = holdout_test(candles_by_symbol, cfg, train_frac=args.train_frac,
                          spread_pct=args.spread_pct, funding_rate=args.funding_rate)
    _print(result)
    return 0 if result.get("passed") else 1


# ---------------- kill / reconcile / startup (need broker) ----------------

def _app(args):
    from fta.app import Application
    from fta.paper import build_broker
    from fta.execution import ExecutionService
    cfg = _cfg(args)
    broker = build_broker(cfg)
    ex = ExecutionService(broker, cfg)
    return Application(cfg, ex)


def cmd_kill(args) -> int:
    app = _app(args)
    app.kill_switch()
    _print({"ok": True, "action": "kill_switch", "note": "CANCEL ALL OWN + FLATTEN everything; loud; halt. (kill switch != halted)"})
    return 0


def cmd_reconcile(args) -> int:
    app = _app(args)
    # full reconciliation vs exchange truth; uses app known-own + startup reconcile
    _print(app.startup_checks())
    return 0


def cmd_startup(args) -> int:
    app = _app(args)
    _print(app.startup_checks())
    return 0


def cmd_serve(args) -> int:
    try:
        import uvicorn
    except Exception:                                       # noqa: BLE001
        from fta.log import error as _err
        _err("uvicorn not installed; pip install fastapi uvicorn")
        return 1
    from fta.ui_server import create_app
    config_path = (getattr(args, "config_path", None) or os.environ.get("FTA_CONFIG_PATH")
                   or "fta_config.json")
    has_overrides = (getattr(args, "testnet", None) is not None
                     or any(getattr(args, k, None) for k in ("capital", "margin", "stop_pct", "symbols")))
    if has_overrides:
        app = _app(args)
    else:
        # no CLI overrides -> reload config saved through the Inputs page (if present)
        from fta.gui import _load_persisted_config
        from fta.app import Application
        from fta.paper import build_broker
        from fta.execution import ExecutionService
        cfg = _load_persisted_config(config_path) or _cfg(args)
        broker = build_broker(cfg)
        app = Application(cfg, ExecutionService(broker, cfg))
    if _accepts_app(create_app):
        ui = create_app(app=app, config_path=config_path)
    else:
        ui = create_app(app.execution, app.risk)
    uvicorn.run(ui, host=args.host, port=args.port, access_log=False)
    return 0


def cmd_gui(args) -> int:
    """Launch the simple web GUI for everything (FastAPI + HTML). Offline by default; --online wires broker/app."""
    try:
        import uvicorn
    except Exception:                                       # noqa: BLE001
        from fta.log import error as _err
        _err("uvicorn not installed; pip install fastapi uvicorn")
        return 1
    from fta.gui import create_gui_app
    config_path = getattr(args, "config_path", None)
    app = None
    if getattr(args, "online", False):
        from fta.app import Application
        from fta.paper import build_broker
        from fta.execution import ExecutionService
        from fta.gui import _load_persisted_config
        has_overrides = (getattr(args, "testnet", None) is not None
                         or any(getattr(args, k, None) for k in ("capital", "margin", "stop_pct", "symbols")))
        if has_overrides:
            cfg = _cfg(args)
        else:
            cfg = _load_persisted_config(config_path or os.environ.get("FTA_CONFIG_PATH") or "fta_config.json") or _cfg(args)
        broker = build_broker(cfg)
        app = Application(cfg, ExecutionService(broker, cfg))
    # no CLI overrides -> cfg=None so a config saved via the Inputs page can be reloaded
    has_overrides = (getattr(args, "testnet", None) is not None
                     or any(getattr(args, k, None) for k in ("capital", "margin", "stop_pct", "symbols")))
    ui = create_gui_app(app=app,
                        cfg=None if app is not None else (_cfg(args) if has_overrides else None),
                        skills_root=args.skills_root, memory_db=args.memory_db,
                        config_path=config_path)
    uvicorn.run(ui, host=args.host, port=args.port, access_log=False)
    return 0


def cmd_pnl(args) -> int:
    """Display P&L of running trades in a day + ASSUMED estimated change 0.4% (fta.pnl). Offline-safe w/ app; no keys prints realized-only."""
    from fta.pnl import day_pnl, day_pnl_text
    assumed = args.assumed_change_pct
    if app_available(args):
        app = _app(args)
        state = app.risk.state
        positions = list(state.positions.values()) if isinstance(state.positions, dict) else list(state.positions)
        dp = day_pnl(positions, state.realized_pnl_today, total_capital=app.cfg.total_capital, assumed_change_pct=assumed)
    else:
        # offline: no app/broker; show realized-only empty open + note
        dp = day_pnl([], args.realized or 0.0, total_capital=args.capital or 0.0, assumed_change_pct=assumed)
    _print(dp.to_dict()); print(day_pnl_text(dp), file=sys.stderr)
    return 0


def cmd_data(args) -> int:
    action = getattr(args, "data_action", "audit")
    if action == "ping":
        from fta.diag import ping, LIVE, TESTNET
        sym = (getattr(args, "symbols", None) or ["BTCUSDT"])[0].split(",")[0].upper()
        rep = ping(TESTNET if getattr(args, "testnet", False) else LIVE, sym)
        _print(rep)
        return 0 if rep["ok"] else 1
    from fta.data import CandleStore, audit_store
    raw_syms = getattr(args, "symbols", ["BTCUSDT", "ETHUSDT"])
    if isinstance(raw_syms, str):
        raw_syms = raw_syms.split(",")
    symbols = []
    for s in raw_syms:
        symbols.extend([x.strip().upper() for x in str(s).split(",") if x.strip()])
    store = CandleStore(path=getattr(args, "db", "candles.db"))
    try:
        if action == "audit":
            report = audit_store(store, symbols, lookback_minutes=int(getattr(args, "lookback_minutes", 1440)))
            _print(report)
            return 0 if report.get("ok") else 1
        if action == "build":
            # historical build: bulk (data.binance.vision) + REST; resumable; rate-limited.
            from fta.binance import BinanceBroker
            from fta.data.rest import build_history_from_bulk_then_rest
            cfg = _cfg(args)
            broker = BinanceBroker(cfg)
            out = {"action": "build", "days": int(getattr(args, "days", 365)), "symbols": {}}
            days = int(getattr(args, "days", 365))
            # symbols are independent downloads; run them concurrently (store writes are queued/thread-safe)
            from fta.async_utils import run_concurrently
            builds = run_concurrently(
                [(build_history_from_bulk_then_rest, (broker, store, sym), {"days": days}) for sym in symbols],
                max_concurrency=2) if len(symbols) > 1 else [build_history_from_bulk_then_rest(broker, store, symbols[0], days=days)]
            for sym, stats in zip(symbols, builds):
                out["symbols"][sym] = stats
                # post-build audit summary for symbol (use the build's own window, not "now")
                now_ms = int(stats.get("end_ms") or time.time()*1000)
                start_ms = int(stats.get("start_ms") or (now_ms - days*24*60*60*1000))
                rows = store.fetch_range(sym, start_ms, now_ms, "1m")
                out["symbols"][sym]["rows_total"] = len(rows)
                out["symbols"][sym]["date_range"] = ([time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime(rows[0].t)) , time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime(rows[-1].t))] if rows else None)
                out["symbols"][sym]["duplicates"] = store.duplicates(sym)
                out["symbols"][sym]["missing_minutes"] = len(store.missing_minutes(sym, start_ms, now_ms))
                out["symbols"][sym]["filled_candles"] = store.filled_count(sym, start_ms, now_ms)
            _print(out)
            return 0
        from fta.log import error as _err
        _err(f"unknown data action: {action}")
        return 2
    finally:
        store.close()


def app_available(args) -> bool:
    return bool(os.environ.get("BINANCE_API_KEY") and os.environ.get("BINANCE_API_SECRET")) or getattr(args, "force_app", False)


def _accepts_app(fn) -> bool:
    import inspect
    return "app" in inspect.signature(fn).parameters


# ---------------- arg parsing ----------------

def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="fta", description="Futures Trading Agent — simple manage + display CLI.")
    p.add_argument("--testnet", action=argparse.BooleanOptionalAction, default=None, help="testnet (default true); never weaken safety")
    p.add_argument("--capital", type=float, default=None)
    p.add_argument("--margin", type=float, default=None)
    p.add_argument("--stop-pct", type=float, default=None)
    p.add_argument("--symbols", default=None, help="comma-separated")
    sub = p.add_subparsers(dest="command", required=True)

    sub.add_parser("config", help="print full config + derived values").set_defaults(fn=cmd_config)
    sub.add_parser("stoploss", help="stoploss preview (margin/notional/leverage/margin-loss)").set_defaults(fn=cmd_stoploss)
    sub.add_parser("validate", help="validate inputs + config consistency").set_defaults(fn=cmd_validate)
    sub.add_parser("status", help="offline status: fixed safety + validation + api-key safety").set_defaults(fn=cmd_status)

    sp = sub.add_parser("skills", help="list skills + versions + status + metrics")
    sp.add_argument("root", nargs="?", default=None); sp.add_argument("--seed", action="store_true")
    sp.add_argument("--active-only", action="store_true"); sp.set_defaults(fn=cmd_skills)

    sp = sub.add_parser("skill-status", help="set skill version status (candidate/shadow/active/retired)")
    sp.add_argument("id"); sp.add_argument("version", type=int); sp.add_argument("status")
    sp.add_argument("root", nargs="?", default=None); sp.add_argument("--seed", action="store_true"); sp.set_defaults(fn=cmd_skill_status)

    sp = sub.add_parser("skill-promote", help="promote skill version to active")
    sp.add_argument("id"); sp.add_argument("version", type=int); sp.add_argument("root", nargs="?", default=None)
    sp.add_argument("--seed", action="store_true"); sp.set_defaults(fn=cmd_skill_promote)

    sp = sub.add_parser("skill-rollback", help="one-call rollback to previous active version")
    sp.add_argument("id"); sp.add_argument("root", nargs="?", default=None); sp.add_argument("--seed", action="store_true")
    sp.set_defaults(fn=cmd_skill_rollback)

    sp = sub.add_parser("memory", help="memory/cost display (read-only)"); sp.add_argument("db", nargs="?", default=None)
    sp.set_defaults(fn=cmd_memory)

    sp = sub.add_parser("backtest", help="holdout_test on CSV(s); CSV=symbol.csv or SYMBOL=file.csv")
    sp.add_argument("csv", nargs="+"); sp.add_argument("--train-frac", type=float, default=0.6)
    sp.add_argument("--spread-pct", type=float, default=0.0002); sp.add_argument("--funding-rate", type=float, default=0.0001)
    sp.set_defaults(fn=cmd_backtest)

    sp = sub.add_parser("pnl", help="P&L of running trades in a day + ASSUMED estimated change 0.4%% per trade")
    sp.add_argument("--assumed-change-pct", type=float, default=0.004); sp.add_argument("--realized", type=float, default=0.0)
    sp.add_argument("--force-app", action="store_true"); sp.set_defaults(fn=cmd_pnl)

    sp = sub.add_parser("kill", help="KILL SWITCH: cancel all own + flatten everything + halt (needs broker env keys)").set_defaults(fn=cmd_kill)
    sp = sub.add_parser("reconcile", help="full reconciliation vs exchange truth (needs broker env keys)").set_defaults(fn=cmd_reconcile)
    sp = sub.add_parser("startup", help="startup checks incl. margin mode/leverage/one-way + reconcile (needs broker env keys)").set_defaults(fn=cmd_startup)

    sp = sub.add_parser("gui", help="launch simple web GUI for EVERYTHING (FastAPI+HTML; offline by default, --online wires broker)")
    sp.add_argument("--host", default="127.0.0.1"); sp.add_argument("--port", type=int, default=8000)
    sp.add_argument("--skills-root", default="skills"); sp.add_argument("--memory-db", default=":memory:")
    sp.add_argument("--config-path", default=None, help="where the Inputs page persists validated config (default fta_config.json)")
    sp.add_argument("--online", action="store_true", help="wire Binance broker/app so dashboard shows live progress (needs API keys; respects testnet/go-live gates)")
    sp.set_defaults(fn=cmd_gui)

    sp = sub.add_parser("serve", help="launch FastAPI UI backend (needs fastapi+uvicorn; needs broker env keys)")
    sp.add_argument("--host", default="127.0.0.1"); sp.add_argument("--port", type=int, default=8000)
    sp.add_argument("--config-path", default=None, help="where the Inputs page persists validated config (default fta_config.json)")
    sp.set_defaults(fn=cmd_serve)

    sp = sub.add_parser("data", help="candle store tools")
    sp.add_argument("data_action", choices=["audit","build","ping"], help="data action (ping = REST connectivity diagnostic)")
    sp.add_argument("--symbols", nargs="+", default=["BTCUSDT", "ETHUSDT"])
    sp.add_argument("--db", default="candles.db")
    sp.add_argument("--lookback-minutes", type=int, default=1440)
    sp.add_argument("--days", type=int, default=365, help="history days for build")
    sp.add_argument("--testnet", action="store_true", help="ping: use the testnet endpoint")
    sp.set_defaults(fn=cmd_data)
    return p


def main(argv: Optional[List[str]] = None) -> int:
    try:
        args = build_parser().parse_args(argv)
        return int(args.fn(args) or 0)
    except KeyboardInterrupt:
        from fta.log import warn
        warn("interrupted by user")
        return 130
    except SystemExit:
        raise
    except Exception:                                   # noqa: BLE001
        from fta.log import exception
        exception("fta command failed")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
