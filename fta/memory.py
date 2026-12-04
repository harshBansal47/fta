"""Memory and logs (design doc 9).

- Markdown notes with timestamps: human-readable reasoning, lessons, daily summaries.
- SQLite for structured data: every trade (entry, exit, fees, funding, slippage,
  reason, skill version, stop path), every LLM call (tokens, cost), every risk veto.
  Performance analysis comes from THIS, not from reading notes.
- Skills: versioned text files per timeframe. Changes proposed only in daily review;
  min sample size before any rule change; every change a new version; numeric-threshold
  changes must pass a backtest on unseen data before applied; one-click rollback;
  agent cannot edit live config.
"""
from __future__ import annotations

import json
import os
import sqlite3
import time
from typing import Optional

SCHEMA = """
CREATE TABLE IF NOT EXISTS trades (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts_open REAL, ts_close REAL, symbol TEXT, side TEXT,
    entry REAL, exit REAL, qty REAL, notional REAL, margin REAL,
    stop REAL, target REAL, pnl_usd REAL, fees REAL, funding REAL, slippage REAL,
    reason TEXT, skill_version TEXT, stop_path TEXT, agent_decision TEXT,
    skill_id TEXT, situation_tags TEXT, packet_hash TEXT, cost_usd REAL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS llm_calls (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL, trigger TEXT, model TEXT, packet_hash TEXT,
    prompt_tokens INTEGER, completion_tokens INTEGER, cost_usd REAL,
    action TEXT, output TEXT, skill_version TEXT, rejected INTEGER,
    skill_id TEXT, situation_tags TEXT
);
CREATE TABLE IF NOT EXISTS risk_vetoes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL, source TEXT, symbol TEXT, action TEXT, reason TEXT, packet TEXT
);
"""


class Memory:
    def __init__(self, db_path: str = ":memory:", notes_dir: Optional[str] = None):
        self.db = sqlite3.connect(db_path, check_same_thread=False)   # web GUI / worker threads; reads+writes serialized by app
        self.db.row_factory = sqlite3.Row
        self.db.executescript(SCHEMA)
        self.db.commit()
        self.notes_dir = notes_dir
        if notes_dir:
            os.makedirs(notes_dir, exist_ok=True)

    # ---------------- structured (SQLite) ----------------
    def record_trade(self, **kw) -> int:
        cols = ("ts_open ts_close symbol side entry exit qty notional margin stop target pnl_usd fees "
                "funding slippage reason skill_version stop_path agent_decision skill_id situation_tags packet_hash cost_usd").split()
        data = {c: kw.get(c) for c in cols}
        data["stop_path"] = json.dumps(kw.get("stop_path", []))
        data["situation_tags"] = json.dumps(kw.get("situation_tags", []))
        cur = self.db.execute(
            f"INSERT INTO trades ({','.join(cols)}) VALUES ({','.join('?' for _ in cols)})",
            [data[c] for c in cols])
        self.db.commit()
        from fta.log import info
        info(f"trade recorded {kw.get('symbol')} {kw.get('side')} pnl={kw.get('pnl_usd')} "
             f"reason={kw.get('reason')} skill={kw.get('skill_id')}")
        return cur.lastrowid

    def record_llm_call(self, ts, trigger, model, packet_hash, prompt_tokens, completion_tokens,
                        cost_usd, action, output, skill_version, rejected=0, skill_id=None, situation_tags=None) -> int:
        cur = self.db.execute(
            "INSERT INTO llm_calls (ts,trigger,model,packet_hash,prompt_tokens,completion_tokens,cost_usd,"
            "action,output,skill_version,rejected,skill_id,situation_tags) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (ts, trigger, model, packet_hash, prompt_tokens, completion_tokens, cost_usd, action,
             json.dumps(output), skill_version, rejected, skill_id, json.dumps(situation_tags or [])))
        self.db.commit(); return cur.lastrowid

    def record_veto(self, source, symbol, action, reason, packet=None, ts=None) -> int:
        cur = self.db.execute("INSERT INTO risk_vetoes (ts,source,symbol,action,reason,packet) VALUES (?,?,?,?,?,?)",
                              (ts or time.time(), source, symbol, action, reason, json.dumps(packet)))
        self.db.commit(); return cur.lastrowid

    def total_llm_cost_today(self, day_start_ts: float) -> float:
        r = self.db.execute("SELECT COALESCE(SUM(cost_usd),0) s FROM llm_calls WHERE ts>=?",
                            (day_start_ts,)).fetchone()
        return r["s"]

    def realized_pnl_since(self, ts: float) -> float:
        r = self.db.execute("SELECT COALESCE(SUM(pnl_usd),0) s FROM trades WHERE ts_close>=?", (ts,)).fetchone()
        return r["s"]

    def trade_count(self) -> int:
        return self.db.execute("SELECT COUNT(*) c FROM trades").fetchone()["c"]

    def close_trade(self, symbol: str, ts_close, reason=None, pnl_usd=None, exit=None) -> int:
        """Mark OPEN bot trade(s) for symbol CLOSED (set ts_close) on exchange close (ALGO_UPDATE/position-update/...).
        Prevents a closed symbol lingering in `open_own_symbols`; a later manual position would be FOREIGN."""
        cur = self.db.execute(
            "UPDATE trades SET ts_close=?, reason=COALESCE(?, reason), pnl_usd=COALESCE(?, pnl_usd), exit=COALESCE(?, exit) "
            "WHERE symbol=? AND (ts_close IS NULL OR ts_close=0)",
            (ts_close, reason, pnl_usd, exit, symbol))
        self.db.commit(); return cur.rowcount

    def open_trades(self) -> list:
        """Open bot trades (no close recorded). Persistent across restart."""
        return [dict(r) for r in self.db.execute("SELECT * FROM trades WHERE ts_close IS NULL OR ts_close=0").fetchall()]

    def open_own_symbols(self) -> list:
        """Symbols of OPEN bot trades from persistent SQLite (req1: known own survives restart)."""
        return sorted({r["symbol"] for r in self.open_trades() if r.get("symbol")})

    def trades_since(self, ts: float) -> list:
        return [dict(r) for r in self.db.execute("SELECT * FROM trades WHERE ts_close>=?", (ts,)).fetchall()]

    def vetoes_since(self, ts: float) -> list:
        return [dict(r) for r in self.db.execute("SELECT * FROM risk_vetoes WHERE ts>=?", (ts,)).fetchall()]

    def skill_stats(self, skill_id: str, version: Optional[int] = None) -> dict:
        """Per-version stats from SQLite (trades, expectancy-after-costs, drawdown, streak, cost, candidates/day)."""
        q = "SELECT * FROM trades WHERE skill_id=?"; args=[skill_id]
        if version is not None:
            q += " AND CAST(skill_version AS INTEGER)=?"; args.append(version)
        rows = [dict(r) for r in self.db.execute(q, args).fetchall()]
        from fta.skills.review import metrics_from_trades
        m = metrics_from_trades(rows)
        m.avg_cost_usd = sum(r.get("cost_usd", 0.0) or 0.0 for r in rows) / len(rows) if rows else 0.0
        return m.__dict__

    # ---------------- markdown notes ----------------
    def note(self, text: str, kind: str = "note", title: Optional[str] = None) -> str:
        ts = time.time()
        header = f"# {title or kind}\n\n*{time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(ts))}*\n\n"
        if self.notes_dir:
            fn = os.path.join(self.notes_dir, f"{int(ts*1000)}-{kind}.md")
            with open(fn, "w") as f:
                f.write(header + text)
            return fn
        return header + text

    def daily_summary(self, day_start_ts: float, summary: str) -> str:
        return self.note(summary, kind="daily", title=f"Daily summary {time.strftime('%Y-%m-%d')}")


# ---------------- skills (design doc 9) ----------------
class SkillStore:
    """Versioned skill text files per timeframe. Propose changes ONLY in daily review; min sample size;
    new version each change; numeric-threshold changes need backtest on unseen data; one-click rollback;
    cannot edit live config directly."""

    def __init__(self, root: str, min_sample_size: int = 30):
        self.root = root; self.min_sample_size = min_sample_size
        os.makedirs(root, exist_ok=True)

    def _dir(self, timeframe: str, version: str) -> str:
        return os.path.join(self.root, timeframe, version)

    def read(self, timeframe: str, version: str) -> str:
        p = os.path.join(self._dir(timeframe, version), "SKILL.md")
        return open(p).read() if os.path.exists(p) else ""

    def versions(self, timeframe: str) -> list:
        d = os.path.join(self.root, timeframe)
        return sorted(os.listdir(d)) if os.path.isdir(d) else []

    def propose_version(self, timeframe: str, base_version: str, new_text: str,
                        supporting_trades: int, backtested_on_unseen: bool,
                        numeric_threshold_change: bool = False, in_daily_review: bool = False) -> Optional[str]:
        """Returns new version string or None if guardrails block it."""
        if not in_daily_review:
            return None                                   # changes proposed only in daily review
        if supporting_trades < self.min_sample_size:
            return None                                   # minimum sample size before any rule change
        if numeric_threshold_change and not backtested_on_unseen:
            return None                                   # numeric changes must pass backtest on unseen data
        major, _, minor = (base_version + ".0").partition(".")
        # simple bump
        parts = [int(x) for x in (base_version.split(".") + ["0", "0"])[:3]]
        parts[-1] += 1
        new_version = ".".join(str(x) for x in parts)
        d = self._dir(timeframe, new_version); os.makedirs(d, exist_ok=True)
        with open(os.path.join(d, "SKILL.md"), "w") as f:
            f.write(new_text)
        return new_version

    def rollback(self, timeframe: str, to_version: str) -> bool:
        """One-click rollback to previous skill version."""
        return bool(self.read(timeframe, to_version)) or os.path.isdir(self._dir(timeframe, to_version))
