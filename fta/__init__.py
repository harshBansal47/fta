"""fta – Futures Trading Agent core (Binance USDⓈ-M, 20x isolated, one-way).

Safety-critical core per Design Doc v2. Data flows one way; risk has final veto;
agent cannot bypass risk; order placement/sizing/risk are fixed human-written code.
"""
from .config import Config, SymbolInfo, TIMEFRAMES
from .indicators import Candle, Frame, MACD, compute_frame, ema, rsi, atr, adx, macd, macd_hist, rel_volume, vwap, WARMUP
from .data import resample, all_timeframes, find_gaps, merge_backfill, HistoricalLoader, ReconnectingStream, TIMEFRAME_SECONDS
from .rules import MarketCtx, Candidate, hard_gates, regime, setup_a, build_stop, evaluate
from .risk import (Sizing, RiskState, RiskManager, liquidation_price, liquidation_distance, size_position,
                   can_open, recheck_stop, round_tick, round_stop, round_qty)
from .decision import validate_decision, ACTIONS, ALLOWED_KEYS
from .monitor import Position, MonitorResult, monitor
from .execution import ExecutionService, Broker
from .agent import BudgetGuard, Trigger, DecisionRecord, build_packet, run_agent, should_call_agent, packet_hash
from .memory import Memory, SkillStore
from .sandbox import run_analysis
from .runner import Runner, GoLiveGates
from .alerts import Alerts
from .llm import LLMClient, FakeLLM
from .data_live import BulkDownloader, LiveFeed, verify_checksum
from .situation import Situation, build_situation
from .backtest import run_backtest, walk_forward, holdout_test, compute_metrics, BacktestMetrics, split_walk_forward
from .binance import BinanceBroker
from .app import Application, minimum_capital_required, api_key_safety
from .ui import UiPreview, stoploss_preview, validate_inputs, cost_vs_pnl_panel

__version__ = "0.3.0"
