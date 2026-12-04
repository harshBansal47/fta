"""fta – Futures Trading Agent core (Binance USDⓈ-M, configurable leverage/margin, one-way).

Safety-critical core per Design Doc v2. Data flows one way; risk has final veto;
agent cannot bypass risk; order placement/sizing/risk are fixed human-written code.
"""
from fta.config import Config, SymbolInfo, TIMEFRAMES
from fta.indicators import Candle, Frame, MACD, compute_frame, ema, rsi, atr, adx, macd, macd_hist, rel_volume, vwap, WARMUP
from fta.data import resample, all_timeframes, find_gaps, merge_backfill, HistoricalLoader, ReconnectingStream, TIMEFRAME_SECONDS
from fta.rules import MarketCtx, Candidate, hard_gates, regime, setup_a, build_stop, evaluate
from fta.risk import (Sizing, RiskState, RiskManager, liquidation_price, liquidation_distance, size_position,
                   can_open, recheck_stop, round_tick, round_stop, round_qty)
from fta.decision import validate_decision, ACTIONS, ALLOWED_KEYS
from fta.monitor import Position, MonitorResult, monitor
from fta.execution import ExecutionService, Broker
from fta.agent import BudgetGuard, Trigger, DecisionRecord, build_packet, run_agent, should_call_agent, packet_hash
from fta.memory import Memory, SkillStore
from fta.sandbox import run_analysis
from fta.runner import Runner
from fta.alerts import Alerts
from fta.llm import LLMClient, FakeLLM
from fta.data_live import BulkDownloader, LiveFeed, verify_checksum
from fta.situation import Situation, build_situation
from fta.backtest import run_backtest, walk_forward, holdout_test, compute_metrics, BacktestMetrics, split_walk_forward
from fta.binance import BinanceBroker
from fta.app import Application, minimum_capital_required, api_key_safety
from fta.ui import UiPreview, stoploss_preview, validate_inputs, cost_vs_pnl_panel

__version__ = "0.3.0"
