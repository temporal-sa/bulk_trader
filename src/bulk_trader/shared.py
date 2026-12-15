import os
from dataclasses import dataclass, field
from pathlib import Path

NAMESPACE = "bulk-trader"
TASK_QUEUE = "bulk-trader"
TEMPORAL_ADDRESS = os.environ.get("TEMPORAL_ADDRESS", "localhost:7233")
DEFAULT_NUM_TRADES = 1_000

# NYSE common stocks from nasdaqtrader.com otherlisted.txt (Exchange N, no ETFs)
NYSE_TICKERS: tuple[str, ...] = tuple(
    (Path(__file__).parent / "nyse_tickers.txt").read_text().split()
)

@dataclass
class Trade:
    trade_id: int
    ticker: str
    side: str
    amount: float

@dataclass
class TradeBatch:
    batch_id: str
    trades: list[Trade]
    # Trades handled per local activity call
    chunk_size: int = 500

@dataclass
class ChunkResult:
    processed: int = 0
    rejected: int = 0
    total_notional: float = 0.0
    total_fees: float = 0.0
    rejected_ids: list[int] = field(default_factory=list)

@dataclass
class BatchResult:
    batch_id: str
    processed: int = 0
    rejected: int = 0
    total_notional: float = 0.0
    total_fees: float = 0.0
    local_activity_calls: int = 0
