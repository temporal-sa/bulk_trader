import asyncio
import random
import sys
import time
import uuid

from temporalio.client import Client

from bulk_trader.shared import (
    DEFAULT_NUM_TRADES,
    NAMESPACE,
    NYSE_TICKERS,
    TASK_QUEUE,
    TEMPORAL_ADDRESS,
    Trade,
    TradeBatch,
)
from bulk_trader.workflows import BulkTradeWorkflow

def generate_trades(count: int) -> list[Trade]:
    """Random trades on real NYSE tickers, amounts normally distributed around $100."""
    trades = []

    for i in range(count):
        amount = max(0.01, random.gauss(100, 20))
        trade = Trade(
            trade_id=i,
            ticker=random.choice(NYSE_TICKERS),
            side=random.choice(["BUY", "SELL"]),
            amount=round(amount, 2),
        )
        trades.append(trade)

    return trades

async def run_bulk(client: Client, num_trades: int) -> dict:
    """Send every trade to one BulkTradeWorkflow and wait for the result."""
    batch_id = f"bulk-trade-{uuid.uuid4().hex[:8]}"
    batch = TradeBatch(batch_id=batch_id, trades=generate_trades(num_trades))
    start = time.perf_counter()

    # One workflow start for the whole batch
    result = await client.execute_workflow(
        BulkTradeWorkflow.run,
        batch,
        id=batch_id,
        task_queue=TASK_QUEUE,
    )

    return {
        "id": batch_id,
        "elapsed": time.perf_counter() - start,
        "processed": result.processed,
        "rejected": result.rejected,
        "total_notional": result.total_notional,
        "total_fees": result.total_fees,
        "workflows": 1,
        "local_activity_calls": result.local_activity_calls,
    }

def print_summary(summary: dict) -> None:
    print(f"Done in {summary['elapsed']:.2f}s")
    print(f"  processed:      {summary['processed']:,}")
    print(f"  rejected:       {summary['rejected']:,}")
    print(f"  total notional: ${summary['total_notional']:,.2f}")
    print(f"  total fees:     ${summary['total_fees']:,.2f}")
    print(f"  workflows run:  {summary['workflows']:,}")
    print(f"  local activity calls: {summary['local_activity_calls']:,}")

def get_num_trades() -> int:
    """Number of trades from the command line, e.g. `kicker-offer 5000`."""

    if len(sys.argv) > 1:
        return int(sys.argv[1])

    return DEFAULT_NUM_TRADES

async def main() -> None:
    num_trades = get_num_trades()
    client = await Client.connect(TEMPORAL_ADDRESS, namespace=NAMESPACE)
    print(f"Starting one bulk workflow with {num_trades:,} trades")
    summary = await run_bulk(client, num_trades)
    print_summary(summary)

def run() -> None:
    asyncio.run(main())

if __name__ == "__main__":
    run()
