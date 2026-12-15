import asyncio
import time
import uuid
from collections.abc import Callable

from temporalio.client import Client

from bulk_trader.kicker_offer import generate_trades, get_num_trades, print_summary
from bulk_trader.shared import NAMESPACE, TASK_QUEUE, TEMPORAL_ADDRESS
from bulk_trader.workflows import SingleTradeWorkflow

async def run_single(
    client: Client,
    num_trades: int,
    on_progress: Callable[[int], None] | None = None,
) -> dict:
    """Start one SingleTradeWorkflow per trade and wait for all of them."""
    run_id = f"single-trade-{uuid.uuid4().hex[:8]}"
    trades = generate_trades(num_trades)
    start = time.perf_counter()

    # Start a separate workflow for every trade (each start is an Action)
    handles = []

    for trade in trades:
        handle = await client.start_workflow(
            SingleTradeWorkflow.run,
            trade,
            id=f"{run_id}-{trade.trade_id}",
            task_queue=TASK_QUEUE,
        )
        handles.append(handle)

    # Wait for each workflow to finish and add up the results
    summary = {
        "id": run_id,
        "processed": 0,
        "rejected": 0,
        "total_notional": 0.0,
        "total_fees": 0.0,
        "workflows": len(handles),
        "local_activity_calls": 0,
    }
    finished = 0

    for handle in handles:
        result = await handle.result()
        summary["processed"] += result.processed
        summary["rejected"] += result.rejected
        summary["total_notional"] += result.total_notional
        summary["total_fees"] += result.total_fees
        finished += 1

        if on_progress:
            on_progress(finished)

    summary["elapsed"] = time.perf_counter() - start
    return summary

async def main() -> None:
    num_trades = get_num_trades()
    client = await Client.connect(TEMPORAL_ADDRESS, namespace=NAMESPACE)
    print(f"Starting {num_trades:,} workflows, one per trade")
    summary = await run_single(client, num_trades)
    print_summary(summary)

def run() -> None:
    asyncio.run(main())

if __name__ == "__main__":
    run()
