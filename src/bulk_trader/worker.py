import asyncio
import logging
from concurrent.futures import ThreadPoolExecutor

from temporalio.client import Client
from temporalio.worker import Worker

from bulk_trader.activities import process_trades
from bulk_trader.shared import NAMESPACE, TASK_QUEUE, TEMPORAL_ADDRESS
from bulk_trader.workflows import BulkTradeWorkflow, SingleTradeWorkflow

async def main() -> None:
    logging.basicConfig(level=logging.INFO)
    client = await Client.connect(TEMPORAL_ADDRESS, namespace=NAMESPACE)

    # Sync activities need a thread pool executor
    with ThreadPoolExecutor(max_workers=50) as executor:
        worker = Worker(
            client,
            task_queue=TASK_QUEUE,
            workflows=[BulkTradeWorkflow, SingleTradeWorkflow],
            activities=[process_trades],
            activity_executor=executor,
            max_concurrent_local_activities=50,
        )
        print(f"bulk-trader worker running on task queue '{TASK_QUEUE}'")
        await worker.run()

def run() -> None:
    asyncio.run(main())

if __name__ == "__main__":
    run()
