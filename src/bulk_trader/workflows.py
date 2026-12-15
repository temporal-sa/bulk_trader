from datetime import timedelta

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from bulk_trader.activities import process_trades
    from bulk_trader.shared import BatchResult, ChunkResult, Trade, TradeBatch

@workflow.defn
class BulkTradeWorkflow:
    """Processes a whole batch of trades in one workflow."""

    @workflow.run
    async def run(self, batch: TradeBatch) -> BatchResult:
        result = BatchResult(batch_id=batch.batch_id)

        # Walk the batch in chunks of chunk_size trades
        for start in range(0, len(batch.trades), batch.chunk_size):
            chunk = batch.trades[start : start + batch.chunk_size]

            # Local activity: runs right here in the worker, no activity task on the server
            chunk_result = await workflow.execute_local_activity(
                process_trades,
                chunk,
                start_to_close_timeout=timedelta(seconds=30),
            )

            result.processed += chunk_result.processed
            result.rejected += chunk_result.rejected
            result.total_notional += chunk_result.total_notional
            result.total_fees += chunk_result.total_fees
            result.local_activity_calls += 1

        return result

@workflow.defn
class SingleTradeWorkflow:
    """Processes exactly one trade with a regular activity, for comparison with BulkTradeWorkflow."""

    @workflow.run
    async def run(self, trade: Trade) -> ChunkResult:
        # Regular activity: the server schedules it on the task queue
        return await workflow.execute_activity(
            process_trades,
            [trade],
            start_to_close_timeout=timedelta(seconds=30),
        )
