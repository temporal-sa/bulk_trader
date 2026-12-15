from temporalio import activity

from bulk_trader.shared import NYSE_TICKERS, ChunkResult, Trade

FEE_RATE = 0.0005
MIN_FEE = 0.01
KNOWN_TICKERS = frozenset(NYSE_TICKERS)

def is_valid(trade: Trade) -> bool:
    return (
        trade.ticker in KNOWN_TICKERS
        and trade.side in ("BUY", "SELL")
        and trade.amount > 0
    )

@activity.defn
def process_trades(trades: list[Trade]) -> ChunkResult:
    """Validate and "execute" a chunk of trades, returning aggregate totals."""
    result = ChunkResult()

    for trade in trades:

        if not is_valid(trade):
            result.rejected += 1
            result.rejected_ids.append(trade.trade_id)
            continue

        result.processed += 1
        result.total_notional += trade.amount
        result.total_fees += max(MIN_FEE, round(trade.amount * FEE_RATE, 4))

    activity.logger.info(
        "Processed chunk: %d ok, %d rejected", result.processed, result.rejected
    )
    return result
