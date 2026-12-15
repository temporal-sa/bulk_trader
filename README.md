# bulk-trader

Temporal app that compares two ways of processing stock trades, measured in Temporal **actions**:

| Approach | Kicker-offer | Workflow | Actions for 1,000 trades |
| --- | --- | --- | --- |
| Batch + local activities | `kicker-offer` | `BulkTradeWorkflow` | 2 (1 start + 1 marker batch) |
| One workflow per trade + regular activity | `single-kicker-offer` | `SingleTradeWorkflow` | 2,000 (1 start + 1 activity schedule per trade) |

- `src/bulk_trader/workflows.py`: both workflows. `BulkTradeWorkflow` chunks the batch and runs `process_trades` as a local activity per chunk. `SingleTradeWorkflow` runs it for a single trade as a regular activity (`execute_activity`), so the server schedules it on the task queue.
- `src/bulk_trader/activities.py`: validates trades and sums notional and fees.
- `src/bulk_trader/worker.py`: one worker on task queue `bulk-trader` hosting both workflows.
- `src/bulk_trader/kicker_offer.py` / `single_kicker_offer.py`: generate trades on random real NYSE tickers (`nyse_tickers.txt`) with amounts ~ Normal(mean $100, sd $20).
- `src/bulk_trader/web.py` / `index.html`: web UI to pick a trade count and launch either flow, with live progress.

## Run

Needs the Temporal dev server on the host with metrics enabled (`--metrics-port 7244`) and the namespace:

```
temporal operator namespace create --namespace bulk-trader
```

Start the worker, web UI, Prometheus and Grafana (everything except the Temporal server):

```
docker compose up -d --build
```

Open the web UI at http://localhost:8001 to set the number of trades and run either flow, or kick off work from the host CLI:

```
uv run kicker-offer                          # 1,000 trades in one workflow (default)
uv run single-kicker-offer                   # 1,000 workflows, one per trade (default)
uv run kicker-offer 5000                     # custom number of trades
uv run single-kicker-offer 2000
```

Open Grafana at http://localhost:3000 for the **Temporal Actions per Minute** dashboard (Prometheus at http://localhost:9090). It reads the server's `action` counter; namespace labels use underscores (`bulk_trader`). The web UI's **Clear Grafana metrics** button deletes the `action` series from Prometheus (via its admin API) so the dashboard starts from zero.

The bulk approach sends the whole batch as workflow input, so it stays under Temporal's 2MB payload limit only up to about 30k trades.

`src/bulk_trader/nyse_tickers.txt` holds NYSE-listed common stocks from https://www.nasdaqtrader.com/dynamic/SymDir/otherlisted.txt (Exchange `N`, excluding ETFs, test issues, preferreds, warrants, units and rights). The activity rejects any ticker not in that list.
