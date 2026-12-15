import asyncio
import os
import time
import urllib.parse
import urllib.request
import uuid
from contextlib import asynccontextmanager
from pathlib import Path

import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field
from temporalio.client import Client

from bulk_trader.kicker_offer import run_bulk
from bulk_trader.shared import (
    DEFAULT_NUM_TRADES,
    NAMESPACE,
    NYSE_TICKERS,
    TEMPORAL_ADDRESS,
)
from bulk_trader.single_kicker_offer import run_single

# Bulk input is one payload, so keep it under Temporal's 2MB limit
MAX_BULK_TRADES = 30_000
MAX_SINGLE_TRADES = 100_000
GRAFANA_URL = os.environ.get("GRAFANA_URL", "http://localhost:3000")
PROMETHEUS_URL = os.environ.get("PROMETHEUS_URL", "http://localhost:9090")
# Series the Grafana dashboard charts
METRICS_MATCH = "action"
TEMPORAL_UI_URL = os.environ.get("TEMPORAL_UI_URL", "http://localhost:8233")

runs: dict[str, dict] = {}
tasks: set[asyncio.Task] = set()

@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.client = await Client.connect(TEMPORAL_ADDRESS, namespace=NAMESPACE)
    yield

app = FastAPI(title="bulk-trader", lifespan=lifespan)

class RunRequest(BaseModel):
    kind: str = Field(pattern="^(bulk|single)$")
    num_trades: int = Field(gt=0)

async def execute(run: dict) -> None:
    client = app.state.client

    def progress(done: int) -> None:
        run["completed"] = done

    try:

        if run["kind"] == "bulk":
            summary = await run_bulk(client, run["num_trades"])
            run["completed"] = summary["processed"] + summary["rejected"]
        else:
            summary = await run_single(client, run["num_trades"], on_progress=progress)

        run.update(status="completed", summary=summary)
    except Exception as err:
        run.update(status="failed", error=str(err))
    finally:
        run["finished_at"] = time.time()

@app.get("/")
async def index() -> FileResponse:
    return FileResponse(Path(__file__).parent / "index.html")

@app.get("/api/config")
async def config() -> dict:
    return {
        "grafana_url": GRAFANA_URL,
        "temporal_ui_url": TEMPORAL_UI_URL,
        "namespace": NAMESPACE,
        "max_bulk_trades": MAX_BULK_TRADES,
        "max_single_trades": MAX_SINGLE_TRADES,
        "default_num_trades": DEFAULT_NUM_TRADES,
        "ticker_count": len(NYSE_TICKERS),
    }

@app.get("/api/runs")
async def list_runs() -> list[dict]:
    now = time.time()
    return [
        {**r, "elapsed": (r.get("finished_at") or now) - r["started_at"]}
        for r in sorted(runs.values(), key=lambda r: r["started_at"], reverse=True)
    ]

@app.post("/api/runs")
async def start_run(req: RunRequest) -> dict:
    limit = MAX_BULK_TRADES if req.kind == "bulk" else MAX_SINGLE_TRADES

    if req.num_trades > limit:
        raise HTTPException(400, f"{req.kind} runs are limited to {limit:,} trades")

    run = {
        "id": uuid.uuid4().hex[:8],
        "kind": req.kind,
        "num_trades": req.num_trades,
        "status": "running",
        "completed": 0,
        "started_at": time.time(),
        "finished_at": None,
        "summary": None,
        "error": None,
    }
    runs[run["id"]] = run

    # Keep a reference so the task isn't garbage collected mid-run
    task = asyncio.create_task(execute(run))
    tasks.add(task)
    task.add_done_callback(tasks.discard)
    return run

def prometheus_admin(path: str, params: dict | None = None) -> None:
    query = f"?{urllib.parse.urlencode(params)}" if params else ""
    url = f"{PROMETHEUS_URL}/api/v1/admin/tsdb/{path}{query}"
    urllib.request.urlopen(urllib.request.Request(url, method="POST"), timeout=30)

@app.post("/api/metrics/clear")
async def clear_metrics() -> dict:
    """Delete the dashboard series from Prometheus (needs --web.enable-admin-api)."""
    try:
        await asyncio.to_thread(prometheus_admin, "delete_series", {"match[]": METRICS_MATCH})
        await asyncio.to_thread(prometheus_admin, "clean_tombstones")
    except Exception as err:
        raise HTTPException(502, f"Prometheus clear failed: {err}")

    return {"cleared": METRICS_MATCH}

def run() -> None:
    uvicorn.run(app, host=os.environ.get("WEB_HOST", "127.0.0.1"), port=8001)

if __name__ == "__main__":
    run()
