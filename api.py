"""
api.py
======
FastAPI bridge — connects the HTML frontend to Temporal.

Keeps HTTP concerns separate from business logic:
  - Receives order from frontend
  - Submits to Temporal via client.start_workflow()
  - Returns workflow ID immediately (non-blocking)
  - Provides status endpoint for frontend polling

Run:
    pip3 install fastapi uvicorn
    python3 api.py
"""

import uvicorn
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from temporalio.client import Client
from temporalio.common import WorkflowIDReusePolicy

from activities import OrderInput
from workflows import OrderWorkflow

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/")
async def root():
    return FileResponse("index.html")


@app.post("/api/order")
async def submit_order(order: OrderInput):
    """Submit order to Temporal — non-blocking, returns workflow ID"""
    try:
        client = await Client.connect("localhost:7233")

        handle = await client.start_workflow(
            OrderWorkflow.run,
            order,
            id=f"order-{order.order_id}",
            task_queue="orders",
            id_reuse_policy=WorkflowIDReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY
        )

        return {
            "status":      "started",
            "workflow_id": handle.id,
            "run_id":      handle.result_run_id
        }
    except Exception as e:
        return {"status": "error", "message": str(e)}


@app.get("/api/order/{order_id}")
async def get_order_status(order_id: str):
    """Poll workflow status — used by frontend for live updates"""
    try:
        client = await Client.connect("localhost:7233")
        handle = client.get_workflow_handle(f"order-{order_id}")
        desc   = await handle.describe()

        # Query workflow internal state
        try:
            status       = await handle.query(OrderWorkflow.get_status)
            current_step = await handle.query(OrderWorkflow.get_current_step)
        except Exception:
            status       = str(desc.status)
            current_step = ""

        return {
            "workflow_id":  desc.id,
            "status":       status,
            "current_step": current_step,
            "start_time":   str(desc.start_time),
        }
    except Exception as e:
        return {"status": "error", "message": str(e)}


@app.post("/api/order/{order_id}/cancel")
async def cancel_order(order_id: str):
    """Gracefully cancel a running workflow"""
    try:
        client = await Client.connect("localhost:7233")
        handle = client.get_workflow_handle(f"order-{order_id}")
        await handle.cancel()
        return {"status": "cancellation_requested", "order_id": order_id}
    except Exception as e:
        return {"status": "error", "message": str(e)}


if __name__ == "__main__":
    uvicorn.run("api:app", host="0.0.0.0", port=8000, reload=True)
