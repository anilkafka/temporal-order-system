"""
starter.py
==========
Submits order workflows to Temporal.

The starter is a Temporal client — it doesn't execute workflows,
it just tells Temporal to run them. The worker picks them up.

Think of this as the Kafka producer — it puts messages on the queue,
the consumer (worker) picks them up and processes them.

Usage:
    python3 starter.py success
    python3 starter.py payment_fail
    python3 starter.py out_of_stock
    python3 starter.py query ord-8821        ← query running workflow
    python3 starter.py cancel ord-8821       ← cancel running workflow
"""

import asyncio
import logging
import sys
import uuid

from temporalio.client import Client
from temporalio.common import WorkflowIDReusePolicy

from activities import OrderInput
from workflows import OrderWorkflow

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [STARTER] %(message)s"
)
log = logging.getLogger(__name__)

TASK_QUEUE = "orders"

# ─────────────────────────────────────────────────────────────
# ORDER SCENARIOS
# ─────────────────────────────────────────────────────────────
SCENARIOS = {
    "success": OrderInput(
        order_id=f"ord-{uuid.uuid4().hex[:6]}",
        sku="sku_999",
        qty=5,
        email="customer@example.com",
        phone="+1-555-0100",
        shipping_address="123 Main St Boston MA",
        card_last4="4242",
        force_fail_payment=False,
    ),
    "payment_fail": OrderInput(
        order_id=f"ord-{uuid.uuid4().hex[:6]}",
        sku="sku_999",
        qty=2,
        email="customer2@example.com",
        phone="+1-555-0200",
        shipping_address="456 Oak Ave Cambridge MA",
        card_last4="0002",
        force_fail_payment=True,   # triggers payment failure + compensation
    ),
    "out_of_stock": OrderInput(
        order_id=f"ord-{uuid.uuid4().hex[:6]}",
        sku="sku_888",
        qty=99,                    # more than available stock (only 3)
        email="customer3@example.com",
        phone="+1-555-0300",
        shipping_address="789 Pine St Salem MA",
        card_last4="4242",
        force_fail_payment=False,
    ),
}


# ─────────────────────────────────────────────────────────────
# SUBMIT ORDER
# Non-blocking — returns immediately with workflow ID
# Frontend polls /api/order/{id} for status updates
# ─────────────────────────────────────────────────────────────
async def submit_order(client: Client, order: OrderInput) -> str:
    log.info(f"Submitting order: {order.order_id}")
    log.info(f"SKU={order.sku} QTY={order.qty} CARD=****{order.card_last4}")

    result = await client.execute_workflow(
        OrderWorkflow.run,
        order,
        id=f"order-{order.order_id}",
        task_queue=TASK_QUEUE,
        id_reuse_policy=WorkflowIDReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY
    )

    log.info(f"Workflow complete: {result}")
    return result


# ─────────────────────────────────────────────────────────────
# QUERY — ask a running workflow for its current state
# Does not affect workflow execution
# ─────────────────────────────────────────────────────────────
async def query_order(client: Client, order_id: str):
    log.info(f"Querying workflow: order-{order_id}")

    handle = client.get_workflow_handle(f"order-{order_id}")

    status       = await handle.query(OrderWorkflow.get_status)
    current_step = await handle.query(OrderWorkflow.get_current_step)

    log.info(f"Status: {status}")
    log.info(f"Current step: {current_step}")

    return {"status": status, "current_step": current_step}


# ─────────────────────────────────────────────────────────────
# CANCEL — gracefully cancel a running workflow
# Workflow gets a chance to run cleanup/compensation
# ─────────────────────────────────────────────────────────────
async def cancel_order(client: Client, order_id: str):
    log.info(f"Cancelling workflow: order-{order_id}")

    handle = client.get_workflow_handle(f"order-{order_id}")
    await handle.cancel()

    log.info(f"Cancellation requested for order-{order_id}")
    log.info("Workflow will clean up and stop gracefully")


# ─────────────────────────────────────────────────────────────
# ENTRY POINT
# ─────────────────────────────────────────────────────────────
async def main():
    client = await Client.connect("localhost:7233")

    if len(sys.argv) < 2:
        print("Usage:")
        print("  python3 starter.py success")
        print("  python3 starter.py payment_fail")
        print("  python3 starter.py out_of_stock")
        print("  python3 starter.py query <order_id>")
        print("  python3 starter.py cancel <order_id>")
        sys.exit(1)

    command = sys.argv[1]

    if command in SCENARIOS:
        await submit_order(client, SCENARIOS[command])

    elif command == "query":
        if len(sys.argv) < 3:
            print("Usage: python3 starter.py query <order_id>")
            sys.exit(1)
        await query_order(client, sys.argv[2])

    elif command == "cancel":
        if len(sys.argv) < 3:
            print("Usage: python3 starter.py cancel <order_id>")
            sys.exit(1)
        await cancel_order(client, sys.argv[2])

    else:
        print(f"Unknown command: {command}")
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())
