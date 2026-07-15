"""
worker.py
=========
Starts the Temporal worker that executes workflows and activities.

The worker:
  - Connects to Temporal server
  - Registers which workflows and activities it can handle
  - Polls the task queue continuously for work
  - Executes tasks and reports results back to Temporal

Think of this as the Kafka consumer loop — always running,
always ready to process the next message off the queue.
"""

import asyncio
import logging

from temporalio.client import Client
from temporalio.worker import Worker

from activities import ALL_ACTIVITIES
from workflows import OrderWorkflow

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [WORKER] %(message)s"
)
log = logging.getLogger(__name__)

TASK_QUEUE = "orders"


async def main():
    log.info("Connecting to Temporal server...")
    client = await Client.connect("localhost:7233")

    worker = Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[OrderWorkflow],
        activities=ALL_ACTIVITIES,
    )

    log.info(f"Worker started — polling task queue: {TASK_QUEUE}")
    log.info("Open http://localhost:8233 to see workflows in Web UI")
    log.info("Press Ctrl+C to stop")

    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
