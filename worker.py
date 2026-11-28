"""Worker: process that polls task queues and runs workflow + activity code.

Each worker process polls two queues:
- the shared "order-queue": workflow tasks, and the step that picks a machine
- its own private queue: the real activities of jobs pinned to this machine
"""

import asyncio
import logging

from temporalio.client import Client
from temporalio.worker import Worker

from activities import (
    WORKER_TASK_QUEUE,
    charge_payment,
    get_worker_task_queue,
    reserve_inventory,
    send_confirmation,
)
from workflows import OrderWorkflow

TASK_QUEUE = "order-queue"


async def main() -> None:
    logging.basicConfig(level=logging.INFO)
    client = await Client.connect("localhost:7233")
    shared = Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[OrderWorkflow],
        activities=[get_worker_task_queue],
    )
    private = Worker(
        client,
        task_queue=WORKER_TASK_QUEUE,
        activities=[reserve_inventory, charge_payment, send_confirmation],
    )
    print(f"Worker polling '{TASK_QUEUE}' and '{WORKER_TASK_QUEUE}'. Ctrl+C to stop.")
    await asyncio.gather(shared.run(), private.run())


if __name__ == "__main__":
    asyncio.run(main())
