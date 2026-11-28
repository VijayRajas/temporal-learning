"""Starter: client that starts a workflow, queries it, signals it, gets result."""

import asyncio
import uuid

from temporalio.client import Client

from worker import TASK_QUEUE
from workflows import Order, OrderWorkflow


async def main() -> None:
    client = await Client.connect("localhost:7233")

    handle = await client.start_workflow(
        OrderWorkflow.run,
        Order(item="book", amount=19.99, email="reader@example.com"),
        id=f"order-{uuid.uuid4()}",
        task_queue=TASK_QUEUE,
    )
    print(f"Started workflow {handle.id}")

    await asyncio.sleep(3)
    print("Status:", await handle.query(OrderWorkflow.get_status))

    print("Sending approve signal...")
    await handle.signal(OrderWorkflow.approve)

    result = await handle.result()
    print("Result:", result)


if __name__ == "__main__":
    asyncio.run(main())
