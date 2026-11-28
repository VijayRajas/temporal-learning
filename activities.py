"""Activities: ordinary functions that do real work (I/O, API calls, DB writes).

Activities may fail and be retried by Temporal. They do not need to be
deterministic, unlike workflow code.
"""

import socket
import uuid

from temporalio import activity

# Set above 5 (the workflow's maximum_attempts) to see the workflow fail.
FAIL_FIRST_N_ATTEMPTS = 2

# A task queue that only THIS worker process polls. Activities sent to it can
# only run in this process, so a job pinned to it stays on one machine.
WORKER_TASK_QUEUE = f"order-host-{socket.gethostname()}-{uuid.uuid4().hex[:8]}"


@activity.defn
async def get_worker_task_queue() -> str:
    """Runs on the shared queue. Returns the queue of the worker that picked it up."""
    return WORKER_TASK_QUEUE


@activity.defn
async def reserve_inventory(item: str) -> str:
    attempt = activity.info().attempt
    activity.logger.info("Reserving %s on %s (attempt %d)",
                         item, activity.info().task_queue, attempt)
    # Simulate a flaky external service: the first 2 attempts fail.
    # Temporal retries automatically; activity.info().attempt starts at 1.
    if attempt <= FAIL_FIRST_N_ATTEMPTS:
        raise RuntimeError(f"Inventory service unavailable (attempt {attempt})")
    return f"reservation-for-{item}"


@activity.defn
async def charge_payment(amount: float) -> str:
    activity.logger.info("Charging $%.2f on %s", amount, activity.info().task_queue)
    return f"payment-{amount:.2f}-ok"


@activity.defn
async def send_confirmation(email: str) -> str:
    activity.logger.info("Emailing %s on %s", email, activity.info().task_queue)
    return f"email sent to {email}"
