"""Workflows: durable orchestration code.

Workflow code must be deterministic: no direct I/O, random, or system time.
Put side effects in activities. Temporal records every step, so if the worker
crashes, the workflow resumes exactly where it stopped.
"""

from dataclasses import dataclass
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, TimeoutError, TimeoutType

with workflow.unsafe.imports_passed_through():
    from activities import (
        charge_payment,
        get_worker_task_queue,
        reserve_inventory,
        send_confirmation,
    )

# How many times to restart the job on a new machine if its machine disappears.
MAX_MACHINE_ATTEMPTS = 3


@dataclass
class Order:
    item: str
    amount: float
    email: str


@workflow.defn
class OrderWorkflow:
    def __init__(self) -> None:
        self.status = "started"
        self.approved = False

    @workflow.run
    async def run(self, order: Order) -> str:
        for machine_attempt in range(1, MAX_MACHINE_ATTEMPTS + 1):
            # Step 0: runs on the shared queue, so any worker can take it.
            # That worker returns its own private queue. From now on, every
            # activity goes to that queue, so the whole job runs on one machine.
            host_queue = await workflow.execute_activity(
                get_worker_task_queue, start_to_close_timeout=timedelta(seconds=10),
            )
            workflow.logger.info("Job pinned to %s", host_queue)
            try:
                return await self._run_on(host_queue, order)
            except ActivityError as err:
                if not _machine_lost(err) or machine_attempt == MAX_MACHINE_ATTEMPTS:
                    raise
                # Nobody polled the pinned queue in time: that machine is gone.
                # Start the job again from step 1 on another machine.
                workflow.logger.warning("Lost %s, restarting job", host_queue)
        raise AssertionError("unreachable")

    async def _run_on(self, host_queue: str, order: Order) -> str:
        retry = RetryPolicy(initial_interval=timedelta(seconds=1), maximum_attempts=5)

        async def run_activity(fn, arg):
            return await workflow.execute_activity(
                fn, arg,
                task_queue=host_queue,
                # If no worker picks the task up within 10s, the machine is gone.
                schedule_to_start_timeout=timedelta(seconds=10),
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=retry,
            )

        self.status = "reserving inventory"
        reservation = await run_activity(reserve_inventory, order.item)

        # Durable wait: the workflow can sleep for seconds or months here.
        # It continues when the "approve" signal arrives.
        self.status = "waiting for approval"
        await workflow.wait_condition(lambda: self.approved)

        self.status = "charging payment"
        payment = await run_activity(charge_payment, order.amount)

        self.status = "sending confirmation"
        email = await run_activity(send_confirmation, order.email)

        self.status = "done"
        return f"{reservation} | {payment} | {email}"

    @workflow.signal
    def approve(self) -> None:
        """Signal: send data/events INTO a running workflow."""
        self.approved = True

    @workflow.query
    def get_status(self) -> str:
        """Query: read workflow state without changing it."""
        return self.status


def _machine_lost(err: ActivityError) -> bool:
    return (
        isinstance(err.cause, TimeoutError)
        and err.cause.type == TimeoutType.SCHEDULE_TO_START
    )
