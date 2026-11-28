# Temporal learning example (Python)

A small order workflow that shows the core Temporal concepts:

| File | Concept |
|------|---------|
| `activities.py` | **Activities**: side-effecting work, retried automatically on failure |
| `workflows.py` | **Workflow**: durable, deterministic orchestration; plus a **signal** and a **query** |
| `worker.py` | **Worker**: polls a task queue and executes workflow and activity code |
| `starter.py` | **Client**: starts a workflow, queries status, sends a signal, waits for the result |

Flow: reserve inventory (first 2 attempts fail, so you can watch retries) → wait for an
`approve` signal → charge payment → send confirmation.

All activities of one order run on the **same worker machine**. Sections 1 to 5
explain the basic model with one shared queue. Section 6 explains how the code pins a
job to one machine.

The diagrams below use [Mermaid](https://mermaid.js.org/). GitHub, GitLab and VS Code
(with the built-in Markdown preview) render them as pictures.

---

## 1. The mental model

Temporal splits an application into two halves:

- **Your code** (workflows, activities, worker, client). It runs on *your* machines.
- **The Temporal Service** (here: `temporal server start-dev`). It never runs your
  code. It stores the state of every workflow and hands out work through queues.

A kitchen is a useful analogy:

| Temporal | Kitchen | In this repo |
|----------|---------|--------------|
| Workflow | The recipe: the order of steps, and what to do when a step fails | `OrderWorkflow` in `workflows.py` |
| Activity | One step that touches the real world: chop, bake, plate | `reserve_inventory`, `charge_payment`, `send_confirmation` |
| Worker | A cook who knows some recipes and some steps | `worker.py` |
| Task queue | The ticket rail where orders wait for a cook | `"order-queue"` |
| Temporal Service | The head chef's notebook: writes down every step that finished | `temporal server start-dev` |
| Client | The waiter who places an order and later brings back the result | `starter.py` |

The important idea: **the notebook (event history) is the source of truth, not the
cook's memory.** If a cook leaves mid-recipe, another cook reads the notebook and
continues from the exact step where the first cook stopped.

```mermaid
flowchart LR
    subgraph YOURS["Your processes"]
        C["Client<br/>starter.py"]
        subgraph W["Worker process (worker.py)"]
            WF["Workflow code<br/>OrderWorkflow"]
            ACT["Activity code<br/>reserve / charge / email"]
        end
    end

    subgraph TS["Temporal Service (localhost:7233)"]
        TQ[["Task queue<br/>order-queue"]]
        H[("Event history<br/>one per workflow run")]
    end

    EXT["Outside world<br/>DB, payment API, email"]

    C -- "start / signal / query / result" --> TS
    W -- "poll for tasks" --> TQ
    W -- "report results and commands" --> H
    ACT -- "real side effects" --> EXT
```

Note the arrow directions: **the worker always calls the service**, never the other
way round. The worker polls ("is there work for `order-queue`?"), so it can run
behind a firewall with no open ports.

---

## 2. The definition part (writing code, nothing runs yet)

Defining code only *describes* work. Importing `workflows.py` does not start anything.

### 2.1 Activities: `activities.py`

```python
@activity.defn
async def reserve_inventory(item: str) -> str:
    ...
```

- An activity is a normal function marked with `@activity.defn`.
- Put anything here that talks to the outside world: HTTP calls, database writes,
  files, random numbers, the current time.
- Activities **can fail**. Temporal retries them according to a retry policy.
- Activities should be **idempotent** where possible (safe to run twice), because a
  retry can run after a partial success, for example after a network timeout.

### 2.2 Workflow: `workflows.py`

```python
@workflow.defn
class OrderWorkflow:
    @workflow.run           # entry point: one per workflow
    async def run(self, order: Order) -> str: ...

    @workflow.signal        # message IN: changes state
    def approve(self) -> None: ...

    @workflow.query         # read-only peek at state
    def get_status(self) -> str: ...
```

- The workflow is the **orchestrator**. It decides *which* activity runs, *when*, and
  *what happens on failure*. It does not do the I/O itself.
- `workflow.execute_activity(...)` does not call the function directly. It asks
  Temporal to schedule the activity, then waits for the result.
- `workflow.wait_condition(...)` and `workflow.sleep(...)` are **durable waits**. The
  workflow can wait for seconds or months, and no process needs to stay alive.
- **Workflow code must be deterministic.** Given the same history, it must make the
  same decisions every time. So no `random`, no `datetime.now()`, no network calls
  in workflow code. Section 4 explains why.

### 2.3 Worker: `worker.py`

```python
Worker(
    client,
    task_queue="order-queue",
    workflows=[OrderWorkflow],
    activities=[reserve_inventory, charge_payment, send_confirmation],
)
```

- The worker is a **process that hosts your code**. It registers which workflow types
  and activity functions it can run, and which task queue it listens to.
- You can run many copies of the same worker for scale and high availability. They
  share the queue.
- A worker is stateless. You can kill it at any time. Section 4 shows why.

This is the basic form. The real `worker.py` creates two `Worker` objects so that a
job can be pinned to one machine. Section 6 explains it.

### 2.4 Client: `starter.py`

- The client is any program that talks to the Temporal Service: a script, a web API,
  or the `temporal` CLI.
- It does not run workflow code. It only sends requests: start, signal, query, cancel,
  get result.

```mermaid
classDiagram
    class OrderWorkflow {
        status: str
        approved: bool
        run(order) str
        approve() signal
        get_status() query
    }
    class Activities {
        reserve_inventory(item) str
        charge_payment(amount) str
        send_confirmation(email) str
    }
    class Worker {
        task_queue: order-queue
        workflows: OrderWorkflow
        activities: reserve, charge, email
    }
    class Client {
        start_workflow()
        signal()
        query()
        result()
    }
    OrderWorkflow ..> Activities : schedules via execute_activity
    Worker o-- OrderWorkflow : hosts
    Worker o-- Activities : hosts
    Client ..> OrderWorkflow : starts, signals, queries (through the service)
```

---

## 3. The running part (what happens when you run it)

You start three processes:

1. `temporal server start-dev`: the service. It holds queues and histories.
2. `uv run worker.py`: connects and starts **long-polling** `order-queue`. It sits idle
   until work appears.
3. `uv run starter.py`: asks the service to start a workflow.

Two kinds of task go through the queue:

- **Workflow task**: "run the workflow code forward until it blocks, then tell me what
  it wants next." The worker returns **commands**, such as *schedule this activity*
  or *complete the workflow*.
- **Activity task**: "run this one activity function with these arguments." The worker
  returns the **result** or the **error**.

The diagrams in this section show the basic model with one shared queue. Section 6
adds the step that pins the job to one machine; everything else stays the same.

### 3.1 Step by step

```mermaid
sequenceDiagram
    autonumber
    participant C as Client (starter.py)
    participant S as Temporal Service
    participant W as Worker (worker.py)

    C->>S: start_workflow(OrderWorkflow, order)
    Note over S: history: WorkflowExecutionStarted
    S->>W: workflow task (worker was polling)
    Note over W: run() executes until<br/>execute_activity(reserve_inventory)
    W->>S: command: ScheduleActivityTask(reserve_inventory)
    Note over S: history: ActivityTaskScheduled

    loop retry policy: attempts 1 and 2 fail
        S->>W: activity task (attempt N)
        W->>W: reserve_inventory("book")
        W-->>S: failure: RuntimeError
        Note over S: wait 1s, 2s (backoff), then retry
    end
    S->>W: activity task (attempt 3)
    W->>S: result "reservation-for-book"
    Note over S: history: ActivityTaskCompleted

    S->>W: workflow task
    Note over W: run() continues, reaches<br/>wait_condition(approved). Blocks.
    W->>S: no new commands
    Note over S,W: Nothing runs now. The workflow only exists<br/>as history in the service. It could wait for weeks.

    C->>S: query get_status
    S->>W: query task
    W-->>C: "waiting for approval"

    C->>S: signal approve
    Note over S: history: WorkflowExecutionSignaled
    S->>W: workflow task
    Note over W: approve() sets approved=True,<br/>run() wakes up, schedules charge_payment
    W->>S: command: ScheduleActivityTask(charge_payment)

    Note over S,W: charge_payment and send_confirmation<br/>follow the same schedule / run / complete cycle

    W->>S: command: CompleteWorkflowExecution(result)
    Note over S: history: WorkflowExecutionCompleted
    S-->>C: handle.result() returns the result string
```

Points to notice:

- The **worker owns no state between tasks**. Each task comes with what the worker
  needs, and the worker reports back what happened.
- **Retries are done by the service**, not by your code. Your activity just raises.
  That is why you see tracebacks in the worker log for attempts 1 and 2. They are
  logged, then Temporal schedules the next attempt.
- **While the workflow waits, nothing is running.** No thread, no sleep loop. The
  service holds the history, and a signal or timer creates the next workflow task.

### 3.2 The event history of a real run

`temporal workflow show --workflow-id <id>` prints the history of one run.
This is a real run of `starter.py`:

```
 1  WorkflowExecutionStarted     client called start_workflow
 2  WorkflowTaskScheduled        |
 3  WorkflowTaskStarted          | worker runs run() up to the first activity
 4  WorkflowTaskCompleted        |
 5  ActivityTaskScheduled        reserve_inventory queued (attempts 1, 2 fail here)
 6  WorkflowExecutionSignaled    "approve" arrived while reserve was still retrying
 7  WorkflowTaskScheduled        |
 8  WorkflowTaskStarted          | worker records approved=True;
 9  WorkflowTaskCompleted        | run() is still waiting on reserve_inventory
10  ActivityTaskStarted          attempt 3 (only the last attempt is written)
11  ActivityTaskCompleted        "reservation-for-book"
12-14  WorkflowTask...           run() passes wait_condition at once (already approved)
15  ActivityTaskScheduled        charge_payment
16  ActivityTaskStarted
17  ActivityTaskCompleted
18-20  WorkflowTask...
21  ActivityTaskScheduled        send_confirmation
22  ActivityTaskStarted
23  ActivityTaskCompleted
24-26  WorkflowTask...
27  WorkflowExecutionCompleted   result returned to the client
```

Two lessons from this real history:

1. **Failed retry attempts are not separate events.** Temporal writes only the final
   attempt's `ActivityTaskStarted`. To see retries in progress, look at the pending
   activity in the Web UI (attempt count, last failure) or at the worker log.
2. **Signals can arrive at any time.** `starter.py` sleeps 3 seconds and then signals.
   Here the signal arrived while `reserve_inventory` was still retrying. Temporal
   stored it (event 6), the `approve` handler set the flag, and later
   `wait_condition` returned at once. Nothing was lost. This is why workflow
   state lives in fields like `self.approved` and not in local timing assumptions.

---

## 4. Why the worker can crash: replay

When a worker gets a workflow task for a workflow it does not have in memory (because
it restarted, or a different worker took over), it does not continue from a memory
snapshot. It **replays**: it runs `run()` again from the top, and each
`execute_activity` call is answered from history instead of running the activity again.

```mermaid
sequenceDiagram
    participant S as Temporal Service
    participant W1 as Worker A
    participant W2 as Worker B (or A restarted)

    S->>W1: workflow task
    W1->>S: schedule reserve_inventory
    S->>W1: activity task
    W1->>S: completed "reservation-for-book"
    Note over W1: workflow now waits for approve
    W1-xW1: process killed (Ctrl+C)

    Note over S: history kept safe:<br/>Started, ActivityCompleted(reserve)

    Note over S: signal approve arrives
    S->>W2: workflow task + full history
    Note over W2: REPLAY run() from the top:<br/>execute_activity(reserve) answered from history,<br/>activity does NOT run again
    Note over W2: wait_condition passes (signal in history),<br/>new code path: schedule charge_payment
    W2->>S: command: ScheduleActivityTask(charge_payment)
```

This is why **workflow code must be deterministic**. During replay, the code must
make the same decisions in the same order as the first time, so that each step lines
up with its event in the history. If `run()` called `random.random()` to choose
between two activities, the replay could choose differently from the history, and
Temporal reports a *non-determinism error*.

The rule of thumb:

| Put it in a **workflow** | Put it in an **activity** |
|--------------------------|---------------------------|
| Decisions, ordering, loops, branches | Network calls, DB reads and writes |
| Waiting: `workflow.sleep`, `wait_condition` | Reading files, environment, current time |
| Retry and timeout settings | Random numbers, UUIDs for external systems |
| Reacting to signals | Anything that can fail for reasons outside your code |

If you need time or randomness in a workflow, use `workflow.now()` and
`workflow.random()`. Temporal records them, so replay gets the same values.

---

## 5. Lifecycle summary

```mermaid
stateDiagram-v2
    [*] --> Running: client starts workflow
    Running --> WaitingOnActivity: execute_activity
    WaitingOnActivity --> WaitingOnActivity: activity failed, retry with backoff
    WaitingOnActivity --> Running: activity completed
    WaitingOnActivity --> Failed: retries exhausted
    Running --> WaitingOnSignal: wait_condition(approved)
    WaitingOnSignal --> Running: signal approve
    Running --> Completed: run() returns
    Completed --> [*]
    Failed --> [*]
```

In every waiting state, no worker needs to be alive. The workflow exists only as its
history in the Temporal Service, until the next event (activity result, signal,
timer) produces a new workflow task.

---

## 6. Running a whole job on one machine

With one shared queue, every activity task goes to whichever worker polls first. With
many workers, one order could reserve on machine A, charge on machine B and email on
machine A. That is fine when activities share nothing, but some jobs need one machine
end to end. For example: step 1 downloads a large file to local disk, and steps 2 and 3
process that file.

### 6.1 The pattern: a private queue per worker

Each worker process polls **two** queues:

| Queue | Who polls it | What runs there |
|-------|--------------|-----------------|
| `order-queue` (shared) | every worker | workflow tasks, and `get_worker_task_queue` |
| `order-host-<hostname>-<random>` (private) | only this worker process | `reserve_inventory`, `charge_payment`, `send_confirmation` |

The private queue name is made once when the worker process starts
(`WORKER_TASK_QUEUE` in `activities.py`). The random part makes it unique, even when you
run two workers on one host.

The workflow does this:

1. Run `get_worker_task_queue` on the **shared** queue. Any free worker picks it up and
   returns **its own** private queue name.
2. Run every other activity with `task_queue=<that private queue>`. Only that one
   worker polls the queue, so only that worker can run them. Retries also stay there.

```mermaid
flowchart TB
    subgraph TS["Temporal Service"]
        SQ[["order-queue (shared)"]]
        QA[["order-host-A"]]
        QB[["order-host-B"]]
    end

    subgraph MA["Machine A: worker.py"]
        A1["shared Worker<br/>OrderWorkflow, get_worker_task_queue"]
        A2["private Worker<br/>reserve, charge, email"]
    end

    subgraph MB["Machine B: worker.py"]
        B1["shared Worker<br/>OrderWorkflow, get_worker_task_queue"]
        B2["private Worker<br/>reserve, charge, email"]
    end

    A1 -- polls --> SQ
    B1 -- polls --> SQ
    A2 -- polls --> QA
    B2 -- polls --> QB
```

```mermaid
sequenceDiagram
    participant S as Temporal Service
    participant A as Worker on machine A
    participant B as Worker on machine B

    Note over S: workflow schedules get_worker_task_queue<br/>on the shared queue
    S->>A: activity task (A polled first)
    A->>S: "order-host-A"
    Note over S: the workflow stores host_queue = "order-host-A"
    S->>A: reserve_inventory (queue order-host-A)
    A->>S: result
    S->>A: charge_payment (queue order-host-A)
    A->>S: result
    S->>A: send_confirmation (queue order-host-A)
    A->>S: result
    Note over B: B is busy with other jobs.<br/>It never sees this job's activities.
```

The workflow **code** can still run on any worker. That is fine: workflow code only
makes decisions and touches nothing on the machine. Section 4 explains why. The
activities, which do the real work, all run on the pinned machine.

### 6.2 What happens when the pinned machine dies

If machine A dies, nobody polls `order-host-A` again. Without a limit, the next
activity would wait in that queue forever. So every pinned activity sets
`schedule_to_start_timeout=10s`: "if no worker starts this task within 10 seconds,
fail it." That timeout is not retried, because a retry would go to the same dead queue.

The workflow catches this timeout and **restarts the job from step 1 on another
machine**, up to `MAX_MACHINE_ATTEMPTS` times:

```mermaid
sequenceDiagram
    participant S as Temporal Service
    participant A as Worker on machine A
    participant B as Worker on machine B

    S->>A: get_worker_task_queue
    A->>S: "order-host-A"
    S->>A: reserve_inventory
    A->>S: result
    Note over S: workflow waits for approve
    A-xA: machine A dies
    Note over S: signal approve arrives
    S->>B: workflow task (replay on B)
    Note over S: charge_payment waits in order-host-A,<br/>nobody polls it
    Note over S: 10s later: schedule-to-start timeout
    S->>B: workflow task: ActivityError(SCHEDULE_TO_START)
    Note over B: workflow catches it, restarts the job
    S->>B: get_worker_task_queue
    B->>S: "order-host-B"
    Note over S,B: reserve, charge, email all run on B
```

This was tested: a job pinned to worker A waited for approval, worker A was killed with
`kill -9`, and the job was signaled. About 10 seconds later the worker B log showed:

```
WARNING:temporalio.workflow:Lost order-host-...-d7344879, restarting job
INFO:temporalio.workflow:Job pinned to order-host-...-6b2af3d8
INFO:temporalio.activity:Reserving pen on order-host-...-6b2af3d8
INFO:temporalio.activity:Charging $2.50 on order-host-...-6b2af3d8
INFO:temporalio.activity:Emailing a@b.com on order-host-...-6b2af3d8
```

### 6.3 Tradeoffs

- **A restart runs the earlier steps again.** After a machine dies, `reserve_inventory`
  runs again on the new machine. That is the purpose of the pattern, because the local
  state on the old machine is gone. But it means the activities must be safe to run
  twice (idempotent). In a real system, use the order ID as an idempotency key with the
  inventory and payment services.
- **Long activities need heartbeats.** `schedule_to_start_timeout` only detects a dead
  machine *between* activities. If the machine dies *during* a 1-hour activity, you
  find out only when `start_to_close_timeout` expires. For long activities, call
  `activity.heartbeat()` regularly and set `heartbeat_timeout`, so Temporal notices
  within seconds.
- **Choose the timeout with care.** `schedule_to_start_timeout` must be longer than the
  time a task normally waits while the worker is busy. If it is too short, a slow but
  healthy machine looks dead.
- **Simpler alternative.** If the steps are short and do not need separate retries,
  put them all in **one** activity. One activity always runs in one process. You lose
  per-step retries and per-step history, but you need no pinning code.

---

## Setup

```sh
brew install temporal   # Temporal CLI, includes a local dev server
uv sync                 # installs the temporalio SDK
```

## Run (three terminals)

```sh
# 1. Local Temporal server + Web UI at http://localhost:8233
temporal server start-dev

# 2. Worker
uv run worker.py

# 3. Start a workflow
uv run starter.py
```

Open http://localhost:8233 and click the workflow to see its event history.
The worker terminal shows a traceback for each failed `reserve_inventory` attempt.
These failures are intentional (see `FAIL_FIRST_N_ATTEMPTS` in `activities.py`).

## Experiments to try

1. **Durability**: start a workflow with the CLI and leave it waiting for approval:
   ```sh
   temporal workflow start --type OrderWorkflow --task-queue order-queue \
     --workflow-id my-order --input '{"item":"pen","amount":2.5,"email":"a@b.com"}'
   ```
   Kill the worker (Ctrl+C), restart it, then signal it. It resumes where it stopped:
   ```sh
   temporal workflow query  --workflow-id my-order --type get_status
   temporal workflow signal --workflow-id my-order --name approve
   temporal workflow result --workflow-id my-order
   ```
   This is the replay from section 4, live.
2. **No worker at all**: stop the worker and run `uv run starter.py`. The workflow
   starts but nothing happens: the task waits in `order-queue`. Start the worker and it
   picks up the task. The client and the worker never talk to each other directly.
3. **Retries**: set `FAIL_FIRST_N_ATTEMPTS = 10` in `activities.py` and watch the
   activity retry 5 times and then fail the workflow (`WorkflowFailureError`).
4. **Timers**: add `await workflow.sleep(timedelta(minutes=1))` before charging payment.
   Restart the worker during the sleep; the timer still fires on time.
5. **One machine per job**: run `uv run worker.py` in two terminals, then run
   `uv run starter.py` a few times. Each worker log shows complete jobs: every
   `Reserving`, `Charging` and `Emailing` line of one job names the same queue. Then
   start a job with the CLI command from experiment 1, see which worker logged
   `Job pinned to`, kill that worker, and signal the job. About 10 seconds later the
   other worker restarts the job from step 1 (section 6.2).
