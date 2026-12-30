# Jobbers as a Self-Hosted FaaS Platform

Jobbers can be read as a self-hosted, Python-native **Function as a Service** platform: you register plain async functions, and the framework takes over invoking them, chaining them into workflows, scheduling them, keeping them running, and letting you watch and manage them in flight. This document reframes the pieces already documented elsewhere ([quickstart.md](quickstart.md), [dag-composition.md](dag-composition.md), [interacting-with-tasks.md](interacting-with-tasks.md), [interacting-with-dags.md](interacting-with-dags.md), [operations.md](operations.md)) around that lens, and maps each FaaS concept to its Jobbers equivalent.

Where a hosted FaaS (Lambda, Cloud Functions, Azure Functions) buys you infrastructure elasticity in exchange for vendor lock-in, cold starts, and per-invocation billing, Jobbers buys you the *programming model* — functions as the unit of deployment, event-driven invocation, orchestration, and lifecycle visibility — while running entirely on infrastructure you own (Redis and/or SQL, plus your own compute for workers). There's no sandboxing or multi-tenant isolation between functions: everything runs as trusted code inside your own worker processes.

---

## The building block: a function, not a class or service

A Jobbers "function" is just an async Python function with a decorator:

```python
from jobbers.registry import register_task

@register_task(name="send_email", version=1, max_retries=3, retry_delay=60)
async def send_email(recipient: str, subject: str, **kwargs):
    ...
```

`name` + `version` is the function's identity — analogous to a Lambda function's ARN + version/alias. A worker that receives an invocation for a `(name, version)` it doesn't recognize doesn't error, it marks the invocation `DROPPED` — the equivalent of invoking a function that was deleted or never deployed to that worker pool.

Registration also carries the operational contract that's normally bolted on separately in hosted FaaS: timeout, retry/backoff policy, dead-letter behavior, and heartbeat interval for long-running work. See [task-definition-reference.md](task-definition-reference.md) for the full option set.

---

## Invoking functions

There are three ways to trigger a function, all converging on the same execution path (`TaskProcessor`):

| Trigger | How | FaaS analogue |
| --- | --- | --- |
| Direct call | `await my_fn.submit(queue=..., **kwargs)` or `POST /submit-task` | Synchronous/async invoke |
| Delayed call | `await my_fn.schedule(run_at, **kwargs)` or `POST /schedule-task` | EventBridge Scheduler / delayed invoke |
| Chained call | Node in a DAG (see below) | Step Functions state, event-driven chaining |

Every invocation gets a durable, queryable record from the moment it's created — `unsubmitted → submitted → started → completed/failed/...`. Unlike a fire-and-forget event bus, you never have to reconstruct "did this run?" from logs; `GET /task-status/{id}` (or the admin UI) answers it directly.

---

## Composing functions into workflows (DAGs)

Individual functions compose into directed acyclic graphs, Jobbers' equivalent of a Step Functions state machine or an Airflow DAG — but authored as **Mermaid flowcharts**, the same diagram format used for submission, cron scheduling, and live status rendering:

```mermaid
flowchart TD
    A["extract_data:heavy(source=warehouse)"]
    B["process_chunk_a"]
    C["process_chunk_b"]
    D["merge_results"]
    E["notify_slack(channel=ops)"]

    A --> B
    A --> C
    B --> D
    C --> D
    D --> E
```

- `-->` is a success edge (run downstream on completion). There is no error edge: a permanent failure halts the run, stuck and resumable once the cause is fixed. A function that wants a `Catch`-style fallback catches its own error and returns a result saying so (see [Handling failures](task-design-guide.md#handling-failures)).
- Fan-out/fan-in are inferred from graph shape; a node with multiple incoming edges automatically becomes a collector that waits on all of its predecessors.
- Results flow forward: a downstream function reads an upstream result via `parent_results()` or by declaring `Annotated[T, FromParent("key")]` — the closest Jobbers equivalent to piping one Lambda's output into the next state's input.
- Branch counts that aren't known until runtime are supported via **dynamic fan-out** (`DynamicFanOut` / the `==>` … `--o` diagram edges) — a function returns a variable number of children at execution time, each spawned as its own node.
- *Which* function runs next can also be decided at runtime, via a **router node** — a rhombus in the diagram naming a pure `@register_router` function that picks one of the candidate tasks the diagram declares. Closest to a Step Functions `Choice` state, except the predicate is ordinary Python rather than a JSONPath expression.

Graphs are submitted the same way whether authored in Python (`DAGNode`) or as a diagram over `POST /submit-dag`. See [dag-composition.md](dag-composition.md) and [mermaid-dag-spec.md](mermaid-dag-spec.md).

---

## Scheduling

Jobbers has a single underlying primitive — the delayed-execution scheduler — that covers three scenarios a hosted FaaS usually splits across separate services:

| Scenario | Mechanism | Hosted-FaaS equivalent |
| --- | --- | --- |
| Run once, later | `.schedule(run_at, ...)` / `POST /schedule-task` | EventBridge Scheduler one-time rule |
| Run automatically after a failure | `retry_delay` + `backoff_strategy` on `@register_task` — the worker re-schedules the task itself, no separate call needed | DLQ redrive / Step Functions retry |
| Run repeatedly, on a cron expression | Cron DAG: `POST /cron-dags` with a `cron_expr` and a diagram (a single-task DAG works fine) | EventBridge cron rule / Cloud Scheduler |

Retries and one-shot delayed execution literally share the same storage and dispatch path (`TaskSchedulerProtocol` → the Scheduler process, which polls a due-time sorted set and re-queues). A cron entry additionally supports `concurrency_policy: skip_if_running` to prevent overlapping runs, and can be paused (`enabled: false`) without losing its schedule. See [interacting-with-dags.md §2](interacting-with-dags.md#2-cron-dags).

---

## Managing running work

Every invocation — standalone function or a node inside a DAG run — can be cancelled regardless of where it is in its lifecycle:

| State at cancel time | Effect |
| --- | --- |
| `submitted` (enqueued, not yet picked up) | Removed from the queue, marked `cancelled` immediately |
| `scheduled` (waiting for a future run) | Removed from the scheduler, marked `cancelled` immediately |
| `started` (actively executing) | Request stored with the task's heartbeat and pushed over Redis pub/sub; the worker interrupts the coroutine at its next `await` (a worker that missed the push finds the stored request within its cancel-poll interval) |

Single-function cancellation: `POST /task/{task_id}/cancel` (or `POST /tasks/cancel` for a batch). A whole DAG run is managed as a group rather than task-by-task: `POST /dags/{dag_run_id}/cancel` stops every non-terminal node in one call, and `POST /dags/{dag_run_id}/resume` retries every `FAILED`/`STALLED`/`CANCELLED`/`DROPPED` node from its stored parameters — the primary recovery path for a workflow, distinct from redriving an individual function out of the dead letter queue. See [interacting-with-tasks.md §3](interacting-with-tasks.md#3-cancelling-tasks) and [interacting-with-dags.md](interacting-with-dags.md).

Functions that exhaust their retries and are registered with `dead_letter_policy=SAVE` land in the DLQ with full error history and original parameters, inspectable and bulk-resubmittable — the equivalent of a Lambda destination's failure queue.

---

## Monitoring

Nothing about a function's execution requires instrumenting the function body itself; state and metrics are emitted by the framework around it.

**Status, not just logs.** Every invocation carries a live status (`GET /task-status/{id}`); every DAG run renders back into the same Mermaid diagram it was submitted as, with nodes colour-coded by status — copy the returned diagram and resubmit it unmodified. This is closer to a Step Functions execution graph than to grepping CloudWatch Logs.

**Metrics via OpenTelemetry OTLP**, emitted by all four processes without any code in the function itself:

| Metric | Signal |
| --- | --- |
| `tasks_processed{status=...}` | Throughput by outcome |
| `task_execution_time` / `task_end_to_end_latency` | Duration and queue-to-completion latency |
| `time_in_queue` | Backlog / undersized worker pool |
| `tasks_retried` | Upstream flakiness |
| `tasks_dead_lettered` | Permanent failures |
| `refresh_lag_ms` | How fast workers pick up routing/queue changes |

The Docker Compose stack wires this to an OpenTelemetry Collector → OpenObserve out of the box; any OTLP-compatible backend works by pointing `OTEL_EXPORTER_OTLP_*` elsewhere. See [operations.md](operations.md) for the full metrics reference.

**Admin UI**, the closest analogue to a cloud provider's function console: live view of active invocations, the retry/delay queue, the DLQ, and queue/role configuration, all backed by the same Manager REST API (`/task-list`, `/active-tasks`, `/scheduled-tasks`, `/dead-letter-queue`).

---

## Concept mapping

| Hosted FaaS concept | Jobbers equivalent |
| --- | --- |
| Function | `@register_task`-decorated async function, identified by `(name, version)` |
| Deploy a function version | Import the module defining it into a worker process |
| Synchronous/async invoke | `task.submit()` / `POST /submit-task` |
| Scheduled invoke | `task.schedule()` / `POST /schedule-task` |
| Cron rule | Cron DAG (`POST /cron-dags`) |
| Retry policy / DLQ redrive | `max_retries` + `backoff_strategy`; `dead_letter_policy=SAVE` + DLQ resubmit |
| Step Functions state machine | DAG (Mermaid diagram or `DAGNode` builder) |
| Catch / error branch | The function catches its own error and returns an outcome; an uncaught one halts the run, resumable via `POST /dags/{id}/resume` |
| Execution history / console | `GET /task-status/{id}`, DAG status diagram, admin UI |
| Function concurrency limit | Per-queue `max_concurrent` + worker `WORKER_CONCURRENT_TASKS` |
| Reserved/provisioned capacity | Queues + roles (`WORKER_ROLE`), scaled by running more worker processes |
| CloudWatch metrics | OpenTelemetry OTLP metrics |
| Dead-letter queue | Dead letter queue (Redis or SQL-backed) |

---

## What this isn't

Jobbers gets you the FaaS *programming model* — small composable functions, managed invocation/retry/scheduling, workflow orchestration, built-in observability — without a hosted platform's operational elasticity or isolation guarantees:

- No per-invocation sandboxing or multi-tenant isolation; functions run as trusted Python code inside worker processes you deploy.
- No automatic infrastructure scaling; you run and scale Worker processes yourself (horizontally, by starting more).
- No cold starts to worry about, but also no scale-to-zero — a Worker process must be running to execute anything.
- Single-language: functions are Python coroutines in the same process space as the worker, not artifacts uploaded in an arbitrary runtime.

If what you need is elastic, isolated, pay-per-invocation compute across arbitrary languages, that's a hosted FaaS. If what you need is the *orchestration and lifecycle* half of that model — composition, scheduling, retries, cancellation, and observability — on infrastructure you already run, that's what Jobbers is for.
