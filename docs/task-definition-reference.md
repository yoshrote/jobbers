# Task Definition Reference

`register_task` is a decorator that registers an async function as a named, versioned task and wraps it in a `TaskWrapper` that exposes `.submit()`, `.schedule()`, and `.node()` helpers.

```python
from jobbers.registry import register_task
from jobbers.models.task_config import BackoffStrategy, DeadLetterPolicy

@register_task(
    name="process_order",
    version=1,
    max_retries=5,
    retry_delay=30,
    max_retry_delay=3600,
    backoff_strategy=BackoffStrategy.EXPONENTIAL_JITTER,
    dead_letter_policy=DeadLetterPolicy.SAVE,
    max_heartbeat_interval=dt.timedelta(minutes=2),
)
async def process_order(order_id: int, **kwargs):
    ...
```

---

## Identity

### `name: str`

The unique task name. Workers use `(name, version)` together to look up the registered function when dequeuing a task. If a task arrives with an unknown `(name, version)` pair, it is set to `DROPPED`.

### `version: int`

An integer schema version. Increment this when the task function's parameter signature changes in a backwards-incompatible way so that in-flight tasks created under the old signature can still be dispatched to workers that run both versions concurrently.

Registering the same `(name, version)` to a different function raises `ValueError`. Re-registering the same function is allowed (logs a warning).

---

## Return values

Task functions may return a plain dict, `None`, or a `TaskResult`:

| Return type | Behaviour |
| --- | --- |
| `dict` | Stored as `task.results`; available to downstream tasks via `task.parent_results`. |
| `None` | Treated as an empty result (`{}`). Use for fire-and-forget tasks that produce no output. |
| `TaskResult` | Only needed for the *programmatic* `DynamicFanOut` API. For diagram-declared fan-outs (`==>` / `--o`), return a plain dict instead. See [dag-composition.md](dag-composition.md). |

For most tasks, return a plain dict:

```python
@register_task(name="compute_stats", version=1)
async def compute_stats(dataset_id: int, **kwargs) -> dict:
    rows = await load(dataset_id)
    return {"count": len(rows)}
```

### Fanout dispatcher result shape

When a task is declared as a dynamic fan-out dispatcher in a mermaid diagram (`==>` edge), its return dict must include a list of parameter dicts under a configured key.  The processor reads this list and spawns one arm instance per entry.

**Default key:** `"items"`

```python
@register_task(name="fetch_records", version=1)
async def fetch_records(**kwargs) -> dict:
    records = await db.fetch_pending()
    return {
        "count": len(records),             # stored on dispatcher; accessible via parent_results()
        "items": [                          # one entry per arm instance
            {"record_id": r.id, "priority": r.priority}
            for r in records
        ],
    }
```

**Parameter merging:** each entry dict is shallow-merged into the arm template's static parameters from the diagram.  Entry values take precedence over template defaults.

**Zero-item case:** if the key is missing or its value is not a list, the processor submits the collector immediately with no arm instances and logs a warning.

Use `task.make_result()` only when triggering a fan-out *programmatically* (the `DynamicFanOut` API):

```python
from jobbers.context import get_current_task
from jobbers.models.dag import DynamicFanOut, DAGNode

@register_task(name="dispatch_work", version=1)
async def dispatch_work(**kwargs):
    task = get_current_task()
    items = await fetch_items()
    arms = [DAGNode("process_item", parameters={"id": i}) for i in items]
    collector = DAGNode("aggregate_results")
    return task.make_result(
        results={"count": len(items)},
        fanout=DynamicFanOut(arms=arms, collector=collector),
    )
```

---

## Concurrency

### `max_concurrent: int | None` (default: `1`)

The maximum number of this task type that may run concurrently **within a single worker process**. `None` means unlimited.

> **Note:** this field is stored on the task config but is not currently enforced by the task generator or processor. Queue-level concurrency is controlled separately via `QueueConfig.max_concurrent` on the queue itself (configured via `POST /queues/{queue_name}`).

---

## Execution

### `timeout: int | None` (default: `None`)

Maximum wall-clock seconds the task function is allowed to run before it is interrupted. When the timeout fires, the task is treated as a retryable failure: `_handle_retry` is called, incrementing `retry_attempt` and either rescheduling the task (if `retry_delay` is set) or re-queuing it immediately.

`None` means no timeout — the task runs until it completes, raises, or is cancelled.

---

## Retry behaviour

### `max_retries: int` (default: `3`)

Maximum number of retry attempts. The check is `retry_attempt < max_retries`, so a value of `3` allows up to three retries (four total executions: the original plus three retries). When all retries are exhausted the task transitions to `FAILED`.

Only retries triggered by `expected_exceptions` or a timeout count against this limit. Unexpected exceptions immediately set the task to `FAILED` without retrying.

### `retry_delay: int | None` (default: `None`)

Base delay in seconds before scheduling a retry. When `None`, failing tasks are re-queued immediately without passing through the scheduler (status goes back to `UNSUBMITTED`). When set, the task is moved to the scheduler queue with a computed `run_at` (status becomes `SCHEDULED`).

The computed delay is capped at `max_retry_delay`.

### `max_retry_delay: int` (default: `3600`)

Upper bound in seconds on the delay computed by any backoff strategy. Regardless of how many retries have accumulated, the scheduler will never delay longer than this value.

### `backoff_strategy: BackoffStrategy` (default: `BackoffStrategy.EXPONENTIAL`)

Controls how `retry_delay` scales across successive retry attempts. Only meaningful when `retry_delay` is set. The formula uses `attempt` (the current `retry_attempt` value after incrementing) and `base = float(retry_delay)`.

| Value | Formula | Behaviour |
| --- | --- | --- |
| `CONSTANT` | `base` | Same fixed delay on every retry. Use when the failure is likely transient and there is no benefit to waiting longer. |
| `LINEAR` | `base × attempt` | Delay grows proportionally with the attempt count. Use when you want moderate back-pressure without the steep growth of exponential. |
| `EXPONENTIAL` | `base × 2^attempt` | Delay doubles each retry. The default; suitable for most cases where the downstream system needs time to recover. |
| `EXPONENTIAL_JITTER` | `uniform(0, base × 2^attempt)` | Randomly samples between 0 and the exponential ceiling. Use when many tasks retry at the same time and you want to spread the retry load (thundering-herd prevention). |

All strategies clamp the result to `max_retry_delay` before scheduling.

### `expected_exceptions: tuple[type[Exception], ...] | None` (default: `None`)

A tuple of exception types that are considered retriable. When the task function raises an exception that is an instance of any listed type, the retry path is taken (incrementing `retry_attempt` and scheduling or re-queuing according to `retry_delay` and `backoff_strategy`). Any other exception causes an immediate, permanent `FAILED` with no retry.

`None` means no exceptions are retriable — every unhandled exception fails the task permanently without incrementing `retry_attempt`.

`isinstance` matching is used, so a subclass of a listed type also triggers the retry path.

`TimeoutError` (raised when `timeout` fires) is handled separately before the `expected_exceptions` check, but it also takes the retry path — you do not need to include it here.

Inside the function, `get_current_task().is_final_attempt()` is true when a failure of this attempt would not be retried (`retry_attempt` has reached `max_retries`, or there is no config). A task that handles its own failure re-raises until then and returns an outcome on the last attempt; see [Handling failures](task-design-guide.md#handling-failures).

```python
import httpx
from jobbers.registry import register_task

@register_task(
    name="call_external_api",
    max_retries=5,
    retry_delay=10,
    backoff_strategy=BackoffStrategy.EXPONENTIAL_JITTER,
    expected_exceptions=(httpx.TimeoutException, httpx.HTTPStatusError),
)
async def call_external_api(url: str, **kwargs) -> dict:
    async with httpx.AsyncClient() as client:
        response = await client.get(url)
        response.raise_for_status()
        return response.json()  # stored as task.results
```

Only exceptions listed here (or a `TimeoutError` from `timeout`) count against `max_retries`. Programming errors — `AttributeError`, `KeyError`, unhandled `ValueError`, etc. — immediately set the task to `FAILED` so bugs surface immediately rather than burning through retries. That includes failures before the function body runs: a `FromParent` shape error, a missing argument, a dependency that raises during setup, or a `TypeError` from the call itself. Each fails the task the same way (`FAILED`, DLQ per `dead_letter_policy`, a DAG run held and resumable).

---

## Heartbeat monitoring

### `max_heartbeat_interval: dt.timedelta | None` (default: `None`)

The maximum time the Cleaner process will wait between heartbeat updates before declaring the task stalled. Long-running tasks should call `task.heartbeat()` periodically — more frequently than this interval — to prove they are still alive.

When the Cleaner finds a task whose last heartbeat is older than `max_heartbeat_interval`, it marks the task as `STALLED`.

The value is copied onto each task, along with `dead_letter_policy`, when the task is validated at submission and again when a worker starts each attempt. The Cleaner reads the copies, so it never imports your task module. A running task is always judged by the interval of the code running it: after a deploy that changes the interval, tasks already running keep the old value until their next attempt.

`None` disables heartbeat monitoring for this task type. Do not set a value for tasks that complete quickly; only use this for tasks that may run for minutes or longer.

```python
import asyncio
import datetime as dt
from jobbers.registry import register_task
from jobbers.context import get_current_task

@register_task(
    name="long_running_task",
    max_heartbeat_interval=dt.timedelta(minutes=5),
)
async def long_running_task(**kwargs):
    task = get_current_task()
    for chunk in get_chunks():
        process(chunk)
        await task.heartbeat()  # call more frequently than max_heartbeat_interval
```

---

## Shutdown behaviour

### `on_shutdown: TaskShutdownPolicy` (default: `TaskShutdownPolicy.STOP`)

Controls what happens to an in-flight task when the worker receives `SIGTERM`.

| Value | Status after shutdown | Behaviour |
| --- | --- | --- |
| `STOP` | `STALLED` | The task coroutine is cancelled and the task is marked `STALLED`. The Cleaner or an operator must decide whether to resubmit it. |
| `RESUBMIT` | `UNSUBMITTED` (re-queued) | The task is cancelled and immediately re-enqueued on its original queue without incrementing `retry_attempt`. Use for idempotent tasks that should transparently survive worker restarts. |
| `CONTINUE` | stays `STARTED` | The task coroutine is wrapped in `asyncio.shield()` before it runs, so it continues executing even after the worker's event loop starts shutting down. The worker process will not exit until the task completes. Use only for tasks that are cheap to shield and where partial execution is harmful. |

---

## Dead letter queue

### `dead_letter_policy: DeadLetterPolicy` (default: `DeadLetterPolicy.NONE`)

Determines whether permanently failed tasks (status `FAILED`) are saved to the dead letter queue for later inspection.

| Value | Behaviour |
| --- | --- |
| `NONE` | Failed tasks are not written to the DLQ. Their state remains in the task store until cleaned up by the Cleaner, but they are not separately indexed for review. |
| `SAVE` | Failed tasks are written to the dead letter queue. They can be inspected via `GET /dead-letter-queue`, bulk resubmitted via `POST /dead-letter-queue/resubmit`, or bulk removed via `DELETE /dead-letter-queue`. |

Use `SAVE` for tasks where the payload and error context need to be preserved for manual intervention or audit.

---

## Dependency Injection

Task functions can declare shared resources as parameters annotated with `Depends()`. The worker resolves each dependency before calling the task and tears it down afterwards, regardless of whether the task succeeded, raised, timed out, or was cancelled.

```python
from typing import Annotated, AsyncGenerator
from sqlalchemy.ext.asyncio import AsyncSession
from jobbers.utils.di import Depends
from jobbers.registry import register_task

async def get_db() -> AsyncGenerator[AsyncSession, None]:
    async with session_factory() as session:
        try:
            yield session
        finally:
            pass  # teardown always runs

@register_task(name="process_record", version=1)
async def process_record(
    record_id: int,                                # from task parameters — submitted by the caller
    db: Annotated[AsyncSession, Depends(get_db)],  # injected by the worker; never in the payload
) -> dict:
    row = await db.get(MyModel, record_id)
    ...
    return {"status": "ok"}
```

`record_id` is part of the submitted task payload. `db` is never submitted — the worker opens a session, injects it, and closes it after the task exits.

### Provider types

| Provider shape | When to use |
| --- | --- |
| `async def` generator (`yield`) | Resources that need teardown — DB sessions, HTTP clients, locks |
| `def` generator (`yield`) | Same, but synchronous (e.g. temp files, context managers) |
| `async def` (no `yield`) | Async factories with no teardown — config loaded from Redis, etc. |
| `def` (no `yield`) | Plain synchronous factories — in-process config, constants |

### Cleanup guarantee

Teardown code must go in a `try/finally` block inside the generator. The worker calls `aclose()` / `close()` on every open generator after the task exits, even if the task raised or was cancelled.

```python
async def get_http_client() -> AsyncGenerator[httpx.AsyncClient, None]:
    async with httpx.AsyncClient(timeout=30) as client:
        try:
            yield client
        finally:
            pass  # AsyncClient.__aexit__ handles the actual close
```

### Nested dependencies

Providers can themselves declare `Depends()` parameters. The framework builds the full dependency graph at decoration time and resolves it in topological order (leaves first) at execution time.

```python
async def get_db() -> AsyncGenerator[AsyncSession, None]:
    async with session_factory() as session:
        try:
            yield session
        finally:
            pass

async def get_user_repo(
    db: Annotated[AsyncSession, Depends(get_db)],
) -> UserRepository:
    return UserRepository(db)

@register_task(name="update_user", version=1)
async def update_user(
    user_id: int,
    repo: Annotated[UserRepository, Depends(get_user_repo)],
) -> dict:
    ...
```

### Shared dependencies

If two parameters depend on the same provider function, the provider is called once and the result is shared across all dependants within that task execution.

```python
async def get_user_repo(db: Annotated[AsyncSession, Depends(get_db)]) -> UserRepository: ...
async def get_audit_log(db: Annotated[AsyncSession, Depends(get_db)]) -> AuditLog: ...

@register_task(name="audit_update", version=1)
async def audit_update(
    user_id: int,
    repo: Annotated[UserRepository, Depends(get_user_repo)],
    audit: Annotated[AuditLog, Depends(get_audit_log)],
    # get_db is called once; both repo and audit share the same session
) -> dict: ...
```

### Cycle detection

The dependency graph is validated at `@register_task` decoration time (i.e. at import). A circular dependency raises `ValueError` immediately, before any task is ever submitted or executed.

### Testing with dependency overrides

Use `dependency_overrides` to replace a provider for the duration of a test. The original is restored automatically when the context exits, even if the test raises.

```python
from jobbers.utils.di import dependency_overrides

async def fake_db() -> AsyncGenerator[AsyncSession, None]:
    yield FakeSession()

async def test_process_record():
    with dependency_overrides({get_db: fake_db}):
        await process_record.submit(queue="default", record_id=1)
```

---

## Parent Result Injection

Task functions in a DAG can declare a parameter annotated with `FromParent(key)` to have the worker pull a specific field out of the parent task's results and inject it directly, instead of destructuring a raw results dict inside the function body.

```python
from typing import Annotated
from jobbers.models.dag import FromParent
from jobbers.registry import register_task

@register_task(name="process_records", version=1)
async def process_records(rows: Annotated[int, FromParent("rows")], **kwargs) -> dict:
    return {"processed": rows}
```

Unlike `Depends()` params, `rows` is not forbidden from the submitted payload — it's just overridden by the parent's result whenever there is one. If the task has a parent and that parent's results contain `"rows"`, the worker overwrites whatever was submitted with that value before calling the function. Only when there's no parent to pull from (see "Root nodes are exempt" below) does a submitted `rows` value actually take effect.

| Task's situation | What `rows` resolves to |
| --- | --- |
| Has a parent, and the parent's results contain `"rows"` | The parent's value — a submitted `rows` (if any) is silently discarded |
| Has a parent, but the parent's results don't contain `"rows"` | The submitted `rows` value, or the function's own Python default |
| No parent at all (root node, or called/submitted directly) | The submitted `rows` value, or the function's own Python default |

```python
@register_task(name="process_records", version=1)
async def process_records(rows: Annotated[int, FromParent("rows")] = 0, **kwargs) -> dict:
    return {"processed": rows}

# 1. Root node -- nothing to pull from a parent, so the submitted value wins.
DAGNode("process_records", parameters={"rows": 5})             # rows == 5

# 2. Chain position -- the parent's result has "rows", so it wins outright.
extract = DAGNode("extract_rows")                               # returns {"rows": 100}
process = DAGNode("process_records", parameters={"rows": 5})    # rows == 100, the 5 is discarded
extract.then(process)

# 3. Chain position, but the parent's result has no "rows" key --
#    falls back to the submitted value (then the function's own default if nothing was submitted).
extract2 = DAGNode("extract_row_count")                         # returns {"count": 100}, no "rows"
process2 = DAGNode("process_records", parameters={"rows": 5})   # rows == 5
extract2.then(process2)
```

### Two modes

| Mode | Annotation | Resolves to | Requires |
| --- | --- | --- | --- |
| Singular (default) | `FromParent(key)` or `FromParent(key, many=False)` | A plain scalar value, or unset at zero parents | Exactly one parent whenever the task has any (root nodes are exempt — see below) |
| Collect-all | `FromParent(key, many=True)` | A `list[T]` — one entry per parent that produced the key, 0..N — or unset at zero parents | Any number of parents |

The key defaults to the parameter's own name: `Annotated[int, FromParent()]` on a parameter named `rows` reads `results["rows"]`.

### Don't stack multiple `many=True` params expecting aligned lists

Each `FromParent(key, many=True)` param is resolved independently — it filters `parent_results_map` down to whichever parents produced *its own* key. If a task declares two of these:

```python
async def combine(
    count: Annotated[list[int], FromParent("count", many=True)],
    name: Annotated[list[str], FromParent("name", many=True)],
    **kwargs,
) -> dict:
    # DANGEROUS: count[i] and name[i] are only the same parent's data if every
    # contributing parent produced BOTH "count" and "name". Nothing checks this.
    return {"pairs": list(zip(count, name))}
```

`count[i]` and `name[i]` only correspond to the same parent when every parent that contributes to one list also contributes to the other — i.e. the two keys always co-occur across parents. As soon as that's not true (parent A has `"count"` but not `"name"`, parent B has the reverse), the lists differ in length and/or membership, and `zip()` doesn't raise — it silently truncates to the shorter list and pairs whatever lands at the same index, which is no longer guaranteed to be the same parent. There is no error and no warning; you just get wrong data.

**When you need several fields from the same parent kept together, don't stack `FromParent(many=True)` params — fetch the raw per-parent dicts instead:**

```python
from jobbers.context import get_current_task

async def combine(**kwargs) -> dict:
    task = get_current_task()
    parents = await task.parent_results()
    pairs = [(r["count"], r["name"]) for r in parents.values()]
    # r["count"] and r["name"] are read from the same dict `r` -- correctness
    # follows from that, not from two independently-filtered lists staying aligned.
    return {"pairs": pairs}
```

### Singular mode is a DAG-shape contract, not a data one

`FromParent(key)` (`many=False`) checks the task's parent *count* before ever looking at the data: whenever the task has any parents at all, it requires exactly one, unconditionally. Wiring a singular `FromParent` param to a task that receives more than one parent (a fan-in collector) always fails the task with a `ValueError` at execution time, regardless of what the parents' results actually contain — and `DAGNode.merge()` raises `FanInCardinalityError` even earlier, at graph-construction time, if it detects this (see [dag-composition.md](dag-composition.md)). This means a given `FromParent`-annotated parameter's shape never depends on runtime data — it's either always a scalar (singular) or always a list (`many=True`), never one or the other depending on which DAG wired it in.

### Root nodes are exempt — and that's what makes `FromParent` overridable

Zero parents is not a shape violation for either mode. A root node (or a task called/submitted directly, e.g. in a test) has nothing to pull a parent value from, so `FromParent` leaves the parameter unset entirely — the same treatment as a missing key — rather than raising (singular mode) or forcing an empty list (`many=True`). Concretely, this means a `FromParent`-annotated task can double as a root node: submit the value directly instead of via a parent —

```python
DAGNode("process_records", parameters={"rows": 5})   # no parent needed
await process_records.submit(queue="default", rows=5)  # same, via the task wrapper
```

— or rely on the function's own Python default. Only a *wrong* parent count (2+ parents on a singular slot) is a real structural bug and keeps raising unconditionally; 0 parents never is, because there's no data to lose by falling through.

### A missing key falls back to the function's own Python default

If the key is absent from the one (correctly singular) parent's results — or there's no parent at all — `FromParent` simply leaves the parameter unset: the function's own Python default applies, or a standard `TypeError: missing required argument` is raised if it has none:

```python
async def process_records(rows: Annotated[int, FromParent("rows")] = 0, **kwargs) -> dict:
    ...  # rows falls back to 0 if the parent didn't produce "rows", or there is no parent
```

This is deliberate: a missing key (or a missing parent) is a normal "optional value" case, handled the same way any other optional parameter is handled in Python. A *wrong* parent count is not a missing-value case — it's a DAG wiring bug, and no default (jobbers' or Python's) is allowed to silently swallow it.

### Direct function calls

Calling a registered task function directly — in a test, or from a script, via `my_task(**kwargs)` — bypasses this resolution entirely, exactly like `Depends()`. `TaskWrapper.__call__` is a raw passthrough to the underlying function; only `TaskProcessor.process()` (the worker's execution path) resolves `FromParent` params. Called directly, you must supply `FromParent`-annotated parameters as ordinary keyword arguments, the same way you'd supply a `Depends()`-annotated one.

### Manual access

For anything `FromParent` can't express — needing a producer's task ID rather than just its results, or deciding at runtime which keys to read — call `await task.parent_results()` directly; see [dag-composition.md](dag-composition.md#fetching-parent-results-manually). `await task.parent_errors()` returns each parent's `errors` list: a parent is always `COMPLETED` by the time its child runs, so these are the errors of its earlier, retried attempts — a debugging aid.

---

## `@register_router`

Registers a **router** — a pure, synchronous function that picks which task handles a payload at
runtime. Routers are not tasks: they have no retries, no queue, and no status record.

```python
from jobbers.registry import register_router
from jobbers.models.router import RouteTo

@register_router(name="route_by_size", version=1)
def route_by_size(results: dict, *, threshold: int) -> str | RouteTo | None:
    return "fast_path" if results["bytes"] < threshold else RouteTo("slow_path", queue="heavy")
```

| Parameter | Required | Meaning |
| --- | --- | --- |
| `name` | yes | Router name, referenced by a rhombus node in a mermaid diagram |
| `version` | yes | Integer version; `(name, version)` is the router's identity |

**Signature.** The first positional argument is the parent task's result dict — or, in per-item fan-out
mode, a single item from it. Remaining keyword arguments come from the node label's `(key=val, ...)`.

**Return value.** A task name, a `RouteTo(task, queue=..., version=...)` selector, or `None` to end that
path. The selector must match exactly one of the router's declared candidates; zero or several matches
is an error.

**Constraints.** `async def` is rejected at registration — routers run inline on the worker's event
loop during callback handling, so they must be fast, pure, and do no I/O. Re-registering the same
function under the same `(name, version)` warns; registering a *different* one raises, matching
`@register_task`.

**Loading.** Routers are picked up by the same `task_module` import that loads tasks; define them
alongside your `@register_task` functions.

See [mermaid-dag-spec.md](mermaid-dag-spec.md#router-nodes) for the diagram syntax.
