# Interacting with DAGs

This document covers the operational lifecycle of a DAG run once it exists: submitting it, scheduling it on a cron, and — because a DAG run is a group of related tasks rather than one task — cancelling or resuming the whole group with a single call. See [dag-composition.md](dag-composition.md) for how to build the graph itself (`DAGNode`, fan-out/fan-in, error callbacks) and [mermaid-dag-spec.md](mermaid-dag-spec.md) for the diagram grammar used over HTTP.

For single-task submission, scheduling, cancellation, and DLQ recovery, see [interacting-with-tasks.md](interacting-with-tasks.md) — DAG task management diverges from that in one important way, covered in [§4](#4-resuming-dag-runs): a failed DAG task is normally recovered by **resuming the run**, not by resubmitting from the DLQ.

## Quick reference

| Operation | Use when |
| --- | --- |
| **Submit a DAG** | Work is structured as dependent steps or parallel branches |
| **Cron** | A DAG repeats on a schedule (daily jobs, periodic pipelines) |
| **Cancel a DAG run** | The whole run needs to stop, not just one task |
| **Resume a DAG run** | One or more tasks in the run ended up FAILED/STALLED/CANCELLED/DROPPED/CONTINUATION_FAILED and should retry from their stored parameters |
| **Configuring DAG task types** | Deciding `cleanup_on`, `dead_letter_policy`, `max_heartbeat_interval`, `fan_in_ttl`, `on_shutdown`, or retry policy for a task that runs inside a DAG |

---

## 1. Submit a DAG to a queue

A DAG submits a graph of tasks where each node runs after its predecessors complete. Fan-out, fan-in and router patterns are all supported. See [dag-composition.md](dag-composition.md) for the full reference.

### Programmatic

```python
from jobbers.models.dag import DAGNode
from jobbers.db import get_state_manager

root   = DAGNode("ingest_data")
middle = DAGNode("transform_data")
end    = DAGNode("publish_results")

root.then(middle)
middle.then(end)

dag_run_id, submitted_roots = await get_state_manager().submit_dag(root)
```

`submit_dag` accepts multiple root nodes for multi-root DAGs. It returns the shared `dag_run_id` (a ULID) and the list of root `Task` objects that were enqueued. A multi-root DAG is rejected (`RateLimitedMultiRootDAGError`) if any root's queue is rate-limited; give such a DAG a single starting task instead (see [Rate limits and DAGs](resource-management.md#rate-limits-and-dags)).

Using `@register_task` wrappers:

```python
root = ingest_data.node(queue="etl")
middle = transform_data.node(queue="etl")
end = publish_results.node(queue="etl")
root.then(middle)
middle.then(end)
dag_run_id, _ = await get_state_manager().submit_dag(root)
```

### HTTP

The API accepts a [Mermaid flowchart](mermaid-dag-spec.md) and assigns ULIDs automatically:

```http
POST /submit-dag
Content-Type: application/json

{
  "diagram": "graph LR\n  A[ingest_data] --> B[transform_data] --> C[publish_results]"
}
```

Returns `dag_run_id` and the IDs of the submitted root tasks. All task names in the diagram must already be registered on the workers that will receive them. Returns `400` for a DAG with several roots when any root's queue is rate-limited, and `429` when a single root is over its queue's rate limit; nothing is submitted in either case.

### Checking run status

```http
GET /dags/{dag_run_id}
```

Returns the run's `name`, aggregate `status` (`running`, `complete`, `partial_failure`, `failed`, `cancelling`, `cancelled`), `submitted_at`, and the full `task_ids` list for the run. `cancelling` means `POST /dags/{dag_run_id}/cancel` was called but at least one task hasn't reached a terminal status yet; `cancelled` means every task in the run has. For live per-task status with diagram colouring, poll `GET /task-status/{task_id}` on any task in the run and read its `dag_diagram` field (see [dag-composition.md](dag-composition.md)).

### Viewing a run

The backend serves only the **plan**, the DAG as submitted: a root task's `dag_callbacks` from `GET /task-status/{task_id}` (as data; `dag_diagram` is the same plan as mermaid text, for copying). The backend has no rendering modes. The run page in the admin UI (`/dags/{dag_run_id}`) combines that plan with each task's `GET /task-status` record (`status`, `parent_ids`, `scope_id`, and its own `dag_callbacks`) and offers three views:

| View | Fan-outs | Router candidates |
| --- | --- | --- |
| **Plan** | arm template drawn once | all |
| **Summary** | arm template drawn once, each node labelled with its instances' statuses (`{COMPLETED ×8 · FAILED ×2}`) | only the ones taken |
| **Execution** | one subgraph per arm instance, every task drawn | only the ones taken |

In Summary and Execution, an unconditional node that hasn't run yet is still drawn, uncoloured. Only conditional nodes (router candidates) wait for a task before they appear.

Placing tasks is exact. A task outside a fan-out arm has its plan node's id. An arm instance is a fresh copy of the arm template, with the same shape and new ids, and its root task stores that copy as its `dag_callbacks`. So the UI walks the template and the copy side by side and maps every instance id back to the template node it was cloned from. Callbacks are paired by what they point at rather than by position. For a per-item router, the instance root is matched to the candidate it was routed to by name, version and queue, which the parser guarantees are distinct. Arms of a fan-out that a task function returns at runtime aren't in the plan at all. They're drawn off their parents, and Summary groups siblings that share a name into one node. The code is in `frontend/src/utils/dagViews.js`.

---

## 2. Cron DAGs

A `CronDAGEntry` wraps any DAG (including a single-task DAG) with a cron expression and fires it repeatedly. The Scheduler process computes the next `run_at` after each fire and re-adds the entry to the schedule. `ConcurrencyPolicy` controls overlap between runs.

### Programmatic

```python
import datetime as dt
from croniter import croniter
from jobbers.models.cron_dag import CronDAGEntry, ConcurrencyPolicy
from jobbers.models.dag import DAGNode
from jobbers.db import get_state_manager

# Single-task cron: wrap a one-node DAG
root = DAGNode("generate_report", parameters={"format": "pdf"})
entry = CronDAGEntry(
    name="daily_report",
    cron_expr="0 6 * * *",             # 06:00 UTC every day
    dag_spec=root.to_spec(),
    concurrency_policy=ConcurrencyPolicy.SKIP_IF_RUNNING,
)

sm = get_state_manager()
await sm.add_cron_dag(entry)
```

For a multi-task DAG, build the graph first then pass the root spec:

```python
ingest  = DAGNode("nightly_ingest")
process = DAGNode("nightly_process")
ingest.then(process)

entry = CronDAGEntry(
    name="nightly_pipeline",
    cron_expr="0 2 * * *",
    dag_spec=ingest.to_spec(),
    concurrency_policy=ConcurrencyPolicy.SKIP_IF_RUNNING,
)
await sm.add_cron_dag(entry)
```

`CronDAGEntry` is stored in the `CronDAGScheduler` backend. The entry persists across restarts — call `sm.remove_cron_dag(entry.id)` to cancel it permanently.

### HTTP

```http
POST /cron-dags
Content-Type: application/json

{
  "name": "nightly_pipeline",
  "cron_expr": "0 2 * * *",
  "diagram": "graph LR\n  A[nightly_ingest] --> B[nightly_process]",
  "enabled": true,
  "concurrency_policy": "skip_if_running"
}
```

Returns the entry including its assigned `id` and `next_run_at`.

Other lifecycle endpoints:

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/cron-dags` | List all entries with next run times |
| `GET` | `/cron-dags/{id}` | Retrieve a single entry |
| `PUT` | `/cron-dags/{id}` | Replace diagram/settings; resets the schedule |
| `DELETE` | `/cron-dags/{id}` | Remove permanently |

### `ConcurrencyPolicy`

| Value | Behaviour |
| --- | --- |
| `always` (default) | Fire even if the previous run is still active |
| `skip_if_running` | Skip this fire if any task from the previous run is still active |

---

## 3. Cancelling DAG runs

A DAG run is a group of tasks, so cancelling it by calling `POST /tasks/cancel` once per task ID would mean N pub/sub messages and N round trips for a large fan-out. `POST /dags/{dag_run_id}/cancel` does it with one call and, for tasks that are already `STARTED`, one broadcast.

| Status at cancel time | What happens |
| --- | --- |
| `submitted` / `scheduled` | Cancelled directly in the same sweep — removed from the queue/scheduler, marked `cancelled` immediately. |
| `started` | Not cancelled individually. A single `publish_dag_cancellation` pub/sub broadcast is sent for the whole run; each worker running one of the run's tasks interrupts it at the next `await`. A worker that missed the broadcast finds the run's stored cancel flag on its next cancel poll (`--cancel-poll-interval`, default 5 seconds). |
| already terminal | Left alone, reported as `already_terminal`. |
| a fan-out collector still waiting on its arms | Left alone and not reported: it is not queued. If its last arm closes during the cancel, it is recorded `cancelled` then (below). |

The run is marked `cancelling` before its tasks are listed or touched. From then on nothing new starts in the run, and nothing slips in between: a task spawned just before the mark is queued, and the cancel, which lists the run's tasks after marking it, cancels it; one spawned after the mark is never queued, because the spawn reads the flag in the same transaction that creates the task:

- **Cancelling one task of a run can cancel the run.** A `POST /task/{task_id}/cancel` that reaches a task after its function finished leaves it `completed` and cancels its run, as this endpoint would, so the run stops where the task was. One that stops the task while its function runs cancels only that task.
- **A task that completes during the cancel stays `completed`.** Its function finished before the cancel reached it, so its result stands and it reports to its joins and closes in its fan-out arm as usual. The cancel broadcast does not interrupt that follow-on work, on a first attempt or a resumed redo: a worker stops listening for user and DAG cancels the moment the task's function returns or raises.
- **What it would have started is recorded `cancelled`, not queued.** Successors, router choices, fan-out arms and a collector that comes due are all saved `cancelled` the moment they are spawned, with the error "not started: its DAG run was being cancelled when it was spawned". They are stuck tasks like any other cancelled one, so the run halts exactly where the cancel caught it and a resume carries on from there without running the completed task again.
- **A task that fails during the cancel is cancelled, not retried.** Nothing goes back into a run that is being cancelled: a retry, a scheduled retry coming due, or a worker shutting down with `on_shutdown=RESUBMIT` records the task `cancelled` instead of queueing or scheduling it, even when that write lands just after the cancel listed the task as running. A resume clears the cancel first, so it still requeues everything the cancel stopped.

### HTTP

```http
POST /dags/{dag_run_id}/cancel
```

```json
{
  "dag_run_id": "01JXXX...",
  "already_terminal": 2,
  "cancelled_immediately": 3,
  "signalled_running": 1
}
```

`already_terminal + cancelled_immediately + signalled_running` always equals the number of tasks in the run, not counting a collector still waiting on its arms. A task a worker picks up between the sweep's read and its cancel is counted as `signalled`, not `cancelled`: the cancel only applies to a task still queued or scheduled (see the race note in [interacting-with-tasks.md](interacting-with-tasks.md#3-cancelling-tasks)). Pass `?verbose=true` to get a per-task breakdown instead of just the counts:

```http
POST /dags/{dag_run_id}/cancel?verbose=true
```

```json
{
  "dag_run_id": "01JXXX...",
  "already_terminal": 1,
  "cancelled_immediately": 1,
  "signalled_running": 1,
  "tasks": [
    {"task_id": "01AAA...", "status": "already_terminal"},
    {"task_id": "01BBB...", "status": "cancelled"},
    {"task_id": "01CCC...", "status": "signalled"}
  ]
}
```

Returns `404` if the DAG run does not exist.

Cancellation is best-effort for `signalled` tasks in the same way single-task cancellation is: the worker interrupts at the next `await` checkpoint, so a task in a tight non-async loop won't stop until it hits one.

---

## 4. Resuming DAG runs

A stuck task holds back everything that waits on it. A fan-in or a fan-out's collector does not run with that input missing; it waits. That waiting is what makes a run resumable: the work downstream of the failure has not happened yet, so resuming can still complete it. See [When an arm fails](dag-composition.md#when-an-arm-fails) for the reasoning.

When one or more tasks in a run end up `FAILED`, `STALLED`, `CANCELLED`, `DROPPED` or `CONTINUATION_FAILED`, `POST /dags/{dag_run_id}/resume` resubmits each of those tasks from its stored parameters — same `dag_callbacks` and `parent_ids`, fresh attempt. Once a resumed task completes, the normal `post_process` → `generate_callbacks()` path continues the DAG exactly as it would have on a first attempt; no separate graph-replay logic is involved.

> **DLQ resubmit takes the same path for a DAG task.** [Resubmitting a DAG task from the DLQ](interacting-with-tasks.md#4-resubmitting-from-the-dead-letter-queue) retries it exactly as resume would: from its stored record, with its arm reopened and its failure taken off the run. The difference is scope: resume retries every stuck task in the run, DLQ resubmit only the entries you pick. A DLQ entry whose task is no longer stuck is removed rather than resubmitted, so it can't run a task a second time. Resume removes a task's DLQ entry itself when it requeues the task, so this only comes up for an entry written some other way. Each retry is a compare-and-set on the stuck status it read, so a resume and a DLQ resubmit racing on the same task (or a double-clicked resume) requeue it once. An entry whose run has been aged out is kept and not resubmitted: there is nothing left for the task to rejoin, and the entry may be the only record of the failure.

A **continuation failure** is resumed without re-running the task. `CONTINUATION_FAILED` means the task's function succeeded but its post-processing did not finish: a store error while submitting its successors, reporting to a join, dispatching a fan-out or submitting a collector. The results are kept, and the task carries `continuation_pending` (plus `pending_fanout`, a copy of any fan-out the function returned, which otherwise exists only in the worker's memory). Resuming requeues it like any stuck task; the worker sees the marker, skips the function, and redoes only the post-processing from the stored results. The task's code isn't needed for that, so a task type removed since is still recoverable.

A worker can also die *during* post-processing (SIGTERM, out of memory, a lost host), with no exception to catch. The worker marks every completed DAG task `continuation_pending` in the same write that stores it `COMPLETED`, and clears the marker only in the write that closes it out of its run, so a task still marked long after it completed was abandoned. The Cleaner's `--frozen-continuation-age` marks such a task `CONTINUATION_FAILED` (and dead-letters it under `dead_letter_policy=SAVE`), after which it resumes like any other continuation failure. A slow worker that finishes after the Cleaner acted can't close the task any more; the resume submits whatever it had not. See [operations.md](operations.md#cleaner).

Before it gets that far, the worker retries the post-processing itself: three attempts in all, about 0.2s and then 1s apart, each retry a redo as described below. A brief store error is usually absorbed there, with no resume needed; each retry is counted in the `continuation_retries` metric. Only when every attempt has failed does the task end `CONTINUATION_FAILED`.

Every step of the post-processing is safe to repeat, so a redo does what the failed attempt did not, and nothing runs twice. That holds even when two attempts run at once (a frozen continuation's worker can still be running when a resume's redo starts):

- A successor, router choice or collector that is already submitted (its record is anything but absent or `UNSUBMITTED`) is left alone, even if it has run since. The check and the submit are one transaction, and so is initialising the joins inside a router's chosen branch, which happens only when the choice is new.
- A fan-out is dispatched in one transaction (arm joins, the collector's pre-saved record, the fan-out's tracking and the arms), so it is either wholly dispatched or not at all. If the collector's record exists, nothing is dispatched; the check is part of the same transaction.
- A router that failed into a `jobbers__rerun_router` placeholder is left to the placeholder. Otherwise the router runs again; it is pure, so on the same results it picks the same candidate.
- A join this task already reported to, or a fan-out whose last arm this task closed, is submitted if it is due and nobody submitted it. Those reports can't be repeated, so a report that finds itself already counted asks whether all predecessors have reported, or whether every arm has closed.

A redo whose post-processing fails again ends `CONTINUATION_FAILED` again, still without calling the function. A task with `dead_letter_policy=SAVE` also lands in the DLQ; resubmitting it from there redoes the continuation the same way.

A failed **router** is resumed the same way. Routers are not tasks, so there would otherwise be nothing to retry; instead a router whose selection fails leaves a `FAILED` `jobbers__rerun_router` placeholder carrying the router node's own id, which makes it an ordinary stuck task as far as everything in this section is concerned. Resuming it re-runs the router against the parent's **stored** results — the parent is never re-run and its siblings are never re-triggered — so the usual recovery is: deploy the router fix, then resume. Because candidate ids are assigned at parse time, the re-run submits the same task id it would have the first time, making a repeated resume harmless. See [mermaid-dag-spec.md](mermaid-dag-spec.md#failure-handling).

### Why a run might not be resumable

Resume depends on state that the Cleaner will eventually prune, so it isn't available forever after a failure:

| Reason | Meaning |
| --- | --- |
| `dag_run_not_found_or_expired` | The run's index was never found, or was pruned by `clean_dag_runs`. |
| `task_history_incomplete` | The run's index survived, but at least one sibling task's stored blob was pruned by `clean_terminal_tasks` (see `--completed-task-age` in the [operations guide](operations.md#cleaner)). |
| `no_stuck_tasks` | Every task is still active or already succeeded — nothing to retry. |
| `fan_in_tracking_expired` | The run opted into a `fan_in_ttl` and its fan-in or scope tracking has outlived it (see [§ Fan-in tracking lives as long as the run](#fan-in-tracking-lives-as-long-as-the-run)). Never reported for a run without a `fan_in_ttl`. |

Tasks configured with `cleanup_on` that matches a terminal status are deleted as soon as they reach it (see [The Cleaner in README.md](../README.md#the-cleaner)) — a run built entirely from such tasks may lose resumability faster than one relying solely on the Cleaner's age-based sweep.

### Checking resumability

Read-only, no side effects — safe to poll to drive a "Resume" button's enabled state:

```http
GET /dags/{dag_run_id}/resume-check
```

```json
{
  "dag_run_id": "01JXXX...",
  "resumable": true,
  "reason": null,
  "stuck_task_ids": ["01BBB...", "01CCC..."]
}
```

When `resumable` is `false`, `reason` is one of the values above and `stuck_task_ids` is empty.

### Resuming

```http
POST /dags/{dag_run_id}/resume
```

```json
{
  "dag_run_id": "01JXXX...",
  "resumed_task_ids": ["01BBB...", "01CCC..."]
}
```

A run's status and its `failed`/`completed` counts come from each task's latest outcome, not from running totals: a resumed task stops counting as failed as soon as it is back in its queue, and counts as completed once it finishes. A run is never double-counted by a retry, a race with the Cleaner, or a task resumed more than once.

`resume_dag_run` re-derives the same resumability checks itself rather than trusting an earlier `resume-check` call, since the two are separate round trips and state could change in between — so a `409 Conflict` with the current `reason` is still possible even right after a `resume-check` reported `resumable: true`. `404` means the run does not exist.

If the run is still flagged `cancelling` from an earlier `POST /dags/{dag_run_id}/cancel`, resume clears that flag before resubmitting anything. Otherwise the resumed tasks would complete into a run still treated as cancelling, and everything they spawn would be recorded `cancelled` again (§3).

---

## 5. Task configuration for DAG workflows

Task types that run primarily inside DAGs have different configuration priorities than standalone tasks, mostly because run-level cancel/resume (§3, §4) exists as the primary recovery mechanism instead of per-task DLQ handling.

### `cleanup_on` is safe to combine with resumability

It's tempting to assume `cleanup_on` and "I might want to resume this DAG later" are in tension — set `cleanup_on={TaskStatus.COMPLETED}` and a task's blob is gone, so what's left to resume from? In practice this isn't a real conflict: `sweep_dag_run` (the code path that actually deletes `cleanup_on`-matching task blobs) only runs once **every** task in the run has closed out of `DAG_RUN_PENDING` — and a task in a stuck status (`FAILED`/`STALLED`/`CANCELLED`/`DROPPED`/`CONTINUATION_FAILED`, the same set §4 resumes) never closes. So a run with anything left to resume never triggers the sweep in the first place; `cleanup_on` can't delete a sibling out from under a run you still intend to resume.

The setting that actually bounds your resume window is the Cleaner's `--completed-task-age`. A DAG task's record is never deleted on its own (`clean_terminal_tasks` skips tasks that belong to a run); `clean_dag_runs` deletes a run whole, every task with it, once nothing in it is in flight and its last task finished more than `--completed-task-age` ago. If you want DAG runs to stay resumable for, say, a day after failing, run the Cleaner with `--completed-task-age` at least that long (see the [operations guide](operations.md#cleaner)). If you never intend to resume a given DAG's failures, `cleanup_on` is still a good way to keep memory bounded independent of the Cleaner's schedule.

### `dead_letter_policy=SAVE` on DAG task types

`SAVE` is safe on a task type used inside DAGs. Resume and DLQ resubmit retry a DAG task the same way, and either one removes the task's DLQ entry when it puts the task back on its queue; a retry that fails again writes a fresh entry. So the DLQ lists exactly the DAG tasks that are stuck right now. Whether to use it is a question of where you want to see failures: the DLQ view gathers them across runs, while the run view (`GET /dags/{dag_run_id}`) and `resume-check` show them per run. The default `NONE` is enough if you recover DAG failures only by resuming runs.

### Heartbeats matter more inside a DAG

A hung task blocks everything waiting on it — most acutely a fan-in collector, which won't fire until every predecessor reaches a terminal status. Without `max_heartbeat_interval` configured, a hung `STARTED` task has no path to a terminal status at all until something else intervenes (SIGTERM, a manual cancel) — Cleaner-driven stall detection is what turns it into `STALLED`, a resumable stuck status that shows up in `resume-check` and gives you a way out. Set `max_heartbeat_interval` on any DAG task type whose function might legitimately run long, especially fan-in predecessors — without a heartbeat, "hung" and "still working" are indistinguishable from outside the task.

### Fan-in tracking lives as long as the run

A run's fan-in and fan-out-scope tracking has no expiry of its own. The Cleaner's `clean_dag_runs` (run under `--completed-task-age`) removes it together with the run's index, so tracking is never gone while the run is still visible. A run that still has a task in flight (`submitted`, `started` or `scheduled`) is never aged out, however old, because deleting its tracking would strand that task's joins and collector. This goes by the tasks, not the run's status: a `partial_failure` or `cancelling` run whose other branches are still running is kept too. Once nothing is in flight, and every task left is stuck (`failed`, `stalled`, `cancelled`, `dropped`, `continuation_failed`) or a collector still waiting on stuck arms, the run is waiting for a resume rather than making progress, so it ages out like a finished run. A run is deleted whole, with every task's record, and only once `--completed-task-age` has passed since its last task finished. Your resume window is therefore `--completed-task-age`, counted from the failure, and a parent's results are never deleted before the joins that read them. In a developer environment, `--sweep-in-progress-dag-runs` drops both checks and ages runs out on submission time alone.

`fan_in_ttl` on a `DynamicFanOut(...)` call or a `==>` callback is an opt-in upper bound on top of that. It defaults to `None` (no bound). When it is set, the run's tracking expires after that many seconds whatever state the arms are in, and `resume-check` then reports `fan_in_tracking_expired` (§4). A resume lifts the bound, handing the tracking back to the Cleaner. Only set it if you want a hard limit on how long a fan-out run can take.

### `on_shutdown` and retry policy

`resume_dag_run` resets `retry_attempt` to `0` and treats `STALLED` the same as `FAILED`/`CANCELLED`/`DROPPED`, so the choice between `on_shutdown=STOP` (→ `STALLED` on SIGTERM, resumable but waits for an operator to call resume) and `on_shutdown=RESUBMIT` (→ automatically re-enqueued, no resume needed) matters more for DAG tasks than standalone ones. `RESUBMIT` keeps a routine worker deploy or restart from turning into an operator-facing "this run needs resuming" event; `STOP` is more appropriate when you specifically want a human to confirm the run should continue before it does.

Likewise, tune `max_retries` / `retry_delay` / `backoff_strategy` to absorb the failures you expect to be transient automatically — treat DAG resume as the residual, operator-driven case (retries exhausted, or a deliberate cancellation) rather than as a substitute for retry policy.
