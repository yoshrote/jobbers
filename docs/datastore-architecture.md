# Datastore Architecture and Consistency Model

This document describes how Jobbers separates task storage across three independent protocols, how `StateManager` chooses between atomic and saga consistency modes depending on whether those protocols share a backend, and what constraints an alternative datastore (SQL for task blobs, RabbitMQ for queuing) would need to satisfy.

---

## The task storage protocols

Jobbers splits task storage across four independent Protocol classes defined in `protocols.py`:

| Protocol | `@runtime_checkable` | Responsibility |
| --- | --- | --- |
| `TaskStateProtocol` | Yes | Task blob persistence: status, parameters, results, heartbeats, fan-in sets, DAG run index |
| `TaskSubmitProtocol` | No | Composite submit/pop operations that require co-located state and queue (Lua scripts in Redis) |
| `TaskQueueProtocol` | Yes | Active queue membership: enqueue, blocking pop, remove from queue, rate limiting |
| `TaskSchedulerProtocol` | Yes | Delayed/scheduled task queue: add at a future time, pop due tasks |

See the design record [2026-09-29-dag-execution-and-failure.md](../.claude/plans/2026-09-29-dag-execution-and-failure.md) ("Tracking a run") for how DAG-run completion and fan-in state are tracked efficiently for large, deeply nested dynamic fan-outs.

These are separate concerns. `TaskStateProtocol` is the durable source of truth for a task's lifecycle. `TaskQueueProtocol` is ephemeral membership data — a task's presence in a queue says "a worker should pick this up", not "this task exists". `TaskSubmitProtocol` groups the three operations (`submit_task`, `submit_rate_limited_task`, `get_next_task`) that atomically touch both state and queue via Lua scripts. `TaskSchedulerProtocol` is a timed trigger that eventually moves a task back into `TaskQueueProtocol`.

The current production adapters implement all three on a single Redis instance, which allows `StateManager` to use MULTI/EXEC transactions across all three in one round trip. The protocol split exists so that future adapters can use different backends for each layer without redesigning `StateManager`.

---

## TaskSubmitProtocol: the composite submit/pop boundary

Three operations require the task blob store and the queue to be co-located because they execute atomically via Lua scripts in Redis: `submit_task`, `submit_rate_limited_task`, and `get_next_task`. These are grouped into `TaskSubmitProtocol` in `protocols.py`.

`StateManager` takes `task_state: TaskStateProtocol` and `task_submit: TaskSubmitProtocol` as separate constructor parameters. In the common Redis deployment both are the same adapter object. The split means a future adapter can implement `TaskStateProtocol` on SQL (pure blob store) while using a Redis adapter for `TaskSubmitProtocol` to keep the Lua-script boundary intact.

`TaskSubmitProtocol` is **not** `@runtime_checkable` — mypy verifies structural satisfaction statically; no `isinstance` check is needed at runtime.

---

## Same-backend detection and consistency mode selection

The task state must support transactions: `StateManager.__init__` raises `TypeError` unless it implements `AtomicTaskStateProtocol` and `AtomicDagRunProtocol`, because its own tables (task records, DAG-run membership and outcomes, arm scopes, fan-in) are always written in one transaction. Every real task-state adapter does.

For every other store, `StateManager.__init__` decides whether its writes join that transaction: the queue (`TaskSubmitProtocol`, whose writes the task state stages with `stage_submit_task`, `stage_requeue` and `stage_remove_from_queue`), the task scheduler, the dead letter queue and the cron DAG scheduler. A store qualifies only if it shares the task state's datastore connection, its `backend_key` equals the task state's, and (for the scheduler, DLQ and cron scheduler) implements its **Atomic sub-protocol**. A Redis adapter's key is its client object, so two Redis stores match only on the same client (one server; a MULTI covers nothing else), and a SQL adapter's key is its database URL. A Redis pipeline and a SQL transaction never match, since they cannot hold each other's writes. A store that qualifies is written in the same transaction (**atomic pipeline mode** for it); one that doesn't is written after the commit (**saga mode** for it). `force_saga=True` makes every store but the task state a saga store, the queue included.

The choice is applied in one place, `UnitOfWork` in `unit_of_work.py`: each write that goes with a change is either staged into the transaction or queued to run after the commit, and no write path branches on the mode. A mixed deployment, such as `TASK_BACKEND=sql` with the default Redis DLQ and scheduler, therefore runs task-state and queue writes in SQL transactions and the DLQ and scheduler writes as saga steps after them.

The Atomic sub-protocols extend their base protocols with pipeline staging methods:

| Base protocol | Atomic extension | Adds |
| --- | --- | --- |
| `TaskStateProtocol` | `AtomicTaskStateProtocol` | `pipeline()`, `stage_save()`, `stage_requeue()`, `stage_submit_task()`, `stage_remove_from_queue()`, `stage_set_heartbeat()`, `stage_remove_heartbeat()`, `stage_reopen_scope_task()`, `stage_forget_dag_run_task_outcomes()`, `stage_init_fan_in()`, `stage_init_fanout()`, `stage_register_scope_tasks()`, `read_for_watch()`, `transact_on_records()`, `atomic_save_if_status()` |
| `TaskSchedulerProtocol` | `AtomicTaskSchedulerProtocol` | `pipeline()`, `stage_add()`, `stage_remove()` |
| `DeadQueueProtocol` | `AtomicDeadQueueProtocol` | `backend_key`, `pipeline()` |
| `CronDAGSchedulerProtocol` | `AtomicCronDAGSchedulerProtocol` | `backend_key`, `pipeline()`, `stage_reschedule()`, `stage_set_active_run()`, `stage_clear_active_run()` |

`pipeline()` returns a `TransactionHandle` — an opaque write batch with a single `async def execute() -> list[object]` method. For Redis, this is a `Pipeline`. For SQL, it could be a list of deferred statements that commit in one transaction.

---

## Atomic pipeline mode

When the stores share the task state's connection (the same Redis client, or the same SQL database), `StateManager` batches related mutations into a single transaction (`MULTI/EXEC`, or one SQL `BEGIN ... COMMIT`). Either all writes in a batch succeed or none do.

Operations that use atomic pipelines:

| Operation | What is batched |
| --- | --- |
| Submit task | ZADD queue + save blob + register DAG run |
| Fail task with DLQ | Save blob + add to DLQ |
| Schedule task | Save blob + ZADD scheduler |
| Cancel submitted task | ZREM from queue + save blob, compare-and-set from SUBMITTED |
| Resubmit from DLQ | Save blob + ZADD queue + ZREM from DLQ |
| Mark task stalled | Save blob + ZREM heartbeat |
| Dispatch scheduled task | ZADD queue + save blob + HDEL scheduler entry, compare-and-set from SCHEDULED |
| Complete cron task | Save blob + clear active-run marker |

Every status change is a compare-and-set (`StateManager.transition`, over `atomic_save_if_status`): the task is read under WATCH (Redis, retrying on `WatchError`) or `SELECT FOR UPDATE` (SQL, no retry loop), and the write and everything staged with it commit only if the stored status is still the expected one. Dispatching a scheduled task is one of them, from `SCHEDULED`.

`stage_remove_heartbeat` (on `AtomicTaskStateProtocol`) stages the heartbeat sorted-set removal onto an existing pipeline, so stall detection can batch the blob save and the heartbeat removal in one transaction without `StateManager` touching Redis key names directly.

A cancel and a worker's pickup are compare-and-sets against each other. A worker claims a task it popped by saving it `STARTED` only if it is still stored `SUBMITTED` (`StateManager.claim_task`), and a cancel saves `CANCELLED` only if the task still has the status it was read with (`_cancel_if_unstarted`, through `atomic_save_if_status`). Every way into a queue stores `SUBMITTED`, so a failed claim means something else claimed the task, and the worker drops it unrun. A failed cancel re-reads and signals the task if a worker now has it.

---

## Saga mode

A store that does not share the task state's connection (or every store but the task state, with `force_saga=True`) is written after the task state's transaction commits. The task state is always written first, as the authoritative source of truth, and its own writes stay one transaction. The writes to the other stores follow.

If the process crashes between the commit and those writes, the Cleaner reconciles:

- **SUBMITTED tasks not in any queue**: the Cleaner's `--unclaimed-task-age` check finds tasks stored SUBMITTED in no queue and puts them back.
- **DLQ entries for tasks that were resubmitted**: the Cleaner cross-references DLQ entries against task status; tasks in SUBMITTED or STARTED state are removed from the DLQ.
- **Scheduler entries for tasks that were cancelled**: the scheduler's `next_due_bulk` skips tasks whose status is CANCELLED when popped.
- **Scheduler and DLQ adds that never ran**: a lost add would strand its task (`SCHEDULED` and never dispatched, or failed and out of the DLQ), and nothing else redoes it. So `UnitOfWork` records each one (`PendingSagaWrite`, `jobbers/models/saga.py`) in the task state's transaction, and clears the record once the add ran. The Cleaner's `--saga-write-age` redoes an add still recorded, from the stored task and only while the task is still `SCHEDULED` (a scheduler add) or stuck (a DLQ add). Records live in the task state: a hash per kind on Redis (`saga-writes:{kind}`), the `task_saga_writes` table on SQL. They hold only unfinished writes, so the check reads no history. Atomic mode records nothing.

Saga mode makes the following consistency tradeoffs explicit:

| Operation | Risk window | Cleaner compensation |
| --- | --- | --- |
| Fail task → add to DLQ | Blob saved FAILED, DLQ write not yet executed | `--saga-write-age` redoes the add recorded with the commit |
| Schedule a task or a delayed retry | Blob saved SCHEDULED, scheduler entry not yet written | `--saga-write-age` redoes the add recorded with the commit |
| Submit, requeue, resubmit from DLQ (separate queue) | Blob saved SUBMITTED, queue entry not yet written | `--unclaimed-task-age` finds the SUBMITTED task in no queue and requeues it |
| Cancel submitted task | Blob saved CANCELLED, queue entry never removed | Worker pops the task, fails its claim (stored status is not SUBMITTED), discards |
| Dispatch scheduled task | Compare-and-set applied, scheduler remove not yet executed | Scheduler pops the task again; the compare-and-set from SCHEDULED finds it SUBMITTED and skips it |

---

## SQL task state adapter

`SQLTaskState` fully implements both `TaskStateProtocol` and `AtomicTaskStateProtocol`. All methods have direct SQL equivalents:

| Protocol method | SQL implementation |
| --- | --- |
| `save_task` / `get_task` | `INSERT OR REPLACE` / `SELECT` on a tasks table |
| `atomic_save_if_status` | `SELECT ... FOR UPDATE`, then (with `unless_cancelling`) `SELECT ... FOR UPDATE` on the run's `dag_runs` row to read its cancel flag, then the upsert and the staged writes, in one transaction |
| `stage_set_heartbeat` (the claim's lease) / `update_task_heartbeat` | `UPDATE tasks SET heartbeat_at = ?` |
| `refresh_task_heartbeat` (a worker's beat) | `UPDATE tasks SET heartbeat_at = ? WHERE heartbeat_at IS NOT NULL` |
| `transact_on_records` | `SELECT ... FOR UPDATE` on the present task rows in id order, then on the run's `dag_runs` row (its cancel flag, and the anchor for records that do not exist yet), then a second read of each record that was absent, then the staged writes, in one transaction. A record read as absent is created with a plain `INSERT`, not the upsert: an absent row cannot be locked, so a creator acting on a stale read hits the duplicate key, rolls back and reruns its plan from a fresh read rather than overwriting a task another creator wrote and a worker may have claimed. Task rows always come before `dag_runs`, the order every status change takes them in: the opposite order deadlocks on Postgres. The records are read with one `IN (...)` per 500 ids, and consecutive staged submits run as one bulk insert (`ON CONFLICT DO NOTHING ... RETURNING` when creating, so an id missing from the result is the duplicate that reruns the plan), so the statement count does not grow with the number of records. |
| `remove_task_heartbeat` / `stage_remove_heartbeat` | `UPDATE tasks SET heartbeat_at = NULL` |
| `init_fan_in` / `fan_in_complete` | Fan-in table with savepoint-protected INSERT |
| `get_stale_tasks` | `SELECT ... WHERE heartbeat_at < ?` |
| `clean_terminal_tasks` | `DELETE WHERE status IN (...) AND completed_at < ?` |

On SQLite every engine (`create_sql_engine`) sends `BEGIN IMMEDIATE` itself, with the driver's own transaction handling off. The driver sends none before a `SAVEPOINT`, so the savepoint-guarded inserts above would otherwise open the transaction themselves and commit it when they end, and a transaction that failed afterwards would keep their writes. `IMMEDIATE` takes SQLite's write lock at the start, so transactions take turns, waiting up to the driver's 5-second busy timeout: under a deferred `BEGIN`, two transactions that both read and then write (a guarded read, then the write it decides) find SQLite refusing the second at once with `database is locked`, to avoid a deadlock. SQLite allows one writer at a time anyway; a deployment that needs concurrent writers uses Postgres.

`pipeline()` returns a `SQLTransactionBatch` — a staged-transaction object that accumulates SQL callables and executes them in a single `BEGIN ... COMMIT`. A compare-and-set uses `SELECT FOR UPDATE` (non-SQLite) instead of Redis WATCH/MULTI. No retry loop is needed; SQL's pessimistic row lock provides the same concurrency guarantee.

---

## Why RabbitMQ for the task queue is harder

`TaskQueueProtocol` has three methods that are structurally incompatible with AMQP:

**`remove_from_queue(task_id, queue)`** — AMQP provides no way to remove a specific message from a queue by ID. Messages can only be consumed and acked/nacked. Cancelling a SUBMITTED task currently removes it from the queue before any worker can claim it. With RabbitMQ this is impossible: the worker would have to consume the message, check the task status from `TaskStateProtocol`, and discard it if CANCELLED. This makes cancel-SUBMITTED eventually consistent rather than immediate.

**`check_rate_limit_and_enqueue(task_id, queue, score, window_start, max_count)`** — atomically checks a sliding rate-limit window and enqueues only if under the limit. The sliding window state must live somewhere (Redis or SQL), and the check-then-publish step cannot be atomic across RabbitMQ and an external store. Rate limiting would need to be refactored into a separate interface.

**`enqueue(task_id, queue, score)`** — the `score` parameter encodes priority (submitted_at timestamp). RabbitMQ priority queues use coarse integer levels (0–255) and are FIFO within a level. Score-based ordering would need to be dropped or approximated.

A RabbitMQ-backed `TaskQueueProtocol` could be built if the above constraints are relaxed by protocol change:

1. Drop `remove_from_queue` from the protocol; require workers to check task status before executing and discard cancelled tasks.
2. Extract rate limiting into a separate `RateLimitProtocol` satisfied by an external store.
3. Replace `score` with a coarse priority level or drop priority ordering entirely.
4. Expand the Cleaner's reconciliation to handle tasks stuck in SUBMITTED state without a matching queue entry (since RabbitMQ does not expose queue membership for inspection the way Redis sorted sets do).

---

## backend_key and same-backend detection

`backend_key` is a stable string property on all Atomic adapters that identifies the backend instance. For Redis adapters, `SharedTaskAdapterMixin` returns `str(id(self.data_store))` — the Python object identity of the Redis client. Two adapters backed by the same Redis client object therefore share a `backend_key` and will be detected as same-backend.

`StateManager` uses `backend_key` at construction time for cron-specific same-backend detection: `_atomic_cron` is set only when the cron scheduler implements `AtomicCronDAGSchedulerProtocol` **and** its `backend_key` matches the task-state adapter's `backend_key`. When this condition is met, cron ops (`stage_reschedule`, `stage_set_active_run`, `stage_clear_active_run`) are folded into the same atomic pipeline as task-state ops during dispatch and completion. The three-way atomic mode check (task state + scheduler + DLQ) uses `isinstance` alone, without `backend_key` comparison, since those three adapters are always co-located on the same Redis instance in the current deployment model.
