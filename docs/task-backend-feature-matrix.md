# Task Backend Feature Matrix

Compares `redis`, `redis_json`, `sql`, and `static` across protocol support, feature availability, per-operation complexity, and storage footprint.

---

## Protocol support

| Protocol | `redis` | `redis_json` | `sql` | `static` |
| --- | --- | --- | --- | --- |
| `TaskStateProtocol` | ✅ | ✅ | ✅ | ❌ |
| `AtomicTaskStateProtocol` | ✅ | ✅ | ✅ | ❌ |
| `TaskSubmitProtocol` | ✅ | ✅ | ✅ | ❌ |
| `TaskSchedulerProtocol` | ✅ | ❌ (delegates to `redis`) | ✅ | ❌ |
| `AtomicTaskSchedulerProtocol` | ✅ | ❌ | ✅ | ❌ |
| `DeadQueueProtocol` | ✅ | ✅ | ✅ | ❌ |
| `AtomicDeadQueueProtocol` | ✅ | ✅ | ✅ | ❌ |
| `CronDAGSchedulerProtocol` | ✅ | ❌ (delegates to `redis`) | ✅ | ✅ read-only |
| `AtomicCronDAGSchedulerProtocol` | ✅ | ❌ | ✅ | ❌ |

`redis_json` has no native `TaskScheduler` or `CronDAGScheduler` — when those are set to `redis_json`, the system falls back to the plain `redis` implementations (sorted-set based, not JSON).

---

## Feature support

| Feature | `redis` | `redis_json` | `sql` | `static` |
| --- | --- | --- | --- | --- |
| Rate-limited submission | ✅ | ✅ | ✅ | ❌ |
| Server-side task filtering | ❌ Python-side after fetch | ✅ RediSearch `FT.SEARCH` | ✅ SQL `WHERE` clause | N/A |
| Multi-field sort on task list | ❌ `submitted_at` only (sorted-set score) | ✅ any RediSearch sortable field | ✅ any indexed column | N/A |
| Write operations | ✅ | ✅ | ✅ | ❌ raises `RoutingBackendReadOnlyError` |
| Durable storage | ✅ Redis AOF/RDB | ✅ Redis AOF/RDB | ✅ database | ❌ in-process only, resets on restart |
| Atomic pipeline mode | ✅ MULTI/EXEC | ✅ MULTI/EXEC | ✅ `SELECT FOR UPDATE` | ❌ |
| External dependency | Redis | Redis Stack (RedisJSON + RediSearch) | SQLAlchemy + database driver | None |

---

## Operation complexity

Counts the number of network round-trips and server-side operations per call. Lua scripts execute atomically on the Redis server and count as **1 round-trip** regardless of how many Redis commands they contain internally.

### Task submission

| Operation | `redis` | `redis_json` | `sql` |
| --- | --- | --- | --- |
| `submit_task` | 1 Lua script: `EXISTS` + `ZADD` + `SET` + `SADD`/`SREM` + `ZADD` + `SADD` + 4×`HSETNX` (DAG) | 1 Lua script: `EXISTS` + `ZADD` + `JSON.SET` + `SADD`/`SREM` + `ZADD` (DAG) | 1 transaction: `UPSERT tasks` + `UPDATE`/`INSERT task_queue` + optional `INSERT dag_runs`/`dag_run_pending` |
| `submit_rate_limited_task` | 1 Lua script: `ZREMRANGEBYSCORE` + `ZCARD` + 2×`ZADD` + `SET` + `SADD`/`SREM` + 2×`ZADD` (DAG) | 1 Lua script: same, `JSON.SET` instead of `SET` | 1 transaction: `INSERT` anchor row (savepoint, ignore conflict) + `SELECT ... FOR UPDATE` anchor + `DELETE` expired `rate_limit_entries` + `SELECT COUNT` + `UPSERT rate_limit_entries` + `UPSERT tasks` + `UPDATE`/`INSERT task_queue` |
| `get_next_task` (pop) | 1 Lua script: `ZPOPMIN` + `GET` | 1 Lua script: `ZPOPMIN` + `JSON.GET` | 1 transaction: `SELECT FOR UPDATE` + `DELETE task_queue` + `SELECT tasks` |

### Task state reads and writes

| Operation | `redis` | `redis_json` | `sql` |
| --- | --- | --- | --- |
| `get_task` (single lookup) | 1× `GET` | 1× `JSON.GET` | 1× `SELECT` |
| `save_task` (update) | 1 pipeline: `SET` + optional `ZADD` heartbeat | 1 pipeline: `JSON.SET` + optional `ZADD` heartbeat | 1× `UPDATE` |
| `get_all_tasks` (list + filter) | 1× `ZRANGE`/`ZRANGEBYSCORE` (fetches `limit × 5` IDs) + **N× `GET`** (one per candidate), filtered in Python | 1× `FT.SEARCH` with server-side filter and sort | 1× `SELECT` with `WHERE` + `ORDER BY` + `LIMIT` |
| `get_dag_run` (DAG fan-in) | `ZSCORE`(`dag-runs`) + `SUNION`(pending, closed sets) + `HMGET`(meta hash) — 3 round trips, no per-task fetch | same shape with `JSON.GET`(meta doc) in place of `HMGET` — 3 round trips, no `FT.SEARCH` | 2 sequential `SELECT`s (`dag_runs`, then `tasks WHERE dag_run_id = ...`) — no join |

The critical difference in `get_all_tasks`: `redis` does **N+1 round-trips** (one range scan followed by one `GET` per candidate), and may return fewer than `limit` results when filters are selective relative to the `limit × 5` prefetch window. `redis_json` and `sql` both complete in a single server-side query.

### Scheduling and dead letter queue

| Operation | `redis` | `redis_json` | `sql` |
| --- | --- | --- | --- |
| `add` to task scheduler | 1× `ZADD` | 1× `ZADD` (delegates to `redis`) | 1× `INSERT` |
| `get_due_tasks` (poll) | 1× `ZRANGEBYSCORE` | 1× `ZRANGEBYSCORE` (delegates to `redis`) | 1× `SELECT WHERE scheduled_at <= now` |
| `push` to dead queue | 1× `ZADD` + `SET` | 1× `ZADD` + `JSON.SET` | 1× `INSERT` |
| `get_dead_tasks` (list) | 1× `ZRANGE` + N× `GET`, filtered in Python | 1× `FT.SEARCH` | 1× `SELECT` with `WHERE` + `LIMIT` |

---

## Storage footprint

| Dimension | `redis` | `redis_json` | `sql` |
| --- | --- | --- | --- |
| Task blob encoding | msgpack (binary) | JSON (text) | JSON in `task_data` text column |
| Relative blob size | smallest | ~2–3× msgpack | ~2–3× msgpack |
| Index overhead | sorted sets per queue + per-name `SADD` sets | RediSearch inverted index (maintained on every write) | B-tree indexes on `tasks.queue`, `tasks.status`, `task_queue.submitted_at` |
| Schema overhead | none — sparse key-value | none — document store | fixed schema: `tasks`, `task_queue`, `dag_runs`, `task_fan_in` tables |
| Heartbeat storage | ZADD score in `heartbeats` sorted set | ZADD score in `heartbeats` sorted set | nullable `heartbeat_at` column in `tasks` table |
| Fan-in sets | per-run hashes, removed with the run by the Cleaner (`fan_in_ttl` opt-in expiry) | per-run hashes, removed with the run by the Cleaner (`fan_in_ttl` opt-in expiry) | `task_fan_in` / `fan_in_anchors` rows keyed by `dag_run_id`, removed with the run by the Cleaner (`fan_in_ttl` ignored) |
| Rate limit window | sorted set per queue (`ZADD`/`ZREMRANGEBYSCORE`) | sorted set per queue (delegates to `redis` Lua script) | `rate_limit_entries` table row per (queue, task_id) + one `rate_limit_anchors` row per queue for `SELECT FOR UPDATE` serialization; pruned by age via `clean_rate_limiter` (Cleaner) |

---

## StateManager consistency modes

`StateManager` selects one of two consistency strategies at construction time based on which adapters are wired in.

### Atomic pipeline mode

**Condition:** the task state always supports transactions (`StateManager` requires `AtomicTaskStateProtocol` and `AtomicDagRunProtocol`), so its own writes are always one transaction. Each other store -- the queue (`TaskSubmitProtocol`), scheduler, DLQ and cron scheduler -- joins it when it *shares the task state's datastore connection* (equal `backend_key`: the same Redis client, or the same SQL database), implements its `Atomic*` sub-protocol where it has one, and `force_saga=False`. The check is made per store: a store on another datastore is written as a saga step after the task state commits, while the stores that do share it keep their shared transaction.

In practice this means all adapters belong to the same backend:

| Backend combination | Atomic mode | Mechanism |
| --- | --- | --- |
| `redis` task state + `redis` scheduler + `redis` DLQ | ✅ | WATCH / MULTI / EXEC; retries on `WatchError` |
| `redis_json` task state + `redis` scheduler + `redis_json` DLQ | ✅ | same Redis client; WATCH / MULTI / EXEC |
| `sql` task state + `sql` scheduler + `sql` DLQ | ✅ | `SELECT FOR UPDATE` inside a single transaction; no retry needed |
| any mixed combination | ❌ saga for the stores not on the task state's datastore | e.g. `sql` task state + `redis` DLQ: the DLQ add runs after the SQL commit |
| `force_saga=True` | ❌ saga for every store but the task state | explicit override for testing; the task state's own writes stay one transaction |

Each multi-step operation builds a `pipeline(transaction=True)`, stages all writes with `stage_*` methods, then calls `pipe.execute()` once. The pipeline either commits entirely or not at all — no partial state is possible.

### Saga mode

**Condition:** a store is on a different datastore from the task state, or does not implement its `Atomic*` sub-protocol, or `force_saga=True`. The task state itself is never a saga store.

The task state's transaction commits first; the separate store's write runs after it. Every status change is still a compare-and-set in the task state's transaction (`StateManager.transition`), so only the follow-on write to the separate store can be lost to a crash, and the Cleaner detects and compensates that.

| Operation | Shared transaction | Separate store (after the commit) | Cleaner compensation |
| --- | --- | --- | --- |
| `fail_task` | compare-and-set + `stage_add` DLQ | compare-and-set → `add_to_dlq` | if the DLQ add is lost, the task stays FAILED and resumable but has no DLQ entry |
| `resubmit_dead_tasks` | compare-and-set + `stage_requeue` + `stage_remove` DLQ per task | compare-and-set → `enqueue` (separate queue) → `remove_from_dlq` | a lost enqueue is a SUBMITTED task in no queue (`--unclaimed-task-age`); a lost DLQ remove is an entry whose task is no longer stuck, removed by the next resubmit |
| `schedule_new_task` / `schedule_retry_task` | save (or compare-and-set) + `stage_add` scheduler | save → `scheduler.add` | if the scheduler add is lost, the task stays SCHEDULED with no due entry; `--recover-orphaned-scheduled` rescues it |
| `dispatch_scheduled_task` | compare-and-set from SCHEDULED + `stage_requeue` + `stage_remove` scheduler | compare-and-set → `scheduler.remove` → `enqueue` | a lost enqueue: `--unclaimed-task-age`; a scheduler entry popped again finds the task SUBMITTED and is skipped |
| `request_task_cancellation` (SUBMITTED) | compare-and-set from SUBMITTED + `stage_remove_from_queue` | compare-and-set only — queue entry left in place | No Cleaner step: the worker that pops the entry fails its claim (`claim_task`) and drops the task |
| `request_task_cancellation` (SCHEDULED) | compare-and-set from SCHEDULED + `stage_remove` scheduler | compare-and-set → `scheduler.remove` | if the remove is lost, the scheduler finds the task CANCELLED and skips its dispatch |
| `spawn` (post-processing's successors, router choices, collectors, fan-outs, placeholders) | `transact_on_records`: records, scope registration, fan-ins and `stage_submit_task` per task | the same transaction → `enqueue` each | a lost enqueue: `--unclaimed-task-age` |
| `requeue_task`, retries, resume | compare-and-set + `stage_requeue` | compare-and-set (with the outcome forget and scope reopen) → `enqueue` | a lost enqueue: `--unclaimed-task-age` |

### Cron atomic sub-mode

Cron DAG dispatch follows the same per-store rule. The cron scheduler is folded into the *same* transaction as task-state ops only when both share a datastore connection, detected via `backend_key` equality; its writes are `_UnitOfWork.cron_dispatched`:

| Cron scheduler | Task-state adapter | Cron sub-mode |
| --- | --- | --- |
| `RedisCronDAGScheduler` | `RedisTaskState` or `RedisJSONTaskState` | ✅ same pipeline: reschedule + fan-in init + (optional) submit in one MULTI/EXEC |
| `SQLCronDAGScheduler` | `SQLTaskState` | ✅ same pipeline: reschedule + fan-in init + submit in one transaction |
| `RedisCronDAGScheduler` | `SQLTaskState` | ❌ another datastore: fan-in init + submit commit first, then the reschedule and active-run marker in the cron scheduler's own transaction |
| `StaticCronDAGScheduler` | any | ❌ no transactions: fan-in init + submit commit first, then sequential `reschedule` and `set_active_run` calls |

The write ordering in cron dispatch is intentional: the run is committed **before** the entry is rescheduled. A crash between the two means the cron entry fires again on the next poll (a tolerable duplicate), but the cron schedule is never silently lost. A rate-limited root is submitted through `submit_task` after the commit; a rejection skips that one occurrence.

---

## Backend-specific quirks

### `redis` (plain Redis)

#### `get_all_tasks` — filtering and pagination

Filters (`task_name`, `task_version`, `status`) are applied in Python after fetching `limit × 5` candidate IDs from the queue sorted set. Two problems follow from this:

**Under-sized pages.** When filters are selective, fewer than `limit` tasks survive the filter pass and the returned page is smaller than requested. There is no continuation cursor or "has more" signal — the caller cannot distinguish a short page caused by filtering from one caused by reaching the end of the queue.

**Offset applied before filtering.** Both `ZRANGEBYSCORE` and `ZRANGE` apply `offset` to raw sorted-set positions, not to filtered results. With a non-zero offset and active filters, pages can overlap (a task already seen on page N can re-appear on page N+1) or leave gaps (tasks that would survive the filter are skipped because their raw position falls below the offset window). Reliable paginated queries require either no filters or switching to `redis_json` / `sql`.

#### DLQ `get_by_filter` — filtered queries are unbounded (but still ordered)

Any filter (queue, task name, or both) switches from `ZREVRANGE` on the main DLQ sorted set to a set membership lookup (`SMEMBERS` or `SINTER`), which returns members in arbitrary order — but the filtered path then re-sorts those members newest-first by looking up each one's `failed_at` score in the main DLQ sorted set, so filtered results end up ordered the same as the unfiltered path (matching RedisJSON's ordering). The version filter is always applied in Python after bulk-fetching all matching blobs. The `limit` parameter trims the final Python list but does not bound how many task blobs are fetched from Redis — every filtered query reads all matches regardless of the requested page size.

---

### `sql` (SQLAlchemy)

#### Concurrent workers on SQLite can claim the same task

`get_next_task` uses `SELECT FOR UPDATE SKIP LOCKED` on PostgreSQL to atomically claim a task row. On SQLite, `FOR UPDATE` is unsupported and is omitted (controlled by `"sqlite" not in dsn`). Two concurrent workers can `SELECT` the same task ID within overlapping transactions before either commits. Both then issue `DELETE` — one deletes the row, the other deletes 0 rows but the transaction still commits without error — and both proceed to fetch the task blob and execute it. **SQLite is not safe for multi-worker deployments; use PostgreSQL.**

#### Rate-limited submission serializes on a per-queue anchor row

`submit_rate_limited_task` (`jobbers/adapters/sql/task_submit.py`) reproduces the Redis sorted-set sliding window with two tables: `rate_limit_anchors` (one row per queue, that row's sole purpose is to be locked) and `rate_limit_entries` (one row per task_id currently inside the window). Each call inserts the anchor row if missing (via a savepoint that swallows the `IntegrityError` from a concurrent insert), then locks it with `SELECT ... FOR UPDATE` — on PostgreSQL this serializes all concurrent submitters to the same queue; on SQLite the lock is a no-op (same `"sqlite" not in dsn` guard as `get_next_task`), so concurrent SQLite submitters can race past the count check and both succeed when only one slot remains. Expired entries (`submitted_at < now - period`) are deleted before the `COUNT` check on every call rather than via a separate cleanup pass — `clean_rate_limiter` (called from the Cleaner) only prunes entries older than `rate_limit_age`, a coarser safety net independent of any specific queue's period. Re-submitting a task_id already inside the window is idempotent: it refreshes `submitted_at` without consuming a new slot, matching the Redis Lua script's `ZADD` semantics on an existing member.
