# Operations Guide

## Installation

### Prerequisites

- Python 3.11+
- Redis (plain Redis or Redis Stack — see [Adapters](#adapters))
- Node.js 18+ and npm (for the frontend)

### Backend

```bash
pip install -e .
```

This installs the `jobbers` package and registers six CLI entry points:
`jobbers_manager`, `jobbers_worker`, `jobbers_cleaner`, `jobbers_scheduler`, `jobbers_openapi`, `jobbers_migrate`.

Run the migration tool before starting any process for the first time:

```bash
jobbers_migrate
```

This creates the SQL tables for whichever of `ROUTING_BACKEND` / `TASK_BACKEND` / `DLQ_BACKEND` / `TASK_SCHEDULER_BACKEND` / `CRON_DAG_SCHEDULER_BACKEND` are actually set to `sql` (an all-non-SQL deployment creates nothing) — same selective logic every process already applies to itself at startup.

Run it again after upgrading. It brings an existing database up to date in place: it adds the tables, columns and indexes a release introduced, and existing rows get each new column's default. If it finds something it can't fix by adding (a missing column with no default, or a leftover column that is required but no longer written), it stops with an error naming it and changes nothing; recreate the database, or fix that column by hand. It never drops anything, and doesn't compare column types.

When `ROUTING_BACKEND=redis_json`, it also creates the RediSearch routing indexes ahead of time instead of waiting for the first process to start.

If the deployment loads [applications](applications.md), `jobbers_migrate` then applies each app's migrations in dependency order. It selects apps the same way the runners do (`--app`, `JOBBERS_APPS` or `JOBBERS_CONFIG`). Use `--status` to see what is pending and `--dry-run` to preview; neither changes anything. Every other process refuses to start while an app's migrations are pending (`JOBBERS_SCHEMA_CHECK=strict`, the default). See [Deploying](applications.md#deploying-jobbers_migrate-and-the-schema-check).

### Frontend

```bash
cd frontend
npm install
npm run dev       # dev server at http://localhost:5173
```

The dev server proxies `/api/*` to `http://localhost:8000` (the Manager API). Set the `VITE_PROXY_TARGET` environment variable to override the target:

```bash
VITE_PROXY_TARGET=http://my-manager-host:8000 npm run dev
```

To build for production:

```bash
npm run build     # output in frontend/dist/
```

---

## Running with Docker Compose

```bash
docker compose up
```

This starts:

| Container | Port | Description |
| --- | --- | --- |
| `manager` | 8000 | FastAPI API server |
| `worker` | — | Task execution |
| `redis` | 6379 | Task queues and state |
| `frontend` | 3000 | Admin UI (dev mode with HMR) |
| `collector` | 4317 / 4318 | OpenTelemetry Collector |
| `openobserve` | 5080 | Metrics and logs UI |

The `cleaner` is not included in the default compose file; run it as a cron job or add it as an additional service.

---

## Running Each Process

### Manager

```bash
jobbers_manager [--app NAME_OR_REF ...] [<task_module>]
```

Starts the FastAPI web server on port 8000. Tasks come from [applications](applications.md) (`--app`, repeatable, or `JOBBERS_APPS` / `JOBBERS_CONFIG`) and/or the optional `<task_module>` argument, a Python module that registers tasks with `@register_task`, given as a dotted import path or a file path:

```bash
jobbers_manager myapp.tasks
jobbers_manager /srv/myapp/tasks.py
```

Pass `--static-config routing.json` to load queue/role config from a file instead of a database (implies `ROUTING_BACKEND=static`). Both JSON and YAML (`.yaml`/`.yml`) are accepted; YAML requires `pyyaml` to be installed.

```bash
jobbers_manager --static-config routing.json myapp.tasks
jobbers_manager --static-config routing.yaml myapp.tasks   # requires pyyaml
```

Run one or more Manager instances. Because all state lives in Redis and SQL, any number can run concurrently behind a load balancer.

**Environment variables:**

| Variable | Default | Description |
| --- | --- | --- |
| `TASK_BACKEND` | `redis_json` | Task storage backend: `redis_json` (Redis Stack), `redis` (plain Redis), or `sql`. See [task-backend-feature-matrix.md](task-backend-feature-matrix.md). |
| `DLQ_BACKEND` | `redis` | Dead-letter queue adapter: `redis`, `redis_json`, or `sql`. Defaults to match `TASK_BACKEND` in most deployments. |
| `TASK_SCHEDULER_BACKEND` | `redis` | Delayed-task scheduler adapter: `redis` or `sql`. |
| `ROUTING_BACKEND` | `sql` | Where queue/role config is stored: `sql`, `redis`, `redis_json`, or `static`. See [routing-backend-feature-matrix.md](routing-backend-feature-matrix.md). |
| `REDIS_URL` | `redis://localhost:6379` | Redis connection URL |
| `SQL_PATH` | `sqlite+aiosqlite:///jobbers.db` | SQLAlchemy URL; used when any backend is set to `sql`. Use `postgresql+asyncpg://...` for multi-worker deployments — SQLite does not support `SELECT FOR UPDATE` and is unsafe when multiple workers share the same SQL task state. |
| `FORCE_SAGA_MODE` | `false` | Set to `true` to write the queue, scheduler, DLQ and cron scheduler after the task state's transaction (saga coordination) even when they share its datastore. The task state's own writes (records, DAG-run membership and outcomes, scopes) stay one transaction either way. Not needed for mixed backends: a store on a different datastore is always written that way. Useful for debugging cross-store state issues. |
| `JOBBERS_APPS` | _(unset)_ | Comma-separated apps to load (entry-point names or `module:attr`), used when no `--app` is given. See [applications.md](applications.md#loading-apps-at-startup). |
| `JOBBERS_CONFIG` | _(unset)_ | Path to a JSON/YAML config file with `apps`, `app_settings` and `schema_check`. |
| `JOBBERS_SCHEMA_CHECK` | `strict` | Startup check of app migrations: `strict`, `warn` or `off`. Overrides `schema_check` in the config file. |
| `JOBBERS_APP_<APP>__<FIELD>` | — | App settings, e.g. `JOBBERS_APP_EMAIL__SMTP_HOST`. JSON for list/dict fields. |
| `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` | `http://localhost:4317` | OTLP gRPC endpoint for metrics |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | `http://localhost:4317` | OTLP gRPC endpoint for traces |
| `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT` | `http://localhost:4317` | OTLP gRPC endpoint for logs |
| `OTEL_LOGS_EXPORTER` | _(unset — logs disabled)_ | Set to `otlp` to enable log export |

---

### Worker

```bash
WORKER_ROLE=default \
WORKER_CONCURRENT_TASKS=5 \
WORKER_TTL=50 \
jobbers_worker [--app NAME_OR_REF ...] [<task_module>]
```

Starts a worker process that pulls tasks from Redis queues and executes them. Like the manager, it loads apps and/or `<task_module>` to register task functions. The Scheduler and Cleaner accept the same `--app` / `<task_module>` arguments, so apps' lifecycle hooks and schema check run there too. Pass `--static-config routing.json` to use a static routing backend.

**`--poll-interval SECONDS`** (default `1.0`) is how long an idle worker waits for a task before it re-reads its queues: the timeout of Redis's blocking pop, and the wait between polls on SQL, which has no blocking pop. It bounds how long a queue pause, a role change or freed capacity takes to reach an idle worker, and on SQL how long a newly queued task can wait for one. Lower it for faster reaction at the cost of one more round trip per interval per idle worker; raising it makes idle workers cheaper and slower to notice changes. A busy worker is unaffected: it re-reads its queues before every fetch.

**Environment variables:**

| Variable | Default | Description |
| --- | --- | --- |
| `WORKER_ROLE` | `default` | Role this worker consumes. Workers pull from all queues assigned to this role. |
| `WORKER_CONCURRENT_TASKS` | `5` | Max tasks running simultaneously in this process. |
| `WORKER_TTL` | `50` | Exit after processing this many tasks (memory leak protection). Set to `0` for indefinite. |
| `REDIS_URL` | `redis://localhost:6379` | Redis connection URL |
| `SQL_PATH` | `sqlite+aiosqlite:///jobbers.db` | SQLAlchemy URL for queue/role config |
| `OTEL_*` | _(same as Manager)_ | OpenTelemetry endpoints |

Scale horizontally by running more worker processes. Workers are fully independent — they coordinate only through Redis and SQL. Workers detect role and queue configuration changes automatically without restart. For guidance on sizing `WORKER_CONCURRENT_TASKS` and Redis connection/server settings, plus a reusable load-testing script, see [benchmarking-and-performance.md](benchmarking-and-performance.md).

On `SIGTERM`, each in-flight task is handled according to its `on_shutdown` policy before the process exits.

#### Queue configuration refresh

> Changing queue config or role membership on a running system: see [queue-operations.md](queue-operations.md).

Workers do not require a restart to pick up changes to their role's queue list or to individual queue configurations (concurrency limits, rate limits). The mechanism works as follows:

**Refresh tag.** Each role has a `refresh_tag` (a ULID) stored in the routing backend. `TaskGenerator.queues()` compares the stored tag against its locally cached value on every iteration. A mismatch means the role's queue assignment has changed: the worker reloads its queue list from the routing backend and invalidates its per-queue configuration cache.

**What bumps the tag.** The tag is updated automatically whenever:

| Operation | API call |
| --- | --- |
| Queue list for a role is replaced | `POST /queues/{role}` or `PUT /roles/{role_name}` |
| A role is created | `POST /roles` |
| A queue's config is updated | `PUT /queues/{queue_name}` |
| A queue is deleted | `DELETE /queues/{queue_name}` |

It can also be bumped manually:

```bash
curl -X POST http://localhost:8000/roles/default/refresh
# {"role": "default", "refresh_tag": "01JT..."}
```

**Notification via pub/sub.** In addition to polling, each worker subscribes to the Redis channel `queue-config-refresh:{role}` when it starts. Whenever a tag is bumped the Manager publishes to that channel, and the worker picks the change up on its next loop iteration.

**Typical propagation latency.** For workers actively pulling tasks the lag is one loop iteration — effectively immediate. An idle worker waits at most its `--poll-interval` (default 1 second) for a task before the next iteration, so that bounds its lag. (The wait used to have no timeout on Redis, so an idle worker could miss a role change or a pause until a task arrived, and then take that task from a queue it should no longer read.)

**Observability.** Two OTel metrics track refresh activity on each worker:

- `queue_config_refreshes{role=...}` — increments each time a worker reloads its queue list.
- `refresh_lag_ms{role=...}` — records the time between when the tag was written and when the worker picked it up, derived from the ULID timestamp embedded in the tag.

---

### Cleaner

A one-shot command designed to be run on a cron schedule. It prunes stale Redis entries and detects stalled tasks.

```bash
jobbers_cleaner \
  --stale-time 600 \
  --completed-task-age 86400 \
  --dlq-age 2592000 \
  --rate-limit-age 604800
```

Duration arguments (`--stale-time`, `--frozen-continuation-age`, `--unclaimed-task-age`, `--completed-task-age`, `--dlq-age`, `--rate-limit-age`) are in seconds. All arguments are optional.

If a step fails, or one task's repair within a step does, the error is logged with its traceback and every other step and task is still processed; the command then exits with status 1. A record the Cleaner cannot handle therefore shows up as a failed cron run each time, without stopping the rest of the pass.

| Argument | Description |
| --- | --- |
| `--stale-time <s>` | Mark tasks whose heartbeat is older than this as `stalled`. |
| `--completed-task-age <s>` | Delete standalone terminal tasks that finished longer ago than this, and whole DAG runs (their tasks, fan-in and scope tracking) whose last task finished longer ago than this. DAG tasks are only ever deleted with their run. A run with a task still `submitted`, `started` or `scheduled` is kept however old it is, whatever the run's own status. |
| `--clear-scheduled-and-dlq` | Cancel every scheduled task (delayed retries and delayed submissions) and empty the dead letter queue, for resetting in development. DAG runs record the cancellations. A dead-lettered task keeps its `failed` record, so its run stays resumable. |
| `--report-stranded-scheduled` | Read-only. Logs a warning for every deleted queue that still holds scheduled tasks; the Scheduler never dispatches those. Recreate the queue and put it in a role to release them. |
| `--cancel-queued-tasks` | Cancel every task waiting in a queue, for resetting queues in development. Each task is taken off its queue and marked `cancelled`, so a DAG run records it and stays resumable. Running tasks and scheduled retries are untouched. A task a worker picks up during the reset runs instead of being cancelled, so stop workers first for a clean slate. Replaces `--min-queue-age`/`--max-queue-age`, which removed queue entries without updating their tasks and left DAG runs waiting forever. |
| `--frozen-continuation-age <s>` | Mark a completed DAG task whose post-processing (successors, joins, fan-out dispatch, router choices) never finished this long after it completed as `continuation_failed`, so its run becomes resumable. This catches a worker killed mid-post-processing, which otherwise leaves the run reporting `running` with nothing in flight. Resume then redoes only the post-processing, without calling the function. Must exceed your slowest legitimate post-processing; 600 is a reasonable start. A worker that finishes after the Cleaner acted cannot undo the mark; the resume completes what is missing. |
| `--unclaimed-task-age <s>` | Put back in its queue any task stored `submitted` more than this long ago that is in no queue. That is a task a worker took off its queue and was killed before claiming: nothing else would ever run it, the stall check cannot see it (it never had a heartbeat), and in a DAG run it keeps the run in progress forever. Safe at any value: a task taken just before the scan is raced fairly, and either the worker's claim or the put-back applies, never both. A put-back of a live task only sends it to the back of its queue. 300 is a reasonable start. |
| `--sweep-in-progress-dag-runs` | With `--completed-task-age`, also delete DAG runs that still have tasks in flight. For developer environments, where abandoned runs (a worker killed mid-task, no heartbeat interval set) would otherwise be kept forever. A swept run's remaining joins and collectors never fire. Scheduled retries of the deleted tasks are removed from the scheduler too. |
| `--dlq-age <s>` | Remove dead letter queue entries older than this. |
| `--rate-limit-age <s>` | Prune rate-limit tracking entries older than this. |
| `--recover-orphaned-scheduled` | Re-enqueue scheduled tasks that are missing from the scheduler backend (e.g. after a Redis flush). |
| `--drop-stale-indexes` | Drop RediSearch indexes left behind by older schema versions (RedisJSON backends only; no-op otherwise). |

**Why `--drop-stale-indexes` belongs here and not in `jobbers_migrate`:** the expected order of operations for a RedisJSON schema bump is:

1. Bump the adapter's `SCHEMA_VERSION` and deploy the new code. `jobbers_migrate` (or each process's own startup check) creates the new-generation index without touching the old one.
2. The deploy rolls out. Old- and new-version processes briefly run side by side, each querying the index generation it was built for — both still exist, so neither sees an outage.
3. The rollout finishes; no process is reading the old-generation index anymore.
4. The Cleaner's next cron run (with `--drop-stale-indexes`) reclaims it.

Putting the drop in `jobbers_migrate` would collapse steps 1 and 4 into the same moment — the one point in this sequence where the old index is guaranteed to still be load-bearing. Keeping it in the Cleaner, on its own independent cron, naturally lands it after step 3 instead.

Recommended cron setup:

```cron
# Every 5 minutes: detect stalled tasks, frozen DAG continuations and tasks a worker
# took off a queue but never claimed
*/5 * * * * jobbers_cleaner --stale-time 300 --frozen-continuation-age 600 --unclaimed-task-age 300

# Nightly: prune old state
0 2 * * * jobbers_cleaner --completed-task-age 86400 --dlq-age 2592000 --rate-limit-age 604800
```

**Environment variables:** `REDIS_URL`, `SQL_PATH` (same as Manager).

---

### Scheduler

A long-running process that handles two scheduling concerns on each poll:

1. **Retry delays** — re-enqueues tasks that are waiting out a backoff delay when their `run_at` arrives.
2. **Cron DAGs** — fires recurring `CronDAGEntry` runs when their cron expression comes due; see [interacting-with-dags.md — Cron DAGs](interacting-with-dags.md#2-cron-dags).

Run exactly **one** Scheduler per Redis instance. A brief overlap of two instances (e.g. during a rolling restart) is tolerated for cron DAG dispatch when `CRON_DAG_SCHEDULER_BACKEND` is `redis` or `sql` — a short-TTL dispatch lock backed by that shared storage prevents both instances from submitting the same due run. This protection does **not** apply to `CRON_DAG_SCHEDULER_BACKEND=static`: its dispatch lock is private, in-process memory, so two static-backed Scheduler instances can both dispatch the same cron entry with no coordination at all. Do not run more than one Scheduler instance, even briefly, against the static cron backend.

```bash
SCHEDULER_POLL_INTERVAL=5.0 \
SCHEDULER_BATCH_SIZE=10 \
SCHEDULER_ROLE=default \
jobbers_scheduler
```

| Variable | Default | Description |
| --- | --- | --- |
| `SCHEDULER_POLL_INTERVAL` | `5.0` | Seconds between polls when no tasks are due. |
| `SCHEDULER_BATCH_SIZE` | `1` | Max tasks dispatched per poll iteration. |
| `SCHEDULER_ROLE` | `default` | Limits the scheduler to queues in this role. |
| `SCHEDULER_CONFIG_REFRESH_INTERVAL` | `3` | Minutes between queue configuration refreshes. |
| `REDIS_URL` | `redis://localhost:6379` | Redis connection URL |
| `SQL_PATH` | `sqlite+aiosqlite:///jobbers.db` | SQLAlchemy URL |

The Scheduler has no persistent state. It is safe to restart at any time — tasks whose `run_at` has passed while it was down will be dispatched on the next poll.

---

## Adapters

Jobbers has two independently configurable backend dimensions:

- **Task storage** (`TASK_BACKEND`): where task blobs, heartbeats, and the dead-letter queue live — `redis_json` (default, requires Redis Stack), `redis` (plain Redis), or `sql`. See [task-backend-feature-matrix.md](task-backend-feature-matrix.md).
- **Routing config** (`ROUTING_BACKEND`): where queue/role config is stored — `sql` (default), `redis`, `redis_json`, or `static` (read-only, file-based). See [routing-backend-feature-matrix.md](routing-backend-feature-matrix.md).

---

## Monitoring

### Admin UI

The frontend (port 3000 in dev, or the build served behind your web server) provides:

- **Tasks** — filterable list of active tasks with status, queue, and timing details.
- **Schedule** — tasks waiting in the retry delay queue, with their scheduled `run_at` time.
- **Dead Letter Queue** — failed tasks with full error history; supports bulk resubmission.
- **Queues** — create, update, and delete queue configs (concurrency and rate limits).
- **Roles** — assign queues to roles; workers refresh automatically when roles change.

All data is pulled from the Manager API at `http://localhost:8000`.

### API Reference

The Manager serves a full interactive API reference at `http://localhost:8000/docs` (Swagger UI). The machine-readable OpenAPI spec is available at `http://localhost:8000/openapi.json` and is also checked into the repo as `openapi.json` (source of truth for the frontend).

### API Endpoints for Monitoring

```bash
# Tasks currently running (with active heartbeat)
curl http://localhost:8000/active-tasks
curl "http://localhost:8000/active-tasks?queue=reports"

# All tasks by status
curl "http://localhost:8000/task-list?status=started&queue=reports"

# Tasks waiting on retry delay
curl http://localhost:8000/scheduled-tasks

# Dead letter queue
curl "http://localhost:8000/dead-letter-queue?task_name=generate_report&limit=25"

# Full failure history for a specific task
curl http://localhost:8000/dead-letter-queue/01JBKR2E5F3G4H5J6K7L8M9N0P/history
```

### OpenTelemetry Metrics

All four processes emit OTLP metrics automatically. No instrumentation code is required in task functions.

**Emitted by the Worker (task_processor):**

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `tasks_processed` | Counter | `queue`, `task`, `status` | Tasks completed (any terminal status) |
| `task_execution_time` | Histogram (ms) | `queue`, `task`, `status` | Time from `started_at` to `completed_at` |
| `task_end_to_end_latency` | Histogram (ms) | `queue`, `task`, `status` | Time from `submitted_at` to `completed_at` |
| `tasks_retried` | Counter | `queue`, `task`, `version` | Retry events |
| `tasks_dead_lettered` | Counter | `queue`, `task`, `version` | Tasks moved to DLQ on retry exhaustion (`fail_task`). Also incremented by the Cleaner when it moves a stalled task to the DLQ. |

**Emitted by the Worker (task_generator):**

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `time_in_queue` | Histogram (ms) | `queue`, `role`, `task` | Time from `submitted_at` to worker pickup |
| `tasks_selected` | Counter | `queue`, `role`, `task` | Tasks pulled from queues |
| `queue_config_refreshes` | Counter | `role` | Queue-list reloads triggered when a worker detects a `refresh_tag` change |
| `refresh_lag_ms` | Histogram (ms) | `role` | Lag between when the `refresh_tag` was bumped and when the worker picked up the change |

**Emitted by the Manager:**

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `cancellations_requested` | Counter | `queue`, `task` | Cancel signals sent |

**Useful derived signals:**

- `time_in_queue` rising → workers are undersized or queues need splitting
- `tasks_processed{status="dropped"}` > 0 → workers are running a stale task version
- `tasks_retried` high → upstream dependencies are flaky; tune `expected_exceptions` or back-pressure
- `refresh_lag_ms` high → workers are not picking up queue configuration changes promptly; check for long-running tasks blocking `queues()` calls or Redis pub/sub connectivity issues
- `queue_config_refreshes` absent on a worker that should have received a config change → the worker may be stalled or not subscribed to the refresh channel

### OpenTelemetry Setup

The Docker Compose stack includes an **OpenTelemetry Collector** (`otel-config.yaml`) that:

1. Receives OTLP signals from all jobbers processes on port 4317.
2. Receives Redis metrics via the `redis` receiver (scrapes `redis:6379` every 10 s).
3. Forwards everything to **OpenObserve** on port 5081.

OpenObserve is available at `http://localhost:5080` (default credentials: `root@example.com` / `Complexpass#123`).

To point jobbers at a different OTLP endpoint, set the `OTEL_EXPORTER_OTLP_*` environment variables on each process.
