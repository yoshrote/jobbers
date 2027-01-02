# Jobbers — Developer Guide

Jobbers is a lightweight distributed task execution framework (similar to Celery) focused on task tracking, retry policies, heartbeat monitoring, and dead letter queues.

## Directory Structure

```text
jobbers/
├── jobbers/                   # Python backend package
│   ├── runners/               # Entry points for each process
│   ├── adapters/              # Pluggable adapters: task storage, dead-letter, routing, task/cron schedulers
│   │   ├── _shared.py         # SharedTaskAdapterMixin + _SharedRedisTaskSubmitBase (used by redis/ and redis_json/)
│   │   ├── redis/             # Plain-Redis adapter implementations
│   │   │   ├── routing_backend.py    # RedisQueueConfigAdapter, RedisRoutingBackend
│   │   │   ├── task_state.py         # RedisTaskState
│   │   │   ├── task_submit.py        # RedisTaskSubmit
│   │   │   ├── dead_queue.py         # RedisDeadQueue
│   │   │   ├── task_scheduler.py     # RedisTaskScheduler
│   │   │   ├── cron_dag_scheduler.py # RedisCronDAGScheduler
│   │   │   ├── cancellation_bus.py   # RedisCancellationBus
│   │   │   └── routing_notifications.py # RedisRoutingNotifications
│   │   ├── redis_json/        # Redis Stack (RedisJSON + RediSearch) adapter implementations
│   │   │   ├── routing_backend.py    # RedisJSONQueueConfigAdapter, RedisJSONRoutingBackend
│   │   │   ├── task_state.py         # RedisJSONTaskState
│   │   │   ├── task_submit.py        # RedisJSONTaskSubmit
│   │   │   └── dead_queue.py         # RedisJSONDeadQueue
│   │   ├── sql/               # SQLAlchemy adapter implementations
│   │   │   ├── routing_backend.py    # SQLQueueConfigAdapter, SQLRoutingBackend
│   │   │   ├── task_state.py         # SQLTaskState (+ shared helpers imported by task_submit)
│   │   │   ├── task_submit.py        # SQLTaskSubmit
│   │   │   ├── dead_queue.py         # SQLDeadQueue
│   │   │   ├── task_scheduler.py     # SQLTaskScheduler
│   │   │   └── cron_dag_scheduler.py # SQLCronDAGScheduler
│   │   └── static/            # Read-only in-process adapters
│   │       ├── routing_backend.py    # StaticRoutingBackend
│   │       └── cron_dag_scheduler.py # StaticCronDAGScheduler
│   ├── apps/                  # Applications: JobbersApp, loader, settings, migrations + ledger, /apps routes
│   │   ├── app.py             # JobbersApp (deferred task registration, hooks, schema_version)
│   │   ├── loader.py          # --app / JOBBERS_APPS / JOBBERS_CONFIG resolution, AppRuntime, legacy task module
│   │   ├── settings.py        # AppSettings deploy tier (defaults <- config <- JOBBERS_APP_<APP>__<FIELD>)
│   │   ├── migrations.py      # SQLMigration, RedisMigration, ledgers, AppMigrator, migration checksums
│   │   ├── schema_check.py    # Startup schema check (strict | warn | off)
│   │   ├── environment.py     # AppMigrator wired to SQL_PATH / REDIS_URL
│   │   └── routes.py          # GET /apps, GET /apps/{name}
│   ├── contrib/               # Reference apps, loaded by name through `jobbers.apps` entry points
│   │   ├── email/             # `email.send` over SMTP (extra `jobbers[email]`: aiosmtplib)
│   │   └── csv/               # `csv.export`/`csv.import` of allowlisted tables (extra `jobbers[csv]`: fsspec): files.py (sandboxed FileStore), codecs.py (a column's cells), values.py (types and text per database), errors.py (what a failure means), tables.py (reads a table's definition), constraints.py (what its constraints allow), exporting.py, importing.py (reads and parses), writing.py (RowWriter), references.py (the order of rows that refer to each other), mapping.py (CsvMapping), example.py
│   ├── protocols.py           # Protocol definitions
│   ├── models/                # Pydantic models + enums
│   ├── utils/                 # OpenTelemetry, serialization, DI resolver, mermaid parser, dag_names (a DAG's task and router refs), dag_queues (fills a sample DAG's queues in)
│   ├── state_manager.py       # Central Redis/SQL state management
│   ├── unit_of_work.py        # UnitOfWork: stages a change's writes into the transaction or runs them after it
│   ├── cleaner.py             # Cleaner + CleanerOptions: the Cleaner process's checks and sweeps
│   ├── spawn_markers.py       # The markers each post-processing step passes to StateManager.spawn
│   ├── cancellation.py        # CancelRegistry: a worker's cancel handles, broadcast listener and stored-cancel poll
│   ├── task_processor.py      # Single-task execution lifecycle
│   ├── task_generator.py      # Async iterator: yields tasks from queues
│   ├── task_routes.py         # FastAPI route definitions
│   ├── registry.py            # @register_task() decorator + global task map
│   ├── validation.py          # Task parameter validation
│   └── db.py                  # Redis + SQL connection singletons
├── frontend/                  # React 19 + Vite 7 admin UI
│   └── src/
│       ├── api/client.js      # All API calls (no direct fetch in components)
│       ├── pages/             # One component per route
│       └── components/        # Reusable UI (StatusBadge, MigrationStatusBadge, TaskNameSelect)
├── tests/                     # pytest suite
│   ├── adapters/              # Adapter-specific tests
│   ├── models/                # Model unit tests
│   └── runners/               # Runner integration tests
├── docker-compose.yaml
└── openapi.json               # API contract (source of truth for frontend)
```

Plans and design records are in `.claude/plans/`, named `YYYY-MM-DD-<topic>.md` by the date the effort started (see [.claude/plans/README.md](.claude/plans/README.md) for which date to use).

## The Four Jobber Processes

| Process | Entry Point | Role |
| --------- | ------------- | ------ |
| **Manager** | `runners/manager_proc.py` | FastAPI web server (port 8000): task submission, status, cancellation, DLQ, queue/role CRUD |
| **Worker** | `runners/worker_proc.py` | Pulls tasks from Redis queues and executes them; handles retries, heartbeats, cancellation |
| **Cleaner** | `runners/cleaner_proc.py` | Maintenance: prunes stale Redis state, rate-limit entries, DLQ entries, detects stalled tasks |
| **Scheduler** | `runners/scheduler_proc.py` | Polls Redis sorted sets for due scheduled tasks and cron DAGs; promotes them back into queues |

All four run as separate processes (separate Docker containers in production). Each takes `--app NAME_OR_REF` (repeatable) and an optional legacy positional task module; see Applications below.

## Tech Stack

- **Python 3.11+**, FastAPI, asyncio, sqlalchemy[asyncio]
- **Redis** — task queues, task scheduler, dead letter queue, task state
- **SQLAlchemy** — queue/role config only when `ROUTING_BACKEND=sql`
- **Two interchangeable task state adapters:** `RedisJSONTaskState` (Redis JSON + RediSearch) and `RedisTaskState` (plain Redis + msgpack + sorted sets); each paired with a matching `RedisJSONTaskSubmit` / `RedisTaskSubmit`
- **Two interchangeable dead letter adapters:** `RedisJSONDeadQueue` (Redis JSON + RediSearch) and `RedisDeadQueue` (plain Redis + sorted sets)
- **Four interchangeable routing backends:** `sql`, `redis`, `redis_json`, `static` (see Routing Backends below)
- **React 19 + Vite 7 + React Router 6** (no TypeScript, plain CSS)
- **OpenTelemetry** (OTLP → OpenObserve)
- **uvloop** (optional, `pip install -e ".[uvloop]"`, POSIX-only) — Worker/Scheduler/Cleaner install it as the event loop policy if present (`jobbers/utils/asyncio_config.py`); the Manager gets it automatically via uvicorn's default `loop="auto"`. Silently falls back to the standard asyncio loop when not installed.

## Task Lifecycle

```mermaid
UNSUBMITTED → SUBMITTED → STARTED → COMPLETED → [DAG callbacks / fan-out children]
                                             → CONTINUATION_FAILED (post-processing raised, or never finished → Cleaner) → [DLQ if policy=SAVE]
                                               → resume → SUBMITTED → STARTED → COMPLETED (post-processing redone, function not called)
           → SCHEDULED (task.schedule() / POST /schedule-task) → re-queued by scheduler → SUBMITTED
                                  → [router node picks the next task, or none]
                                  → FAILED (no retries left) → [DLQ if policy=SAVE]
                                  → SCHEDULED (retry delay set) → re-queued by scheduler → SUBMITTED
                                  → UNSUBMITTED (immediate retry, no retry_delay) → SUBMITTED
                                  → CANCELLED (user request)
                                  → STALLED (heartbeat timeout or SIGTERM + STOP policy)
                                  → DROPPED (unknown task type)
```

Workers apply the `on_shutdown` policy on SIGTERM: `STOP` (→ STALLED), `RESUBMIT` (→ UNSUBMITTED, re-enqueued), `CONTINUE` (shield to completion).

### Continuation failures

`CONTINUATION_FAILED` is a task whose function succeeded but whose post-processing (`TaskProcessor.post_process`: fan-outs, routers, successors, joins, the scope close) raised. It is terminal and stuck, so it holds its run and arm like `FAILED`. The task stores `continuation_pending` and, for a fan-out the function returned, `pending_fanout` (a `StoredFanOut`); a resume or DLQ resubmit requeues it and the worker's `_redo_continuation` skips the function and reruns `post_process(redo=True)` on the stored results. Before giving up, the worker retries inline (`TaskProcessor._post_process_retrying`: `CONTINUATION_ATTEMPTS` attempts, waiting `CONTINUATION_RETRY_DELAYS` between them), every retry a redo, so a brief store error rarely needs a resume. Every step is safe to redo:

- **There is no redo mode.** A first attempt and a redo run the same `post_process`, and may run side by side: a first attempt the Cleaner marked a frozen continuation can still be running beside the resume's redo, so no attempt may assume it is the only writer, and no step may check "already done?" with a read outside the write it guards.
- **A guarded transaction reads its records in one round trip** however many there are (`read_many_for_watch`: `MGET` on Redis, `JSON.MGET` on RedisJSON; SQL `_read_many_in_batch`, `IN (...)` in chunks of 500 in id order), and SQL merges consecutive staged submits into one bulk insert (`SQLTransactionBatch.add_mergeable`, `ON CONFLICT` on SQLite and Postgres, per row elsewhere), still returning one result per op. So a fan-out's dispatch costs the same number of round trips for 5 arms as for 60 (`tests/adapters/test_scaling.py`).
- **Everything post-processing creates goes through `StateManager.spawn`**, one guarded transaction over `AtomicTaskStateProtocol.transact_on_records`, which reads the records and the run's cancel flag under one guard (Redis: WATCH the records and the run's `DAG_RUN_CANCELLING` key, rerunning the plan on a change; SQL: lock the present task rows `FOR UPDATE` in id order, then the run's `dag_runs` row, which holds the flag and is the anchor for records that do not exist yet, then read again each record that was absent, and create each such record with a plain insert, so a creator acting on a stale absent read hits the duplicate key and the plan reruns from a fresh read instead of overwriting: `SQLTransactionBatch.create_only`). Create-only per task: a record that is absent or `UNSUBMITTED` is fresh and created; any other is left alone and not re-registered in its scope (re-registering one that closed would hold its scope open forever). Its companions are staged with the records: scope registration of the fresh tasks and the registrant's mark (`stage_register_scope_tasks`), and, only when something is fresh, `fan_ins` (a run's roots' joins, a router branch's, a fan-out's arm joins) and `extra` (a fan-out's pre-saved collector and `init_fanout`). A task given in a stuck status (a router placeholder) is recorded as it is, with its DLQ entry; one spawned into a run the guarded read finds cancelling is recorded `CANCELLED`. Callers never stage into the task state themselves.
- **Markers make a step all-or-nothing.** If any of `spawn`'s `markers` has a record, nothing is written. Every step's markers come from `jobbers/spawn_markers.py`, which states the rule once (`tests/test_transitions.py` fails on a `markers=` built at a call site): a fan-out's are its collector's id, so its collector's record is proof the whole dispatch happened, plus a per-item router's id (a placeholder there means the fan-out was abandoned), except when that placeholder is the `jobbers__rerun_router` task re-driving it; a router choice's is the router's id, so a router a placeholder stands for is left to it; a router placeholder's are the router's candidates, and a per-item placeholder's the fan-out's collector, so no placeholder is written beside work another attempt already started. A router failure's metric and log are emitted only when its placeholder is written.
- A `-1` from `fan_in_complete` or from closing in a scope may be this task's own report from another attempt, so it always asks `get_fan_in_remaining` / `get_scope_fanout` whether the join or collector is due, and submits it create-only if so.
- A retry does not clear the scope mark of a task whose continuation is pending (`continuation_pending`, whatever its stuck status: `CONTINUATION_FAILED`, or `STALLED` from a redo the Cleaner or a shutdown stopped): its registrant mark must survive, because what it registered stays registered, and a redo that skips a done step (an already-dispatched nested fan-out) does not mark it again.

**Frozen continuations.** A worker killed (SIGTERM, OOM, a lost host) while a completed DAG task's post-processing runs leaves the task stored `COMPLETED` and pending in its run, with nothing in flight to notice. So the worker writes `continuation_pending=True` (and `pending_fanout`) with the `COMPLETED` save itself, and `finalize_dag_run_task` clears both in the transaction that records the outcome and closes the task out of the run. That close is a compare-and-set on `COMPLETED` (`atomic_save_if_status_results`), so a worker that finishes after the Cleaner acted cannot close a task now stored `CONTINUATION_FAILED`; it logs and counts `tasks_completed_after_stale` instead, and a resume redoes only what is missing. The Cleaner's `--frozen-continuation-age` (`Cleaner._mark_frozen_continuations`, over `TaskStateProtocol.get_frozen_continuations`) marks a task still flagged that long after `completed_at` as `CONTINUATION_FAILED` through `_save_failure` with `require=` the flag, so a worker whose close lands between the Cleaner's read and its write wins. The threshold is the framework's, not the task's `max_heartbeat_interval`: it must exceed the slowest legitimate post-processing (a large fan-out dispatch). A task outside a DAG run is never flagged: nothing waits on its post-processing. The check reads only flagged tasks, never the retained history: SQL through `idx_tasks_continuation_pending` (`continuation_pending, status, completed_at`), Redis and RedisJSON through `CONTINUATION_PENDING_IDX` (`_shared.py`), a zset of flagged ids scored by `completed_at` that `stage_save` maintains (the only record write that sets or clears the flag; the submit scripts only create unflagged tasks). The reader rechecks each record and drops a member whose record is gone or no longer flagged, which is safe because a cleared flag is never set again.

A task whose result is discarded because the Cleaner already marked it `STALLED` (`handle_success`'s compare-and-set from `STARTED` fails) runs no post-processing and is not closed out of its run: the stored `STALLED` stands, and the stall was already recorded against the run.

## Router Registration

A **router** is a registered pure function that picks which task handles a payload at runtime. It appears in a mermaid DAG as a rhombus node whose outgoing `-->` edges are its candidates.

```python
from jobbers.registry import register_router
from jobbers.models.router import RouteTo

@register_router(name="route_by_tier", version=1)
def route_by_tier(results: dict, *, threshold: int = 100) -> str | RouteTo | None:
    return RouteTo("fulfil_order", queue="priority" if results["vip"] else "standard")
```

Routers must be plain `def` (enforced at registration) — they run inline on the worker's event loop during callback handling, so they must be fast, pure and do no I/O. `RouteTo` is a *selector* over the router's declared candidates (matching on name, plus optional `queue`/`version`), not a free-form destination; it must match exactly one. Returning `None` ends that path. Routers are loaded by the same `task_module` import that loads tasks. Registry: `_router_function_map`, `get_router_config()`, `get_routers()`; `reset_registry()` clears tasks and routers, then re-seeds system tasks. A router failure becomes a placeholder task rather than an escaping exception -- see Router Failure Handling.

Serialised as `RouterCallback` (simple mode, `parent --> R`) or `DynamicFanOutCallback.arm_router` (per-item mode, `parent ==> R`), both in `jobbers/models/dag.py`. Driven by `TaskProcessor._handle_router` / `_handle_declarative_fanout`. See [docs/mermaid-dag-spec.md](docs/mermaid-dag-spec.md#router-nodes).

Three router types in `jobbers/models/router.py` and `models/dag.py` keep the closed sets closed — each value is a function argument, a metric tag **and** a stored field, so a loose string could drift between the three:

- `RouterMode` (StrEnum: `SIMPLE`/`PER_ITEM`) — which routing shape a selection belongs to. Fixed by the incoming diagram edge, not the router function.
- `RouterFailureReason` (StrEnum) — the `reason` on each `RouterError` subclass; also the `router_failures` tag values.
- `RouterPlaceholderParams` — the `jobbers__rerun_router` placeholder's stored `parameters`, as a validated model rather than a bare dict. Its field names are a wire contract across a storage round trip, and every field is required: no placeholder predates any of them. A validator enforces that `fanout_callback` is present exactly when `mode is PER_ITEM`.

`ROUTER_TARGET_NONE` (`"<none>"`) is the `router_decisions` target tag for a router that declined.

## Task Registration

`Task.attach_config()` is the one way a `TaskConfig` gets onto a task (validation at submit, and the worker at the start of every attempt). It also copies `max_heartbeat_interval` and `dead_letter_policy` onto the stored task, because the Cleaner, which never imports the task module, reads them from there for stall detection. Don't assign `task.task_config` directly.

```python
from jobbers.registry import register_task
from jobbers.models.task_config import BackoffStrategy, DeadLetterPolicy

@register_task(
    name="my_task",
    version=1,
    max_retries=5,
    retry_delay=10,
    backoff_strategy=BackoffStrategy.EXPONENTIAL,
    dead_letter_policy=DeadLetterPolicy.SAVE,
    max_heartbeat_interval=dt.timedelta(minutes=5),
)
async def my_task(**kwargs):
    task.heartbeat()  # call periodically for long-running tasks
    return {"result": "value"}
```

## Queues

**A queue is named directly, and there is no resolution step.** A DAG edge's `|queue|` label (the queue of the node it points into; a root is labelled from a `start((start))` marker), `submit(queue=...)` and a router's choice all name the queue the task runs on; `Task.queue` holds it, frozen at first submit, and retries and scheduler dispatch reuse it. The queue must already exist — `validate_task` rejects an unknown name rather than falling back to anything.

There is deliberately no logical-destination layer above the queue. The indirection that used to exist (`RoutingConfig`/`RoutingRule` mapping `(task_name, task_version, lane) -> queue(s)`) was removed: its one capability was repointing a name at a different queue at runtime, which cost a precedence chain, a cache, a CRUD surface and three adapter implementations. Work is redirected instead by changing role membership, and spread across queues by a router node. See [.claude/plans/2026-09-29-dag-routing-and-queues.md](.claude/plans/2026-09-29-dag-routing-and-queues.md) for the reasoning and what it gave up.

Queue names must match the identifier rule described under Queue & Role System, so that any queue can be named from a mermaid label. Operational procedures for changing queue config on a running system — draining, retiring, replacing a queue, and what to check before deleting one — are in [docs/queue-operations.md](docs/queue-operations.md).

## Applications

An app (`jobbers.apps.JobbersApp`) packages task and router functions for DAG authors, with `AppSettings`, migrations for its own state and lifecycle hooks; see [docs/applications.md](docs/applications.md).

- `@app.task` and `@app.router` only *record*; `app.install()` (called by the loader) registers them as `<app>.<name>`, checking every task and router for a collision before registering any. `registry.reset_registry()` also clears installed apps.
- `jobbers.apps.loader.load_apps(process, cli_apps, task_module)` resolves apps (`--app` > `JOBBERS_APPS` > `JOBBERS_CONFIG`; entry points in group `jobbers.apps` or `module:attr`), checks `requires_jobbers`/`requires_apps`, builds settings, installs in dependency order, and stores the process-wide `AppRuntime` (`get_current_runtime()`). It fails closed (`check_deployment`): a worker given no app and no task module refuses to start, and so does an app whose `migration_engine` setting is unset. `runtime.startup()` runs the schema check and then startup hooks; runners call it via `main_with_apps()` (Worker/Scheduler), the FastAPI lifespan (Manager) or around the clean pass (Cleaner). A hook with no `processes=` runs in those four only (`RUNTIME_PROCESSES`); one that names `migrate` runs in `jobbers_migrate` before the migrations apply. `tests/conftest.py` resets the runtime between tests.
- Migration ledgers live in the store each migration targets (`jobbers_app_migrations` table / `jobbers:app_migrations:{app}` hash). `AppMigrator.status()` never raises for ledger errors (status `unknown`); `apply()` is locked and idempotent; the SQL ledger table is created once, under a lock over every app, before any per-app lock is taken. A migration's checksum is its source plus the data its function captures (`checksum_material_of`: a `Table` as its DDL, so `create_table`/`drop_table` changes are detected). `jobbers_migrate --status` is a deploy gate with the strict schema check's rule: exit 1 when an app is pending or its ledger unreadable, 0 when up to date or ahead. A migration's `when` names a bool setting; `JobbersApp.migrations` leaves it out while that is off. A migration targets `sql` or `redis` only: an app defines no queues, roles or routing; queues belong to the deployment, and whoever submits a task names its queue.
- `GET /apps/{name}` redacts secret and `deploy_only` settings and the `migration_engine` URL (`JobbersApp.describe_settings`). App, task and router names are checked against the reserved `jobbers__` prefix by one function, `registry.check_not_reserved`.
- **Sample DAGs** (`JobbersApp(sample_dags={name: mermaid | SampleDag})`) are shown by `GET /apps/{name}` and the Apps page, never submitted. Each must parse when the app is declared, with any label containing `@` or parentheses in double quotes (mermaid can't draw it otherwise: `undrawable_nodes`), and install refuses one naming a task or router that is not the app's own or a `requires_apps` app's, before registering anything. That check and `/submit-dag`'s share one walk, `jobbers.utils.dag_names.dag_names`. A sample is a template for its queues: `SampleDag(queues={name: SampleQueue(purpose, ...suggested config)})` describes them (advice; nothing is created), a parameter refers to one as `$name`, and `jobbers/utils/dag_queues.py` replaces the edge labels and `$name` values together (`POST /apps/{name}/sample-dags/{sample}/fill`), reading the text with the mermaid parser's own patterns and re-parsing the result. `GET /apps/{name}` returns the diagram already filled with the sample's own names, so no caller sees a `$name`. Whether a queue exists is checked only at submit.
- **Reference apps** live in `jobbers/contrib/<app>/`, registered as `jobbers.apps` entry points in `pyproject.toml` with an extra for their dependencies, so they load by name like a third-party app. `email` (`docs/email-app.md`) is the first; its tests (`tests/contrib/`) run against an in-process `aiosmtpd` server, given fixed hostnames because looking up this host's FQDN costs most of a second per connection on Windows. `csv` (`docs/csv-app.md`) writes through `FileStore`/`PendingFile` (`contrib/csv/files.py`): never close or drop an fsspec upload to abandon it, because closing publishes it and garbage collection closes it; `PendingFile.abort` marks it closed and discards it. `storage_url` takes only the protocols whose replace behaviour was checked; check a new one's source before adding it. On SQLite no transaction may be open while the export waits for storage, since that locks out every other writer to what is by default Jobbers' own file. `errors.py` alone decides what a failure means, by SQLSTATE where there is one (asyncpg errors can arrive unwrapped): retry it (`is_transient`), reject the row (`is_row_fault`, only for errors that blame the data), or stop. `importing.py` holds the run itself (`ImportRun`, over an `ImportRequest`, with a `Rejects`) and `exporting.py` the export, and the tasks only start them; both tasks undo what is unfinished through `files.cleaning_up`. `codecs.py` has one `Codec` per column, a subclass per kind of column rather than branches on its type, used by export, import and filters alike, so what one writes the other reads; PostgreSQL types that are not basic go through the server's own text (`TextCodec`), and a type with no codec is refused, as is a SQLite column of a type name SQLAlchemy doesn't know (`UUID`, `STRING`: SQLite may turn its text into a number) and a PostgreSQL type whose cast cuts text (`"char"`, `name`). On SQLite, `_note_sqlite_types` puts right what SQLAlchemy reads into a declared type (`DATETIME(6)` is no time zone), and a codec reads a column whose SQLAlchemy type would hide an odd value as it is stored (`Codec._as_stored`). A `JSON` column is text to the app (`JsonCodec`): never parse a document there, since a parser changes its numbers without a trace; a `CsvMapping` model does, with a `Json` field or a serializer, and `RowParser` takes that column from `model_dump(round_trip=True)`. SQLite stores a document that is only a number as a number, so one it would write another way is refused (`sqlite_text`). Cells, filters and `CsvMapping` values all go in through `Codec.convert`, which holds every check that a value is stored as it is; don't add a second way in. On PostgreSQL every value is bound as text and cast to the column's base type without its length (`PG_TYPE`, a domain's base type for a domain), and dates are read as `to_json` text: asyncpg turns `infinity` and 9999-12-31 into each other, and a cast to the column's own type rounds or cuts a value without an error. `RowWriter` makes the table's deferrable constraints immediate at the end of each savepoint, so that they blame a row, except foreign keys from the table to itself while a later row may still satisfy them (`RowWriter.write`, which then writes each row after those it refers to, in the order `references.py` works out; to the commit in a one-transaction import). Its insert is `inline()`, or SQLAlchemy adds a `RETURNING` of the key to a single row. A codec's `for_model` refuses a cell that a model would misread without a trace. `PendingFile` refuses every step after a failed one: what a failed write left is unknown. Never convert a value by its Python type outside it. `constraints.py` checks a table before anything is written (`check_no_side_effects`: neither a `replace` nor an `upsert` may change another table through a foreign key, and neither works on a view, which hides them; `check_upsertable`). `_running` heartbeats on a timer, not per batch. A one-transaction import there reads the whole file first, and holds its rejected rows until the transaction ends. `csv.import` needs the table in `writable_tables` too, and never reruns an `insert` by itself once it may have written rows, whatever the error (the worker retries a `TimeoutError` despite `expected_exceptions`) (`InterruptedImportError`, `on_shutdown=STOP`).
- The admin UI's Apps page (`/apps`, `/apps/:name`) is read-only: settings come from the deploy tier. A sample DAG's "Open in Submit DAG" passes the filled-in diagram as router state, which `SubmitDAG` reads; "Create it" beside a missing queue passes the suggested config to `Queues` the same way.
- Tests for apps live in `tests/apps/` and use the real Redis fixture, like the rest of the suite; `tests/test_docs_applications.py` runs the minimal example from `docs/applications.md`, so keep it runnable.

## Queue & Role System

- **Queues**: named buckets with per-queue concurrency limit and optional rate limiting. Storage backend depends on `ROUTING_BACKEND`. Queue names must match `^[a-zA-Z_][a-zA-Z0-9_]*$` (`QUEUE_NAME_PATTERN` in `jobbers/models/queue_config.py`) so a queue is nameable from a mermaid label — **no hyphens**; use underscores. Enforced by a `QueueConfig.name` validator and by the `PUT /queues/{queue_name}` path pattern.
- **Roles**: named sets of queues assigned to workers. Workers consume all queues in their role. Every role, `default` included, is read from the routing backend (there used to be a hardcoded `{"default"}` for role `default`, which made edits to that role do nothing).
- **The `default` queue and role** (`DEFAULT_QUEUE`/`DEFAULT_ROLE` in `constants.py`, fixed names, not settings) are created by `StateManager.ensure_default_queue` at Manager and Worker startup when missing, with create-if-absent writes that never overwrite an edit. A deleted one comes back on the next start. The static backend is read-only and its config file decides.
- **Pop order**: a worker tries its queues by `QueueConfig.priority`, highest first, skipping paused and full queues; equal priorities rotate one place per fetch (`SubmissionRateLimiter.concurrency_limits`). `TaskSubmitProtocol.get_next_task` takes that ordered list and must honour it: Redis passes it as `BZPOPMIN`'s key order, SQL orders by list position before `submitted_at`. Priority is strict, so a busy high queue starves lower ones in the same role. Storage backend depends on `ROUTING_BACKEND`.
- **A fetch waits at most the worker's poll interval** (`--poll-interval`, default `DEFAULT_POLL_INTERVAL` = 1s in `constants.py`, passed as `TaskGenerator(poll_interval=...)`): the timeout of Redis's `BZPOPMIN`, and on SQL, which has no blocking pop, the sleep after an empty poll; `StateManager.get_next_task` also sleeps it when no queue can be taken from. Then the generator re-reads its queues, so a pause, a role change or freed capacity reaches an idle worker within one interval. Never pass `BZPOPMIN` a timeout of 0 (forever): the pop list is a snapshot, and an unbounded wait once let an idle worker take a task from a queue paused while it waited. `get_next_task`'s `pop_timeout=0` means one non-blocking try on every backend.
- Workers detect role/queue *membership* changes via a `refresh_tag` stored per-role by the routing backend. `TaskGenerator.queues()` polls on every iteration; it also subscribes to the Redis pub/sub channel `queue-config-refresh:{role}` for immediate notification when a tag changes.
- Cached queue-config documents are invalidated through a single Redis key, `config:version`, bumped by every queue-config write. Each process calls `StateManager.refresh_config_if_stale()` and drops its cache when the version moved. The call is throttled to `CONFIG_POLL_INTERVAL` seconds and sits on the paths that read config — `submit_task`, `validate_task`, `GET /queues/{name}/config` — plus an unthrottled call per `TaskGenerator` iteration. Without it a write only invalidated the cache of the process that served it. The sharp case: `get_queue_config` caches negative lookups, so a process that probed a queue name before the queue existed would reject every submission to it until restart.
- `bump_config_version` writes the key **first**, then clears the whole local cache, then adopts the ULID it wrote. Checking for staleness before the write (as it once did) left a window in which another replica's `SET` landed between the check and ours — after which this process held its own newer ULID, matched the key on every later poll, and never noticed the other change. For the same reason `delete_queue` invalidates *after* the delete: a read racing in before the row disappeared would otherwise re-cache a doomed queue permanently.
- The refresh tag is bumped automatically on `POST /queues/{role}` (set queues), `PUT /roles/{role_name}` (update role), `POST /roles` (create role), `PUT /queues/{queue_name}` (update queue config), and `DELETE /queues/{queue_name}` (delete queue). It can also be triggered manually via `POST /roles/{role_name}/refresh`.
- `POST /queues/{role}`, `PUT /roles/{role_name}`, and `POST /roles` validate that all requested queue names exist before saving; unknown queues return 400.
- **A DAG's queues must all exist.** `StateManager.check_dag_queues` walks the whole spec (`collect_queues` in `models/dag.py`: router candidates, arm roots, per-item router candidates, collectors) and raises `UnknownQueueError` (400) before anything is written. `submit_dag` calls it, as do `POST`/`PUT /cron-dags`; cron dispatch calls it again and skips (and reschedules) a run whose queue was deleted since.
- **Saving a queue no role holds** returns a `warning` (`StateManager.unpolled_queue_warning`); it is not refused.
- **`DELETE /queues/{name}` returns 409** while `queue_work_remaining` finds queued (`SUBMITTED`), running (a heartbeat entry) or scheduled tasks; `?force=true` overrides. `TaskSchedulerProtocol.scheduled_queues` lists queues with scheduled work without going through `get_all_queues`, which is what lets the Cleaner's `--report-stranded-scheduled` find a deleted queue's leftovers.
- **Rate limits are all-or-none.** `QueueConfig` rejects a config with only some of `rate_numerator`/`rate_denominator`/`rate_period`; ask `QueueConfig.is_rate_limited()` instead of testing the fields.
- **Strict on write, lenient on read.** The name and rate rules apply where a config is written. Adapters load stored configs, and the static backend its config file, through `QueueConfig.from_stored`, which reads one that predates a rule (a hyphenated name, a zero or partial rate limit, a negative `max_concurrent`) as it was meant, with a warning naming the queue, instead of failing every worker whose role holds it.

## OpenTelemetry Metrics

All metrics use the OTLP exporter (configured in `jobbers/utils/otel.py`) and are visible in OpenObserve.

| Metric | Type | Unit | Source | Description |
| ------ | ---- | ---- | ------ | ----------- |
| `hit_counter` | UpDownCounter | — | `task_routes.py` | Active in-flight HTTP requests (increments on entry, decrements on exit) |
| `cancellations_requested` | Counter | `1` | `task_routes.py` | Task cancellation requests (tagged with `queue`, `task`) |
| `continuation_retries` | Counter | `1` | `task_processor.py` | Inline retries of a completed task's post-processing before it is marked `CONTINUATION_FAILED` (tagged with `queue`, `task`) |
| `unclaimed_tasks_requeued` | Counter | `1` | `cleaner.py` | Tasks the Cleaner put back in their queue because they were stored `SUBMITTED` in no queue: popped by a worker that died before claiming them (`--unclaimed-task-age`; tagged with `queue`, `task`) |
| `frozen_continuations_marked` | Counter | `1` | `cleaner.py` | Completed DAG tasks the Cleaner marked `CONTINUATION_FAILED` because their post-processing never finished (`--frozen-continuation-age`; tagged with `queue`, `task`) |
| `saga_writes_redone` | Counter | `1` | `cleaner.py` | Scheduler or DLQ adds the Cleaner redid because they never finished after the task-state commit they follow (`--saga-write-age`; tagged with `kind` as `scheduler_add`/`dlq_add`, `queue`, `task`). Only a store on another datastore than the task state can produce one |
| `stored_cancels_found` | Counter | `1` | `cancellation.py` | Cancels a worker found on its cancel poll rather than through the pub/sub broadcast: a task's stored request, or its DAG run's cancel flag (`--cancel-poll-interval`) |
| `tasks_claim_lost` | Counter | `1` | `task_processor.py` | Popped tasks a worker dropped unrun because they were no longer stored `SUBMITTED`, almost always a cancel that won the race against the pickup (tagged with `queue`, `task`) |
| `time_in_queue` | Histogram | `ms` | `task_generator.py` | Time a task spent waiting in the queue before being picked up (tagged with `queue`, `role`, `task`) |
| `tasks_selected` | Counter | `1` | `task_generator.py` | Tasks pulled from a queue by a worker (tagged with `queue`, `role`, `task`) |
| `queue_config_refreshes` | Counter | `1` | `task_generator.py` | Queue-list refreshes triggered on a worker (tagged with `role`); fires each time a worker reloads its queue assignment due to a `refresh_tag` change |
| `refresh_lag_ms` | Histogram | `ms` | `task_generator.py` | Lag between when the `refresh_tag` was bumped (ULID timestamp) and when the worker picked up the change (tagged with `role`) |
| `config_refreshes` | Counter | `1` | `state_manager.py` | Times a process dropped its cached queue/routing config because `config:version` moved |
| `router_decisions` | Counter | `1` | `task_processor.py` | Router selections (tagged with `router`, `target` as `name:queue` or `<none>`, `mode` as `simple`/`per_item`) |
| `router_failures` | Counter | `1` | `task_processor.py` | Router failures (tagged with `router`, `reason` as `unregistered`/`raised`/`no_candidate`/`ambiguous`/`invalid_return`, and `mode` as `simple`/`per_item`). Every one is a halt; deliberately not folded into `post_process_failures` |

## System Tasks

Tasks jobbers registers itself live under the reserved `jobbers__` prefix (`SYSTEM_TASK_PREFIX` in `jobbers/constants.py`), defined in `jobbers/system_tasks.py` and registered by `register_system_tasks()`. `register_task` rejects a user task that claims the prefix, and `get_tasks()` hides them from the default listing (`get_tasks(include_system=True)` to see them) so they never appear in an API task list or a UI dropdown.

Registration happens eagerly in two places: `load_apps` (`jobbers/apps/loader.py`), which every runner calls, and the end of `registry.reset_registry()` — which is named *reset*, not *clear*, precisely because the baseline it restores is not empty.

| Task | Role |
| --- | --- |
| `jobbers__rerun_router` | Stands in for a router node whose selection failed. On resume, re-runs the router against the parent's stored results (`mode=simple`) or re-drives the whole abandoned fan-out (`mode=per_item`). See Router Failure Handling below. |

## Router Failure Handling

A `RouterError` no longer escapes `post_process`. It becomes a **placeholder task** carrying the *router node's own pre-assigned id*, which is what lets the rhombus in a rendered diagram show the routing's state with no extra mapping, makes a repeat failure an overwrite rather than a duplicate, and puts the router node in the DAG run's task index so `can_resume_dag_run` can see it.

A router failure always **halts**: the placeholder is `FAILED`, lands in the DLQ, and the run is resumable with `POST /dags/{dag_run_id}/resume`, which re-runs only the routing against the parent's stored results. Inside a fan-out arm it is registered pending in the arm's scope, which holds the arm (and its collector) until the resume. There is no declared fallback: a router that wants one returns its fallback candidate itself. A placeholder that later completes (a successful resume) leaves the rhombus router-purple, like any router that resolved.

**Per-item (`==>`) routers are all-or-nothing.** The first unroutable item abandons the whole fan-out — no arm, no collector, no fan-in set initialised — and leaves a `FAILED` placeholder (`_handle_per_item_router_failure`) carrying the `DynamicFanOutCallback` itself, so a resume re-drives the entire fan-out with freshly minted arm ids (the collector keeps its spec id, unused by the abandoned attempt). Nothing having been submitted is precisely what makes that safe. A `jobbers__rerun_router` task is **safe to run again** (a SIGTERM can stop it after it acted, leaving it `STALLED` for another resume): a simple rerun's choice is created only if it has no record (`spawn`), and a per-item rerun does nothing if the fan-out's collector already has a record. A second routing failure during the re-drive **raises** (`raise_router_errors=True`): the rerun task fails and stays resumable. Writing a fresh placeholder instead would put a FAILED record under the running task's own id, which the worker then overwrites as COMPLETED.

**A router never touches its parent's joins.** A parent's `FanInCallback`s are discharged when the parent completes, whatever its routers do: the choice and the placeholder are just more work in the parent's scope. (There used to be a hand-off of the parent's obligation to the placeholder or a fallback node, which made a join's dependencies depend on whether a router failed, and needed "exactly one claimant" bookkeeping once two successors could take it.)

`parse_mermaid_dag` treats each fan-out arm (everything between `==>` and its `--o`) as its own **scope** (`_Arm` in `mermaid_dag.py`). Boundary rules are checked once against scopes: no `-->` edge may cross an arm boundary, and every `--o` from an arm reaches the same collector. A `-->` router inside an arm and work beside or after a nested fan-out are legal, because the runtime tracks arms as scopes too (Fan-out Arm Scopes below). Fan-out and router callbacks *snapshot* what they carry with `to_spec()`, so they are attached **bottom-up** (`_finish`, a memoised post-order walk): a node's callbacks only after everything downstream of it is finished. Do not reintroduce an ordering rule for this; an earlier series of ordering rules each missed a case. An edge that would not reach the spec is a parse error rather than silently dropped, and so is any arrow the parser does not understand (`_reject_unknown_edges`), `-.->` included. At runtime, `_spec_to_dag_node` must reattach `RouterCallback`s as well as `DynamicFanOutCallback`s. See "Parser lessons" in [.claude/plans/2026-09-29-dag-routing-and-queues.md](.claude/plans/2026-09-29-dag-routing-and-queues.md).

`_dag_run_uses_fan_in` asks the run's tasks for *evidence* that tracking was created -- a `FanInCallback` (an explicit join) or a `scope_id` (a task inside a dispatched fan-out arm) -- never a bare `DynamicFanOutCallback`: a dispatcher that is still stuck, or a per-item fan-out abandoned for a placeholder, recorded nothing, so missing tracking there means "never created", not "expired", and the run stays resumable. (`EXISTS` cannot tell those apart, which is why the question is asked of the tasks.)

## Fan-out Arm Scopes

Each fan-out **arm instance** is a scope: `Task.scope_id`, minted per arm when a fan-out dispatches and inherited by everything the arm spawns (`_build_callback_task`), exactly like `dag_run_id`. A scope closes when no task in it is pending; a fan-out completes when all its instances have closed, and *that* submits the collector. The collector waits on instances, never on task ids, so it needs no wiring to the arms and whatever an arm does at runtime -- route, fan out again -- it waits for all of it. Design and reasoning: [.claude/plans/2026-09-29-dag-execution-and-failure.md](.claude/plans/2026-09-29-dag-execution-and-failure.md) ("Arm-instance scopes").

- **Registration with submission.** Everything spawned inside an arm goes through `StateManager.spawn` (`submit_in_scope` is a thin name for it), which registers it pending in its scope in the same transaction that submits it, and with a separate queue before the queue entry exists. Registering after would let a fast successor close (`-1`, not a member) before it was registered, leaving a pending entry nothing removes. The *registrant* (the task that spawned it) is marked, so its own close does not record it as a terminal.
- **The close runs at the end of `post_process`, not in `finalize_dag_run_task`.** Closing the last open instance submits the collector, and the collector must be pending in the *run* before the arm's last task closes out of it -- otherwise the run could hit zero pending and be marked complete and swept with the collector still to come.
- **Terminals** are the collector's parents: a task that closed without registering a successor in its scope and does not feed an explicit join. `reopen_scope_task`, called by `resume_dag_run`, clears a retried task's registrant mark from its failed attempt. A `jobbers__rerun_router` task whose router declined reports the router's parent as the terminal only if `RouterPlaceholderParams.parent_is_terminal_on_decline` is set: the parent spawned nothing else in its scope (no chain successor, fan-out or other router's choice) and feeds no join, so an inline decline would have made it the terminal. The flag is recorded at halt time because registering the placeholder marks the parent either way; `TaskProcessor._run_routers` writes a parent's placeholders only after all its routers have run, so the flag can see the others' choices. Order is item order, then id order within an instance (`get_fanout_terminals`).
- **Nested fan-outs.** The inner fan-out's collector is registered pending in the dispatcher's scope (`FanoutInit.parent_scope_id`), which is what holds the outer arm open until it has run. There is no hand-off of obligations: `delegate_fan_in` and `propagate_fan_in` are gone.
- **The fan-out's id is its collector's id.** The collector keeps its spec id (only arms get fresh ids): `submit_dag` initialises any join downstream of a collector with that id.
- **Stuck tasks never close** out of their scope, as out of the run: an arm with a failed task holds its collector until the run is resumed. That is what keeps runs resumable; see "When an arm fails" in `docs/dag-composition.md`.
- **The top level of a run has no scope** (`scope_id=None`): the run's own pending set tracks it, and no scope operation is called for it.
- **Storage.** Redis and RedisJSON share their scripts (`_shared.py`): each backend supplies only its record and run-meta shape (`_lua_store_blob`, `_lua_seed_run_meta`, `_WRITE_RUN_COUNTS_LUA`, `_COMPLETE_RUN_LUA`, `_stage_seed_run_meta`), and `RedisTaskSubmit`/`RedisJSONTaskSubmit` are thin subclasses of `_SharedRedisTaskSubmitBase`. Redis: six flat per-run keys (`DAG_RUN_SCOPE_*`, `DAG_RUN_FANOUTS` in `_shared.py`) and two Lua scripts (register, close-and-cascade); a reopen is a plain `SREM`. SQL: `dag_fanouts`, `dag_scopes`, `dag_scope_members`, `dag_scope_terminals`, with the scope row locked `FOR UPDATE` as the close mutex. They are part of the `task_state` table group (see SQL Schema below).
- **Lifetime: no TTL by default; the Cleaner owns it.** Fan-in and scope tracking live exactly as long as the run's index: `clean_dag_runs` (`--completed-task-age`) deletes them with it, together with every member task's record (on Redis the members are the pending and closed sets plus every fan-out's collector, read from `DAG_RUN_FANOUTS`, since a collector saved at dispatch joins the run's sets only when submitted), and only once the run's last task finished before the cutoff (so the resume window starts at the failure). `clean_terminal_tasks` skips DAG tasks for that reason: a parent's results must outlive the joins that read them. It skips any run with a pending task still active (`dag_run_in_progress` in `models/dag.py`, over the pending tasks' statuses, never the run's stored status) so in-flight tracking is never swept, and decides that under the delete's own guard (Redis WATCHes the run's sets and member records and decides again, SQL locks the runs' task rows before reading them), so a resume landing between the check and the delete keeps the run; stuck tasks, a still-`UNSUBMITTED` pre-saved collector and pending ids with no blob don't count. The Cleaner's `--sweep-in-progress-dag-runs` (developer environments) skips the check. SQL's `task_fan_in`/`fan_in_anchors` carry `dag_run_id` for that delete. `fan_in_ttl` is an opt-in bound (default `None`); on Redis, "no expiry" is written as an effectively infinite TTL (`_NO_EXPIRY_SECONDS`) rather than a persistent key, so the NX/GT extend-only rule also covers runs mixing set and unset ttls (EXPIRE NX on a persistent key would shrink it). A resume calls `refresh_dag_run_fan_in_ttl(ttl=None)`, lifting any bound.
- **One entry point.** Every scope write goes through `StateManager`: registration and fan-out records with what they spawn (`spawn`, `dispatch_fanout`), the reopen with a retry's status change (`_retry_stuck_dag_tasks`, staging `stage_reopen_scope_task`), and `close_scope_task`; `get_fanout_terminals` reads. There is no tracking version: no deployment holds data from an older scheme.
- **An edge from a dispatcher means "after the dispatcher"**, like any other edge. `B --> J` beside `B ==> X` runs J as soon as B completes, alongside the fan-out; to wait for the fan-out, start the edge at the collector.

A task that is terminal before it exists (a router placeholder, a task spawned into a cancelling run) is written by `spawn` through `StateManager._stage_terminal_record`: saving the record is not enough, because DAG-run membership is written by the submit (`stage_submit_task`, `stage_register_dag_run`), not by the record save, so it also stages `stage_register_dag_run_task`. Reasoning in [.claude/plans/2026-09-29-dag-routing-and-queues.md](.claude/plans/2026-09-29-dag-routing-and-queues.md) ("Router failures").

## Failure Handling

There are no error callbacks (`-.->` is a parse error) and no declared router fallbacks. Every failure the framework produces -- a task `FAILED` after its retries, `STALLED`, `CANCELLED`, `DROPPED`, `CONTINUATION_FAILED`, a halted router placeholder -- is a stuck task: it holds its run (and its arm) open and resumable, and a resume reruns only what is stuck. A task that should carry on past a failure handles it itself: it catches the error and returns a result that says what happened, and its successor, collector or router decides what that means. `Task.is_final_attempt()` lets it re-raise on early attempts so retries still apply. Patterns are in `docs/task-design-guide.md` ("Handling failures").

### DAG run outcomes

A run's `failed`/`completed` counts and its `running`/`partial_failure`/`failed` status are derived from **per-task outcomes**, never incremented: Redis keeps two sets per run (`DAG_RUN_FAILED_TASKS`, `DAG_RUN_COMPLETED_TASKS` in `_shared.py`), SQL the `dag_run_outcomes` table, and every outcome write rewrites the run's counts and status from them in the same script or transaction (SQL moves the stored counts by the outcomes that write changed, under the locked `dag_runs` row, rather than recounting the run: a recount made a run's outcome writes cost the square of its size). So recording is idempotent per task, a later outcome replaces an earlier one, and nothing ever has to be undone by hand (there used to be a `reconcile_dag_run_task_retry` that subtracted failures on resume, and double counts whenever a write raced).

- **Every status change goes through `StateManager.transition`**, a compare-and-set on the stored status that must be listed in `ALLOWED_TRANSITIONS` (`models/task_status.py`, pinned by `tests/test_transitions.py`, which also fails on a direct `save_task`/`stage_save` outside a short allowlist). The writes to other stores that go with a change (DLQ add/remove, scheduler add/remove, requeue, heartbeat removal, scope reopen, cron active-run clear) are collected in a `UnitOfWork`, which stages each into the task state's transaction when its store shares it and runs it after the commit otherwise: the one place the atomic-or-saga choice is made for them.
- **Creating a task never overwrites one.** The first write is the one status write `transition` cannot make, so it is a compare-and-set on the task's *absence*: `StateManager.create_task` (`atomic_save_if_status` with `expected=None`, matched by `stored_task_matches`; SQL lets the primary key decide between two concurrent creators, since an absent row cannot be locked), used by `schedule_new_task`; and the submit scripts, which return without writing when the record exists (Redis `EXISTS`, SQL an insert raising `TaskAlreadyExistsError`). `submit_task` and `schedule_new_task` return the stored task then, untouched, and the API reports it, so a client retrying a request is a no-op rather than a second run. Tasks spawned by post-processing are created the same way (`spawn`). The API binds a `TaskSubmission` (id, name, version, queue, parameters), never `Task`, and `validate_task` refuses `jobbers__` names: a client cannot set `continuation_pending`, a run or scope, a status or results.
- **Cancelling a run stops what starts next, not what already finished.** `request_dag_cancellation` marks the run cancelling first, and only then lists the run's tasks; the mark checks that the run exists and sets the flag in one step (`mark_dag_run_cancelling` returns whether it did: a Redis script over the run index, an `UPDATE` on SQL), so a run swept mid-request gets no flag that nothing would delete; from then on `spawn`, which reads the flag under its transaction's guard, records every task spawned into it (successor, router choice, fan-out arm, collector) `CANCELLED`, stuck and pending without a DLQ entry, instead of queueing it. A spawn that committed just before the mark queued its task, and the listing after the mark includes it; listing first (as it once did) missed it, and it ran. On Redis the flag is a key of its own (`DAG_RUN_CANCELLING`) rather than a meta field, so a spawn's WATCH on it does not retry on every outcome write, each of which rewrites the meta record. A task that completes during the cancel stays `COMPLETED` and runs its post-processing in full (it reports to its joins and closes in its arm), so the run halts where the cancel caught it and a resume continues from the cancelled tasks. `post_process` has no cancelling shortcut; an early return there once skipped the arm close and left the collector unreachable. Nor can the cancel broadcast interrupt it: the worker calls `CancelRegistry.shield_from_user_cancel` the moment the function returns or raises (and at the start of a continuation redo), after which a cancel cannot interrupt it: `signal_cancel_dag` skips the task, and a user cancel that reaches it (or whose `CANCELLED` write loses the compare-and-set to the task's own outcome) is *late*. A late cancel leaves the outcome as it ran and post-processing untouched, and for a DAG task cancels its run instead (`TaskProcessor._cancel_lost_the_race`, `request_dag_cancellation`), so nothing the task goes on to spawn starts; outside a DAG it is ignored. A cancel that wins stops only its task. **Only the attempt writes its task:** the monitor (`TaskProcessor.monitor_task_cancellation`) decides and never writes. For a user cancel while the function runs it records the stop (`CancelRegistry.stop_for_user`, checked against the shield in the same step) and cancels the attempt, which saves `CANCELLED` in `_running`; a late cancel's run cancel runs as a task of `run`'s group, which the attempt's end does not cut off. Only a `STALE` cancel still interrupts post-processing. `request_task_cancellation` refuses a `STARTED` redo (`continuation_pending`). **No work goes back into a cancelling run:** `transition` guards every put-back of a DAG task (a live status to `SUBMITTED` or `SCHEDULED`: a retry, a scheduled retry, a `RESUBMIT` shutdown, scheduler dispatch, the unclaimed put-back) on the run's cancel flag, read under the same guard as the status (`atomic_save_if_status(unless_cancelling=)`: Redis WATCHes `DAG_RUN_CANCELLING`, SQL locks the `dag_runs` row after the task row), and when the flag is set records the task `CANCELLED` instead (`_cancel_instead_of_put_back`). `_handle_retry`'s own check, outside any guard, only spares the round trip: a retry that lands after the cancel listed the task as running is caught by the guard. A resume clears the flag first, so it still requeues what the cancel stopped. A run's tasks are the tasks registered in it (`dag_run_pending` on SQL, the pending and closed sets on Redis), never every record carrying its `dag_run_id`: a fan-out's collector saved at dispatch, `UNSUBMITTED`, joins the run only when it is submitted, so no backend lists it, the cancel never touches it (cancelling it would make it stuck, and a resume would queue it beside the arms it waits for), and a cancelled run's settled count is not held below its task count by it. (SQL used to list it, which kept such a run `cancelling` forever.) `UNSUBMITTED` has no entry in `ALLOWED_TRANSITIONS`.
- **A stuck outcome is recorded with the status write that makes the task stuck**, in one transaction: `transition` stages it from the new status, so every path that writes a stuck status records it -- `fail_task`, `fail_continuation`, the Cleaner's stall, the worker's shutdown and user-cancel saves (`save_started_task_outcome`), a dropped claim and cancellation. `finalize_dag_run_task` records only `completed`. A write that loses its compare-and-set records nothing, and the worker skips its follow-on work for that task (`TaskProcessor._outcome_lost`).
- **Retries are compare-and-set on `STARTED` too** (`schedule_retry_task`, `queue_retry_task`/`requeue_if_started`, both returning whether they applied), so a retry can no longer overwrite a Cleaner's `STALLED` and run the task twice.
- **Requeueing forgets the outcome.** `stage_requeue` stages `stage_forget_dag_run_task_outcomes` for a DAG task, so a resumed or resubmitted task stops counting as failed the moment it is back in its queue.
- **One retry path for stuck DAG tasks.** `resume_dag_run` and DLQ resubmit both call `StateManager._retry_stuck_dag_tasks`: clear a cancelling flag, then per task a `transition` from the stuck status it read to `SUBMITTED`, with the scope reopen (unless its continuation is pending), the requeue and the DLQ removal in the same transaction. Two retries racing on one task (a double-clicked resume, a resume beside a DLQ resubmit) requeue it once; the loser finds it moved on and returns without it. DLQ resubmit decides each entry by the stored record: stuck, retried; no longer stuck, the entry is removed; missing, a standalone task is resubmitted from the DLQ's copy, created only if still absent (`create_task`, with its queue entry and the DLQ removal in the same transaction, so a second resubmit acting on a stale read cannot reset a task a worker started), while a DAG task's entry is kept and not resubmitted (its run is gone, and the entry may be the only record of the failure).
- **The Cleaner's detectors share one shape** (`Cleaner._repair_each`, `jobbers/cleaner.py`): stalled tasks (`_mark_stalled_tasks`), frozen continuations and unclaimed tasks each find candidates, make one guarded write per candidate, and count what applied; they run concurrently. A failure never stops the pass: `_repair_each` logs a candidate whose repair raises and still applies the rest, `Cleaner.run` logs a step that raises and still runs the others, and the pass then raises `CleanerError`, which `jobbers_cleaner` turns into exit status 1. A stall's DLQ entry is written once, by `_mark_task_stale`'s unit of work. Each guard covers everything its decision read: the stall write requires the stored heartbeat to be the one judged stale (`with_heartbeat=True`, so a worker that heartbeats between the Cleaner's read and its write keeps its task), and the unclaimed put-back requires the `submitted_at` it read and removes any heartbeat the dead worker's claim left.
- **A task record is deleted only through `TaskStateProtocol.delete_tasks_if`**, which judges each record under the delete's own guard (Redis WATCH, SQL row locks) and removes its index entries with it: the `cleanup_on` deletes (`StateManager.delete_tasks_in_cleanup_on`) and the Redis terminal-task sweep use it, and the run sweep stages the same record deletion after its own WATCHed read. SQL's terminal sweep is one conditional `DELETE`, its own guard. `tests/test_transitions.py` fails on a task-record delete anywhere else. Deciding from a read outside the delete once let the Redis terminal sweep delete a task a DLQ resubmit had just requeued, leaving a queue entry with no record.
- **Redis compare-and-sets go through one helper**, `SharedTaskAdapterMixin._watched_transaction`: WATCH the keys, read and decide (`read_for_watch`), stage after MULTI, retry from the read on `WatchError`.
- **A popped task that is never claimed is put back.** A pop takes the task off its queue (`BZPOPMIN`, or SQL's `DELETE` from `task_queue`) and the claim is a later write, so a worker killed in between leaves a task stored `SUBMITTED` in no queue. The Cleaner's `--unclaimed-task-age` (`Cleaner._requeue_unclaimed_tasks`, over `TaskStateProtocol.get_unqueued_submitted_tasks`) requeues it with a new `submitted_at`. A task popped just before the scan looks the same, so both writes are guarded on the `submitted_at` they read (`claim_task`'s `require`): whichever applies first wins and the task runs once. SQL finds candidates with one indexed query (`NOT EXISTS` on `task_queue`); both Redis backends keep a per-queue sorted set of `SUBMITTED` ids scored by `submitted_at` (`TASK_SUBMITTED_IDX`), written by `stage_save`, the submit scripts (always their last KEY, read as `KEYS[#KEYS]`) and every delete, and compared to the queue server-side. The guard is part of the task state's compare-and-set, so it holds whether or not the queue shares the task state's transaction.
- **A scheduler or DLQ add that follows the commit is recorded with it.** With that store on another datastore, the add runs after the task state commits, and a crash or store error in between left a task `SCHEDULED` that was never dispatched, or failed and out of the DLQ, with nothing to redo it. `UnitOfWork._add` stages a `PendingSagaWrite` (`jobbers/models/saga.py`: kind, token, the add's `run_at`/`failed_at`) into the transaction for each such add (`AtomicTaskStateProtocol.stage_record_saga_write`) and clears it by token once the add ran, so a clear never removes a newer write for the same task (one record per kind and task; a later one replaces it). The Cleaner's `--saga-write-age` (`Cleaner._redo_saga_writes`, over `get_saga_writes`) redoes a record still there, from the stored task and only while it is `SCHEDULED` (scheduler add) or stuck (DLQ add); both adds overwrite, so redoing one whose clear was lost changes nothing. Records hold only unfinished writes: Redis `saga-writes:{kind}` hashes, SQL `task_saga_writes`. The other after-commit writes need no record: a lost enqueue is an unclaimed task, and a lost removal leaves an entry its reader drops.
- **The heartbeat is a lease.** It is created only by the claim, in the claim's own transaction (`AtomicTaskStateProtocol.stage_set_heartbeat`, `UnitOfWork.heartbeat`): `claim_task` is one `transition`, so a worker killed before the commit leaves neither a `STARTED` task the stall check cannot find nor a heartbeat for a task that is not `STARTED`, and a lost claim has nothing to undo. The worker's beats (`Task.heartbeat`, `_keeping_alive`) only refresh it while it exists (`refresh_task_heartbeat`: Redis `ZADD XX`, SQL `UPDATE ... WHERE heartbeat_at IS NOT NULL`), so a beat that lands after the task left `STARTED` cannot recreate one; `update_task_heartbeat` is the plain write, for tests and tooling. It is removed in the transaction of the write that takes the task out of `STARTED`: `transition` stages the removal itself for every `STARTED -> anything` change (outcome, retry, cancel, shutdown, the Cleaner's stall), so a worker killed after its outcome committed leaves no finished task listed as running (which would also make `DELETE /queues` refuse with 409). A record never carries it: SQL's `_task_to_row` leaves `heartbeat_at` out, so neither half of the upsert writes it (an insert once did, so a DLQ resubmit of a task whose record was gone created a queued task that looked running), and the Redis records are packed without it. Every Redis read that reports a heartbeat, the listing included, takes it from the heartbeat set (`_with_heartbeats`).
- **A cancel request is stored on the lease.** Pub/sub delivers at most once, so a worker reconnecting when a cancel is broadcast never saw it, and ran the task to completion. `request_task_cancellation` first records the request (`TaskStateProtocol.request_task_cancel`: Redis's `task-cancel-requests` set through a script that checks the heartbeat exists, SQL's `tasks.cancel_requested` under `heartbeat_at IS NOT NULL`), then broadcasts. The request is written only while the task holds its lease and removed with it (`stage_remove_heartbeat`, and the claim's `stage_set_heartbeat` starts clean), so it never reaches a later attempt; a record save never writes it. Each worker polls every `--cancel-poll-interval` seconds (default `DEFAULT_CANCEL_POLL_INTERVAL`, 5s) while it runs unshielded tasks: `CancelRegistry.poll_stored_cancellations` reads, in one round trip (`get_cancel_requests`), their requests and their DAG runs' cancel flags, and signals what a missed broadcast would have.
- **A DAG is started whole or not at all.** `submit_dag` writes the run's fan-in sets and every root in one transaction (`spawn`, create-only), as cron dispatch does for its root: a root written while another was not would leave a join waiting forever. Only a single root on a rate-limited queue is submitted separately, through the rate limiter, after its fan-in sets (a fast predecessor must not report into a set that does not exist yet). A root refused there never joins the run index, the only thing `clean_dag_runs` walks, so the refusal deletes those sets (`TaskStateProtocol.discard_dag_run_fan_ins`) before raising, or logging on the cron path.
- **The run's last close marks it complete.** The close that empties a run's pending set writes `complete` in the same script (Redis, RedisJSON: `_CLOSE_DAG_RUN_TASK_TEMPLATE` plus the backend's `_COMPLETE_RUN_LUA`) or transaction (SQL `_close_in_session`), gated on no failed outcome. There is no separate completion write for a crash to skip (`mark_dag_run_complete` is gone).
- **One attempt lifecycle.** `TaskProcessor._running` wraps both a first attempt and a continuation redo: the running-task registry (`max_concurrent`), the heartbeat, and cancellation (user, stale, shutdown). It removes no heartbeat itself: the write that takes the task out of `STARTED` ends the lease, so a task left `STARTED` (CONTINUE on shutdown, a store error writing the outcome) keeps its heartbeat and stays visible to the stall check. A redo's shutdown follows the task's `on_shutdown` policy, or ends `CONTINUATION_FAILED` when the task's code is not loaded. A redo has no function to heartbeat, so `TaskProcessor._keeping_alive` refreshes its heartbeat every third of `max_heartbeat_interval` (at most every `_MIN_BEAT_SECONDS`, 50 ms, since each beat is a store write) while its post-processing runs; without it a long redo (a large fan-out dispatch, inline retries) was marked `STALLED` partway through. Every outcome write reports whether it applied; one that lost to the Cleaner's `STALLED` sets `_Attempt.outcome_lost` (found through `TaskProcessor._attempts`, so a write from the cancellation monitor reaches it too), and the attempt then does no follow-on work.

## Adapter Architecture

All pluggable storage is expressed as `@runtime_checkable Protocol` classes in `protocols.py`. The protocols and their concrete implementations are:

### Adapter naming convention

All concrete adapter classes follow the `{Backend}{Protocol}` pattern:

- **Backend** prefix: `Redis` (plain Redis), `RedisJSON` (Redis Stack), `SQL` (SQLAlchemy), `Static` (in-process read-only)
- **Protocol** suffix: the protocol name without the `Protocol` suffix (e.g., `TaskAdapter`, `DeadQueue`, `TaskScheduler`, `CronDAGScheduler`, `RoutingBackend`, `QueueConfigAdapter`)

Examples: `RedisTaskState`, `RedisTaskSubmit`, `RedisJSONDeadQueue`, `SQLCronDAGScheduler`, `StaticRoutingBackend`.

No aliases — always use the full `{Backend}{Protocol}` name.

### Adapter file layout

Each backend is a package under `adapters/`. Each file holds one protocol class (or a group of sub-protocol classes that compose up to the same parent protocol). The pattern is `adapters/<backend>/<protocol>.py`:

- Sub-protocols that compose into a single parent protocol are colocated in one file. For example, `RedisQueueConfigAdapter` (a sub-protocol of `RoutingBackendProtocol`) lives with `RedisRoutingBackend` in `redis/routing_backend.py`.
- Each backend `__init__.py` re-exports all public classes, so existing `from jobbers.adapters.redis import X` imports continue to work unchanged.
- Private helpers shared within a backend live in `<backend>/_helpers.py` (e.g. `redis/_helpers.py` for the msgpack `_pack` helper).

### Routing protocols

| Protocol | sql | redis | redis_json | static |
| --- | --- | --- | --- | --- |
| `QueueConfigProtocol` | `SQLQueueConfigAdapter` | `RedisQueueConfigAdapter` | `RedisJSONQueueConfigAdapter` | — |
| `RoutingBackendProtocol` | `SQLRoutingBackend` | `RedisRoutingBackend` | `RedisJSONRoutingBackend` | `StaticRoutingBackend` |

`RoutingBackendProtocol` is `QueueConfigProtocol` minus `get_queue_limits`. The `sql`, `redis`, and `redis_json` routing backends are thin delegation wrappers around a `_qca` (`QueueConfigProtocol`) sub-adapter. `StaticRoutingBackend` is a monolith (no sub-adapter) and raises `RoutingBackendReadOnlyError` on all write operations.

`get_queue_limits` exists on `QueueConfigProtocol` and all three dynamic implementations but is absent from `StaticRoutingBackend` (which is not expected to implement `QueueConfigProtocol`).

### Task storage protocols (split-store design)

Task storage is split across three independent protocols so each concern can use a different backend:

| Protocol | Responsibility | Current implementations |
| --- | --- | --- |
| `TaskStateProtocol` | Task blob persistence, heartbeats, fan-in sets, DAG run index | `RedisTaskState`, `RedisJSONTaskState`, `SQLTaskState` |
| `TaskSubmitProtocol` | Composite submit/pop operations that require co-located state and queue (Lua scripts in Redis); `backend_key` decides whether its writes join the task state's transaction | `RedisTaskSubmit`, `RedisJSONTaskSubmit`, `SQLTaskSubmit` |
| `TaskQueueProtocol` | Active queue membership, enqueue/pop, rate limiting | (Redis sorted-set logic embedded in adapters above) |
| `TaskSchedulerProtocol` | Delayed/scheduled task queue | `RedisTaskScheduler`, `SQLTaskScheduler` |
| `DeadQueueProtocol` | Dead letter queue | `RedisDeadQueue`, `RedisJSONDeadQueue`, `SQLDeadQueue` |
| `CronDAGSchedulerProtocol` | Recurring cron-scheduled DAG entries | `RedisCronDAGScheduler`, `SQLCronDAGScheduler`, `StaticCronDAGScheduler` |

Each protocol has an **Atomic sub-protocol** that extends it with pipeline-staging methods (`stage_*`) and a `pipeline()` factory. **The task state must implement `AtomicTaskStateProtocol` and `AtomicDagRunProtocol`** (`StateManager` raises `TypeError` otherwise): its own tables -- records, run membership and outcomes, scopes, fan-in -- are always written in one transaction. Every other store is decided at construction time, per store, between **atomic pipeline mode** (its writes staged into the task state's transaction) and **saga mode** (written after the commit, with Cleaner compensation). The queue (`task_submit`, whose writes the task state stages: `stage_submit_task`, `stage_requeue`, `stage_remove_from_queue`), scheduler, DLQ and cron scheduler each join the transaction only if their `backend_key` equals the task state's, i.e. they share the datastore connection (and, for the last three, implement their Atomic sub-protocol): a Redis MULTI covers one server, and a Redis pipeline and a SQL transaction cannot hold each other's writes. `_queue_shared` and `_atomic_scheduler`/`_atomic_dlq`/`_atomic_cron` record the choice, and `UnitOfWork` is the one place it is applied: each write is staged or queued after the commit there, and no write path branches on it. Run membership is task-state data and is always staged with the record (`stage_register_dag_run`, from `stage_submit_task` and `UnitOfWork.submit`); `enqueue` writes only the queue entry, so a cancel listing a run never misses a task committed into it. With a separate queue a submit or requeue commits the record `SUBMITTED` and enqueues after (a crash in between is a task `--unclaimed-task-age` puts back), and a cancel leaves the queue entry for the claim to drop. `force_saga=True` makes every store but the task state a saga store, the queue included:

| Atomic sub-protocol | Adds over base |
| --- | --- |
| `AtomicTaskStateProtocol` | `pipeline()`, `stage_save()`, `stage_requeue()`, `stage_submit_task()`, `stage_remove_from_queue()`, `stage_set_heartbeat()`, `stage_remove_heartbeat()`, `stage_record_saga_write()`, `stage_reopen_scope_task()`, `stage_forget_dag_run_task_outcomes()`, `stage_init_fan_in()`, `stage_init_fanout()`, `stage_register_scope_tasks()`, `stage_register_dag_run_task()`, `stage_register_dag_run()` (a submitted task's run membership), `read_for_watch()`, `transact_on_records()` (read records under the transaction's guard and commit what a plan stages from them: `StateManager.spawn`), `atomic_save_if_status()`/`atomic_save_if_status_results()` (compare-and-set save, optional `require` predicate on the stored task; `with_heartbeat=True` gives that predicate the stored heartbeat, which Redis keeps outside the record and then also watches; `unless_cancelling=` a run id refuses the write while that run is being cancelled, read under the same guard) |
| `AtomicTaskSchedulerProtocol` | `pipeline()`, `stage_add()`, `stage_remove()` |
| `AtomicDeadQueueProtocol` | `backend_key`, `pipeline()` |
| `AtomicCronDAGSchedulerProtocol` | `backend_key`, `pipeline()`, `stage_reschedule()`, `stage_set_active_run()`, `stage_clear_active_run()` |

`AtomicCronDAGSchedulerProtocol` allows `StateManager` to fold cron reschedule and active-run marker ops into the same pipeline as task-state ops when the cron scheduler and task-state adapter share a backend (`backend_key` match). Cron dispatch is one unit of work (`UnitOfWork.cron_dispatched`): otherwise the run commits first and the reschedule follows, in the cron scheduler's own transaction if it has one, so a crash in between fires the occurrence again rather than losing the schedule. `StaticCronDAGScheduler` does not implement the atomic sub-protocol, so its writes are plain calls after the commit.

Scheduler dispatch (`dispatch_scheduled_task`) is an ordinary `transition` from `SCHEDULED`, with the scheduler removal and the requeue in its unit of work: a task cancelled or otherwise moved on since it was scheduled is left alone.

`stage_remove_heartbeat(pipe, task)` stages a heartbeat removal onto an existing pipeline. For Redis, removes the entry from the heartbeat sorted set; for SQL, sets `heartbeat_at = NULL` in the tasks table.

Two further additive sub-protocols cover DAG-run bookkeeping, split because they have different users:

| Sub-protocol | Adds | Implemented by |
| --- | --- | --- |
| `AtomicDagRunTerminalProtocol` | `pipeline()`, `stage_record_dag_run_task_terminal()` | `RedisTaskState`, `RedisJSONTaskState`, `SQLTaskState` |
| `AtomicDagRunProtocol` (extends it) | `stage_close_dag_run_task()` (sync: it only stages) | `RedisTaskState`, `RedisJSONTaskState`, `SQLTaskState` |

Staging the outcome write is about atomicity, not round trips — a task registered into its run's pending set whose outcome never posted leaves the run reporting `running` with a stuck task in it — so SQL implements it even though its `record_dag_run_task_terminal` is already a single transaction. Staging the pending→closed *move* puts a task's outcome and its close in one transaction, so a run can never count a task as closed without its outcome, or the reverse. SQL's staged close shares `_close_in_session` with the direct call, including the anchor-row lock on `dag_runs` that serialises concurrent closers. Its batch op returns `[removed, remaining]`, Redis's Lua shape, because `SQLTransactionBatch.execute()` returns one result per staged op the way a Redis pipeline does.

A task `spawn` records stuck gets its blob, run membership and run outcome in **one** transaction (`_stage_terminal_record`), and the DLQ entry too when the DLQ shares the task state's connection (after the commit otherwise). They are not independent: a blob without the membership write is a task invisible to `can_resume_dag_run`, and membership without the outcome write misreports the run.

`StateManager` holds `task_state: TaskStateProtocol` and `task_submit: TaskSubmitProtocol` as two separate constructor parameters. Each is now a distinct class: `RedisTaskState`/`RedisTaskSubmit` share the same Redis client but have separate responsibilities. Both are created by `create_redis_task_adapters()` in `db.py`. See [docs/datastore-architecture.md](docs/datastore-architecture.md) for a full treatment of consistency modes and what alternative datastores (SQL task state, RabbitMQ queuing) would require.

## Routing Backends

The routing backend controls where queue and role config is stored. Select via `ROUTING_BACKEND`:

| Value | Storage | SQL needed? | Dynamic CRUD? |
| ------- | --------- | ------------- | --------------- |
| `sql` (default) | SQLAlchemy (SQLite or Postgres) | Yes | Yes |
| `redis` | Plain Redis keys | No | Yes |
| `redis_json` | RedisJSON + RediSearch (Redis Stack) | No | Yes |
| `static` | In-process memory (read-only) | No | No (405 on writes) |

### Static backend configuration

Config is loaded once at startup. Priority (highest to lowest):

1. **Programmatic** — call `db.register_routing_backend(StaticRoutingBackend(...))` before `init_state_manager()`
2. **Config file via env var** — `STATIC_CONFIG_FILE=/path/to/routing.json` (also accepts `.yaml`/`.yml` with `pyyaml` installed)
3. **CLI runners** — pass `--static-config routing.json` to any runner (implies static backend)
4. **Built-in defaults** — one `default` queue, one `default` role

Config file format (`routing.json`):

```json
{
  "queues": [{"name": "default", "max_concurrent": 10}],
  "roles": {"default": ["default"]}
}
```

## SQL Schema

Tables are defined in `jobbers/migrations/schema.py` and created by `run_migrations` (`metadata.create_all`, idempotent). Production callers — `jobbers_migrate` and `db.py` — always pass `features` from `needed_sql_features()`, which creates only the tables in the `TABLE_GROUPS` entries for backends set to `sql`. **A new table must be added to its `TABLE_GROUPS` entry**, or it is never created outside tests (which mostly call `run_migrations(features=None)`, creating everything). `test_every_table_belongs_to_exactly_one_feature_group` enforces this.

`create_all` creates missing tables but never alters existing ones, so `run_migrations` first runs `_upgrade_existing_tables` (`migrations/runner.py`): it adds a column an existing table lacks (`ALTER TABLE ... ADD COLUMN`) and creates any missing index. **A new column on an existing table must therefore be nullable or have a `server_default`**; otherwise the upgrade raises `SchemaMismatchError` and changes nothing, as it does for a column the schema dropped that is still NOT NULL with no default (inserts would fail). It never drops anything and does not compare types. A run recorded before `dag_run_outcomes` existed has no per-task outcomes.

## Key Environment Variables

| Variable | Default | Used by |
| ---------- | --------- | --------- |
| `WORKER_ROLE` | `"default"` | Worker |
| `WORKER_TTL` | `50` | Worker (max tasks before restart) |
| `WORKER_CONCURRENT_TASKS` | `5` | Worker |
| `SCHEDULER_POLL_INTERVAL` | `5.0` | Scheduler |
| `SCHEDULER_BATCH_SIZE` | `1` | Scheduler |
| `TASK_BACKEND` | `"redis_json"` | All (`"redis_json"`, `"redis"`, or `"sql"`) |
| `DLQ_BACKEND` | `"redis"` | All (`"redis"`, `"redis_json"`, or `"sql"`) |
| `TASK_SCHEDULER_BACKEND` | `"redis"` | All (`"redis"` or `"sql"`) |
| `ROUTING_BACKEND` | `"sql"` | All (`"sql"`, `"redis"`, `"redis_json"`, or `"static"`) |
| `CRON_DAG_SCHEDULER_BACKEND` | `"redis"` | All (`"redis"`, `"sql"`, or `"static"`); `static` is read-only in-memory (state resets on restart) |
| `REDIS_URL` | `redis://localhost:6379` | All (accepts redis-py query-string params too, e.g. `?max_connections=300&socket_timeout=5`) |
| `SQL_PATH` | `sqlite+aiosqlite:///jobbers.db` | All (used when any backend is `"sql"`; use PostgreSQL for multi-worker deployments). Every engine is built by `create_sql_engine` (`jobbers/utils/sql_engine.py`), which on SQLite turns the driver's own transaction handling off and sends `BEGIN IMMEDIATE` itself (immediate, so transactions take turns for the write lock: under a deferred `BEGIN`, two that read and then write had SQLite refuse the second with `database is locked`): the driver sends none before a `SAVEPOINT`, so a savepoint that ran first opened the transaction and committed it when it ended, and a transaction that then failed kept everything written up to there. Accepts `?pool_size=...&max_overflow=...&pool_timeout=...` query params (non-SQLite DSNs only — SQLite's pool class rejects these kwargs). SQLAlchemy doesn't support this natively; `db.py` pops these params off the URL itself before constructing the engine, so the DBAPI driver never sees them. Combined connection ceiling is `pool_size + max_overflow` (defaults 5 + 10 = 15), well below redis-py's 100-connection default for `REDIS_URL`. |
| `STATIC_CONFIG_FILE` | — | All (path to JSON/YAML routing config; requires `ROUTING_BACKEND=static`) |
| `CONFIG_POLL_INTERVAL` | `5.0` | All (`jobbers/state_manager.py`); seconds between checks of the shared `config:version` key before a process trusts its cached queue config. Bounds how long a queue-config edit can be served stale by a process that did not make the change. Workers bypass the throttle and check once per loop iteration. |
| `JOBBERS_APPS` | — | All (comma-separated apps to load when no `--app` is given) |
| `JOBBERS_CONFIG` | — | All (JSON/YAML file with `apps`, `app_settings`, `schema_check`) |
| `JOBBERS_SCHEMA_CHECK` | `"strict"` | Manager, Worker, Scheduler, Cleaner (`strict`, `warn`, or `off`; overrides the config file) |
| `JOBBERS_APP_<APP>__<FIELD>` | — | All (app settings; JSON for list/dict fields) |
| `ASYNCIO_DEBUG` | `"false"` | Worker, Scheduler, Cleaner (`jobbers/utils/asyncio_config.py`); enables asyncio debug mode (slow-callback logging, extra coroutine-origin tracking). Adds real overhead — leave off outside local debugging. |

## Testing

- **Redis tests run on a real Redis Stack** (RedisJSON + RediSearch) at `REDIS_URL`, database 0. The autouse `redis` fixture flushes it before and after every test and skips the test when Redis is unreachable, so never run two test processes against the same Redis at once. fakeredis cannot stand in (checked with 2.42.1): it has no RediSearch (`FT.*`), which the `redis_json` backends need, and on RESP3 (`REDIS_PROTOCOL_VERSION = 3`) it does not return redis-py 8's normalised reply shapes (`ZPOPMIN` comes back flat), which fails about 60 plain-Redis tests.
- SQL tests share one `session_factory` fixture: SQLite on a per-test file, not `:memory:`, copied from a template the session builds once (`_sqlite_schema_template`: applying the schema costs about 60 ms a test, the copy about 4). An in-memory database lives on one connection every session shares, so two sessions open at once (the Cleaner's concurrent detectors, a worker's concurrent tasks) would share a transaction, or collide on their `BEGIN`; a file gives each its own connection, as a deployment does. Set `JOBBERS_TEST_SQL_URL` (e.g. `postgresql+asyncpg://jobbers:jobbers@localhost:5432/jobbers_test`, a database of its own: the session rebuilds its schema once (`_test_sql_schema`), and each test empties every table with one `DO` block of `DELETE`s, about 4 ms where `TRUNCATE` took 270) to run them on Postgres instead, whose `FOR UPDATE` row locks SQLite lacks; the whole suite takes about 3.5 minutes on either. A quarter to a third of that is `tests/test_crash_points.py`, whose SQL join and fan-out cases take about 30 s each on SQLite.
- **A parametrized fixture builds SQL only for its `sql` parameter**: it asks for `session_factory` with `request.getfixturevalue` in that branch rather than as an argument, so the Redis parameters do not pay for a schema. Such a fixture must be sync (`getfixturevalue` of an async fixture fails from inside a running loop); a branch that needs an `await` gets a small async fixture of its own (`_json_queue_config_adapter`).
- Pop with the default `pop_timeout=0` (one non-blocking try) unless the test is about waiting: a drain loop that pops with a timeout waits that long on its last, empty pop.
- `task_adapter` fixture is parametrized over `["redis", "redis_json", "sql"]` — `(RedisTaskState, RedisTaskSubmit)` and `(RedisJSONTaskState, RedisJSONTaskSubmit)` on the real Redis, `(SQLTaskState, SQLTaskSubmit)` via file-backed SQLite
- `queue_config_adapter` fixture is parametrized over `["sql", "redis", "redis_json"]`
- Key test files: `test_state_manager.py`, `test_task_processor.py`, `test_task_routes.py`, `test_task_generator.py`
- Run with: `pytest` (coverage configured in `pyproject.toml`, excludes `otel.py`)

## Code Quality

Install dev dependencies first:

```bash
pip install -e ".[test]"
```

### pytest — run tests with coverage

```bash
pytest
# or with explicit coverage report:
pytest --cov=jobbers --cov-report=term-missing
```

### ruff — lint and format

```bash
# Check for lint errors
ruff check .

# Auto-fix lint errors
ruff check --fix .

# Check formatting (non-destructive)
ruff format --check .

# Apply formatting
ruff format .
```

### mypy — static type checking

```bash
mypy jobbers
```

mypy is configured with `strict = true` and runs only on the `jobbers/` package (tests are excluded).

### Test Architecture

The test suite follows a layered approach designed for speed and systematic protocol coverage:

#### Three tiers of tests

| Tier | Where | Fixture | Purpose |
| ------ | ------- | --------- | --------- |
| **Protocol contract** | `tests/adapters/test_task_state_common.py`, `test_task_submit_common.py`, `test_dead_queue_common.py`, `test_queue_config_common.py` | `task_adapter` / `dead_queue` / `queue_config_adapter` (each parametrized over all implementations) | Verify every implementation satisfies the protocol. Adding a new adapter means adding a fixture variant — all contract tests run automatically. |
| **Implementation edge cases** | `tests/adapters/test_redis_task_state.py`, `test_redis_json_task_state.py` | `msgpack_adapter` / `json_adapter` | Cover implementation-specific behaviour that is not a protocol requirement (e.g., `RedisTaskState` sorting limitations, null JSON blobs in `RedisJSONTaskState`). |
| **Orchestration** | `test_state_manager.py`, `test_task_processor.py`, `test_task_routes.py`, `test_task_generator.py` | `DummyTaskAdapter` or `Mock(spec=StateManager)` | Test coordination logic without touching real adapters; fast, no Redis Stack required. |

#### Key rules

- **Prefer common tests.** If a behaviour belongs to the protocol, put it in the common file and run it against all implementations.
- **xfail, don't skip, for known limitations.** If one implementation cannot satisfy a contract test, mark it `@pytest.mark.xfail(strict=True)` with a reason. This keeps the test discoverable and will alert you when the limitation is fixed.
- **`StateManager`/`TaskProcessor` changes touching atomicity, ordering, idempotency, or race-prone paths need a real-backend test, not just a `DummyTaskAdapter` one.** `DummyTaskAdapter`/`DummyTaskSubmit` are deliberately simplified stubs — they don't replicate Lua-script atomicity, sliding-window rate-limit pruning, row-lock races, or NX/dispatch-lock semantics. A `Dummy*`-based orchestration test only proves StateManager called the right methods in the right order; it cannot prove the interaction is actually atomic/race-free against a real backend. Multiple past bugs (rate-limiter races, atomic-dispatch races, saga-mode submit paths that saved a task blob but never enqueued it) shipped without any test catching them because only `Dummy*`-backed coverage existed. When touching submit/retry/rate-limit/fan-in/dispatch-lock logic (or anything else with real atomicity or ordering guarantees), add at least one test against a real-ish backend — the `state_manager_real_ta` fixture (`RedisTaskState`/`RedisTaskSubmit` on the real Redis, real Lua scripts) or the `task_adapter`/`scheduler`/`cron_dag_scheduler` fixtures — in addition to whatever `Dummy*`-based orchestration test already exists. Don't try to make `Dummy*` itself protocol-compliant to close this gap — that turns it into a second adapter to maintain; instead route the specific at-risk interaction to a real-backend test.
- **Adapter fixtures**
  - `task_adapter` (parametrized `["redis", "redis_json", "sql"]`) — yields `(state, submit)` pairs: `(RedisTaskState, RedisTaskSubmit)` and `(RedisJSONTaskState, RedisJSONTaskSubmit)` on the real Redis + `(SQLTaskState, SQLTaskSubmit)` via file-backed SQLite.
  - `dead_queue` (parametrized `["redis", "redis_json", "sql"]`) — same pattern, yields `(dq, task_state_adapter)`.
  - `queue_config_adapter` (parametrized `["sql", "redis", "redis_json"]`) — SQL via file-backed SQLite, Redis and Redis JSON on the real Redis.
  - `scheduler` (parametrized `["redis", "sql"]`) — `RedisTaskScheduler` on the real Redis + `SQLTaskScheduler` via file-backed SQLite; in `tests/schedulers/`.
  - `cron_dag_scheduler` (parametrized `["redis", "sql", "static"]`) — all three cron DAG scheduler backends; in `tests/schedulers/`.
  - `mutable_cron_dag_scheduler` (parametrized `["redis", "sql"]`) — mutable backends only (static raises on add/remove); in `tests/schedulers/`.
  - `msgpack_adapter` — `(RedisTaskState, RedisTaskSubmit)` pair on the real Redis; for Redis-specific edge cases.
  - `json_adapter` — `(RedisJSONTaskState, RedisJSONTaskSubmit)` pair on the real Redis; for Redis Stack-specific edge cases.
  - `json_dead_queue` — `RedisJSONDeadQueue` backed by the state adapter from `json_adapter`; for `RedisJSONDeadQueue`-specific edge cases.
  - `DummyTaskAdapter` (in `tests/conftest.py`) — in-memory stub; use for `state_manager` orchestration tests. `AtomicDummyTaskState` is the one a `StateManager` takes (it requires an atomic task state); `saga_state_manager` runs it with `force_saga=True`, so every other store, the queue included, is written after the commit. `tests/test_separate_queue.py` runs the separate-queue paths against the real Redis and SQL adapters.
  - `state_manager_sql` (in `tests/conftest.py`) — the SQL counterpart: `StateManager` over every SQL adapter on file-backed SQLite, in atomic mode. `tests/test_fanout_arm_processing.py` runs every test on both via its `scoped_sm` fixture.
  - `state_manager_real_ta` (in `tests/conftest.py`) — `StateManager` backed by real `RedisTaskState`/`RedisTaskSubmit` on the real Redis (real Lua scripts, real sorted-set/rate-limit semantics) instead of `DummyTaskAdapter`; use this for orchestration tests that need to prove an interaction is actually atomic/race-free, not just that the right methods were called.

#### Known hard-to-cover paths (concurrency guards)

The following lines cannot be covered reliably without concurrent execution, low-level patching, or specially broken inputs:

- `jobbers/adapters/_shared.py` — `if not task_data: continue` in `clean_terminal_tasks` (Redis and RedisJSON; key deleted between `scan_iter` and the read)
- `jobbers/adapters/redis_json/routing_backend.py` — `if role_doc is not None:` false branch in `RedisJSONQueueConfigAdapter.delete_queue`: JSON document deleted between the RediSearch result and the `JSON.GET` pipeline call (requires concurrent deletion)
- `jobbers/task_generator.py` — the `if task:` requeue branch in `TaskGenerator.__anext__`'s `CancelledError` handler (task is always `None` when `get_next_task` raises, making this branch unreachable in practice)
- `jobbers/utils/di.py` — the two exception handlers in `DependencyResolver.__aexit__` that catch errors thrown by generator cleanup; requires an async/sync generator that raises during `.aclose()` / `.close()`
- `jobbers/task_processor.py` — `hints = {}` fallback in `_call_task_function` when `get_type_hints()` raises; only reachable with unresolvable forward references in task annotations

These should be addressed with integration tests or by restructuring the code so the guard is testable.
