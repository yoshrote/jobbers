# Idempotent spawn, and the heartbeat as a lease

**Status: implemented** (both refactors). Notes from the build:

- `spawn` submits every task it is given except one in a stuck status (a placeholder),
  which it records as it is; deciding by `UNSUBMITTED` alone would have turned a caller's
  in-memory status into a terminal record.
- Redis reads now report the heartbeat only from the heartbeat set (absent score, no
  heartbeat), because a record write carries the writer's in-memory `heartbeat_at` and a
  finished task's record would otherwise show its last beat.
- A returned (`DynamicFanOut`) fan-out keeps its arms' ids, so create-only already stops a
  second dispatch; a mermaid `==>` fan-out mints fresh arm ids each time and relies on the
  collector marker. Both have a test.
- The per-item re-drive tells its own placeholder from an abandoning one by id: the
  `jobbers__rerun_router` task's id is the per-item router's.

Two refactors that replace a series of spot fixes with one structure each. Both follow the
fourth code review (`.claude/plans/state-transition-refactor.md`, "Fourth code review").

## 1. One idempotent spawn step; no `redo` mode in post-processing

### The problem

Post-processing (`TaskProcessor.post_process`) ran in two modes. A `redo` flag, threaded
through about ten functions, switched on an "already done?" check before each step: a
fan-out whose collector exists is skipped, a router with a placeholder under its id is
left to it, a `-1` from a fan-in or a scope close asks whether the join or collector is
due. A first attempt skipped every check, on the premise that nothing had been done yet.

The fourth review's finding 2 showed the premise is false. A first attempt the Cleaner
marked a frozen continuation can still be running when a resume's redo does the same
work, so the two run side by side. That round made submits create-only; the same class
remains wherever a step writes more than one task record:

- **A fan-out can be dispatched twice.** A first attempt dispatches unconditionally, and
  `StateManager.dispatch_fanout` overwrites the collector's record (resetting a running
  collector to `UNSUBMITTED`) and mints fresh arm ids. On Redis the fan-out's instance
  count is overwritten too, so the first dispatch's progress is lost; on SQL the second
  dispatch hits `dag_fanouts`' primary key and the post-processing fails.
- **A router's branch can have its joins reset.** `submit_router_choice` reads whether the
  choice was submitted, then initialises the branch's fan-ins, then submits, in three
  steps. A concurrent submit between the read and the initialisation resets the counts
  under a branch that is already running.
- **Scope registration** in `submit_in_scope` reads, registers, then submits: the residual
  window of finding 2.

Each check also lived outside the write it guarded, as a read before it.

### The design

`AtomicTaskStateProtocol.transact_on_records(task_ids, plan, *, dag_run_id=None)` is the
one primitive: read the stored records of `task_ids` under the transaction's guard, let
`plan(stored)` decide what to stage, and commit it only if none of the records changed
since the read.

- Redis: WATCH the records, read, and stage after MULTI; a write to a watched record
  between the read and EXEC reruns `plan` from the read (`_watched_transaction`, which now
  accepts an async staging function, since the scope-registration script is staged with
  `await`).
- SQL: read the rows `FOR UPDATE`, and with `dag_run_id` also the run's `dag_runs` anchor
  row, which serialises two creators of a task that does not exist yet (an absent row
  cannot be locked). Every spawn is inside a run, so the anchor exists.

`StateManager.spawn(tasks, *, registrant, register=True, markers=(), extra=None)` is built
on it and is the only way post-processing creates anything:

- **Create-only, per task.** A task whose record is absent or `UNSUBMITTED` is fresh and
  is created; any other is left exactly as stored. A fresh task in a run being cancelled
  is recorded `CANCELLED` (stuck) instead of queued; a fresh task given in a terminal
  status (a router placeholder) is recorded as it is, with its DLQ entry.
- **Its companions in the same transaction.** Scope registration of the fresh tasks (and
  the registrant's mark, which is idempotent and always written) and `extra` (a router
  branch's fan-ins, a fan-out's arm joins, pre-saved collector and `init_fanout`) are
  staged with the records, and `extra` only when something is created.
- **All-or-nothing markers.** If any of `markers` has a record, nothing is written: a
  fan-out whose collector exists was dispatched; a fan-out or a router whose id has a
  placeholder is left to that placeholder.

What changes in the processor:

- `post_process`, `_post_process_retrying`, `generate_callbacks`, `_close_in_scope`,
  `_run_routers`, `_route`, `_handle_declarative_fanout`, `_handle_dynamic_fanout` and
  `_dispatch_fanout` lose `redo`. A first attempt and a redo run the same code; a redo
  only skips the task's function.
- A `-1` from `fan_in_complete` or `close_scope_task` always asks whether the join or the
  collector is due (`get_fan_in_remaining`, `get_scope_fanout`), a read on a rare path,
  and submits it create-only if so.
- The fan-out dispatch passes the collector's id (and a per-item router's id, except when
  the `jobbers__rerun_router` task, which carries that id, is re-driving it) as markers.
- An inline router choice passes the router's id as a marker, so a router a placeholder
  stands for is left to it; the rerun task submits its choice without that marker.
- A router failure's metric and log are emitted only when its placeholder is written, so a
  redo that re-fails does not count the failure twice.

Removed: `submit_tasks_if_new` (replaced by the primitive), `StateManager.unsubmitted`'s
pre-reads, `_record_cancelled_at_spawn`'s separate writes, `_record_halt_placeholder`'s
separate registration, the redo-only existence checks.

## 2. The heartbeat is a lease

### The problem

SQL keeps the heartbeat in the task's row, and every record save writes it from whatever
copy of the task the writer holds. Redis keeps it in the queue's heartbeat sorted set,
overlaid on the task on read and outside the record's WATCH. The split caused the fourth
review's findings 3 (the stall guard could not see the heartbeat on Redis) and 5 (the
put-back carried a stale heartbeat), and forced `claim_task` to write the heartbeat
first, compensate on a lost claim, and re-read to see whose entry it was.

### The design

- **Created only by the claim, in the claim's transaction.**
  `AtomicTaskStateProtocol.stage_set_heartbeat` and `_UnitOfWork.heartbeat`; `claim_task`
  is one `transition` with the heartbeat in its unit of work. A worker killed before the
  commit leaves nothing; a claim that loses writes nothing to undo.
- **Refreshed only while it exists.** `TaskStateProtocol.refresh_task_heartbeat` (Redis
  `ZADD XX`, SQL `UPDATE ... WHERE heartbeat_at IS NOT NULL`) is what the worker's beats
  use (`Task.heartbeat`, `_keeping_alive`), so a beat that lands after the task left
  `STARTED` cannot recreate an entry. `update_task_heartbeat` stays as the plain write for
  tests and tooling.
- **Removed by the write that ends the lease**, as before: the outcome, the stall, the
  put-back.
- **Never written by a record save.** A record never carries the heartbeat: SQL's
  `_task_to_row` leaves `heartbeat_at` out (the insert once wrote it, so a DLQ resubmit
  of a task whose record was gone looked running), and the Redis records are packed
  without it, every Redis read taking it from the heartbeat set (`_with_heartbeats`),
  the listing included.

## Follow-up review (round 5)

- **Lock order.** `transact_on_records` on SQL locked `dag_runs` before the task rows,
  against every status change's task-row-then-`dag_runs`: a deadlock on Postgres. It now
  locks the present task rows in id order, then the run rows, then re-reads (unlocked)
  the records that were absent, which only an anchored creator can have written.
- **The cancel flag under the guard.** `spawn` decided "cancelling" from a read before
  its transaction. `transact_on_records` now takes `runs` and gives the plan the ones
  marked cancelling, read under the same guard: SQL from the locked `dag_runs` row,
  Redis by WATCHing a `DAG_RUN_CANCELLING` key of its own (a meta field would make every
  outcome write retry the spawn). `request_dag_cancellation` lists the run's tasks after
  marking it, so a task spawned just before the mark is cancelled with the rest.
- **`spawn(fan_ins=)`.** The joins a creation starts are a parameter, staged by
  `StateManager`, so no caller stages into the task state itself.

Tests: `tests/test_sql_lock_order.py`, `tests/test_heartbeat_lease.py` and `tests/test_dag_run_cancellation.py` (Redis and SQL), and contract tests in
`tests/adapters/test_task_state_common.py` (a record write never creates a heartbeat;
the plan sees the runs being cancelled).

## Follow-up review (round 6)

Root cause of findings 1-4: a write depended on a fact checked or written in a different
step from the write itself.

- **No work goes back into a cancelling run (finding 2, and the `RESUBMIT` shutdown).**
  `_handle_retry` read the cancel flag outside any guard, so a retry landing after the
  cancel listed the task as running requeued it. `transition` now guards every put-back
  of a DAG task (a live status to `SUBMITTED`/`SCHEDULED`) with
  `atomic_save_if_status(unless_cancelling=)`, reading the flag under the status
  guard (Redis WATCHes `DAG_RUN_CANCELLING`; SQL locks `dag_runs` after the task row),
  and records the task `CANCELLED` when it is set (`_cancel_instead_of_put_back`).
- **Run membership goes with the record (finding 1).** With a separate queue, `enqueue`
  wrote the membership after the commit, so a cancel's listing could miss a committed
  task. Membership is staged in the task state's transaction (`stage_register_dag_run`);
  `enqueue` writes only the queue entry.
- **SQL creates insert-only (finding 3).** A record read absent was created with the
  upsert, so a creator acting on a stale read overwrote another's task. It is now a plain
  insert (`SQLTransactionBatch.create_only`); a duplicate key reruns the plan.
- **Check-and-mark in one step (finding 4).** `mark_dag_run_cancelling` checks the run
  exists and sets the flag together (a Redis script over the run index) and returns
  whether it did, so a run swept mid-request leaks no flag.
- **Finding 5.** The unclaimed put-back's stale comment and no-op heartbeat removal are
  gone; a put-back the guard turns into a cancel is not counted as requeued.

- **SQLite savepoints committed early (found by the crash sweep).** The driver sends no
  `BEGIN` before a `SAVEPOINT`, so a savepoint that ran first opened the transaction and
  committed it on release: a fan-out dispatch killed partway kept its collector's record,
  and the resume skipped the fan-out. Every engine now comes from `create_sql_engine`,
  which sends `BEGIN IMMEDIATE` itself on SQLite (immediate: under a deferred `BEGIN`, a redo's spawn and its concurrent heartbeat refresh, each reading then writing, had SQLite refuse one with `database is locked`). With real transactions the test database moved
  from `:memory:` (one connection every session shared) to a file per test, and the batch
  a read opens is closed by its owner on every exit, a `BaseException` included
  (`atomic_save_if_status_results`, `_transact_once`). The create-only replan is capped at
  `_CREATE_CONFLICT_ATTEMPTS` (5), then raises.

Tests: `tests/test_dag_run_cancellation.py` and `tests/test_create_only.py` (Redis and SQL), `tests/test_sql_engine.py`, and
`test_a_task_spawned_just_before_a_cancel_is_in_the_run_the_cancel_lists` in
`tests/test_separate_queue.py`.

## Tests

`tests/test_spawn_and_lease.py`, on Redis and SQL, each failing before its fix:

- a fan-out dispatched twice by two post-processings of one task dispatches once;
- a router choice whose branch's join was reported to between another attempt's read and
  write keeps the join's count (Redis: the competing write lands during the guarded read);
- a claim whose commit fails leaves no heartbeat;
- a heartbeat refresh after the task left `STARTED` leaves no heartbeat.
