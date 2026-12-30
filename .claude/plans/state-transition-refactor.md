# State transitions, attempts and continuations: removing race classes structurally

Status: in progress. Written after the eight-finding `/code-review` of the `decision-nodes`
branch (findings numbered as in that review, "R1".."R8" below).

## Why

The review's findings, and most bugs fixed earlier on this branch, fall into four classes.
Each class has several instances because the fix lived in one call site and nothing stopped
the next one from repeating the mistake.

| Class | Instances | Root cause |
|---|---|---|
| A status write that does not compare-and-set on the stored status | R4 (resume/DLQ resubmit requeue twice), R6 (cron completion overwrites STALLED); earlier: retry overwriting STALLED, cancel/claim race, slow worker closing a task the Cleaner marked | `save_task` is open to every caller; compare-and-set is a convention. |
| A second copy of the attempt lifecycle | R1 (cancelled redo left STARTED, heartbeat removed), R7 (redo not counted against `max_concurrent`); earlier: a failure before the function runs left the task STARTED | `_redo_continuation` re-implements part of `process()`. |
| An early return that skips bookkeeping | R2 (cancelling run skips the scope close); earlier: a stalled result still running post-processing | `post_process` mixes "what to spawn" with "close out of scope", so a shortcut skips both. |
| Cleanup that touches only some stores holding a task | R5 (DLQ entry deleted for a missing record), R8 (dev sweep leaves scheduler entries) | Each operation decides by hand which stores to touch and whether they share a transaction. |

R3 (stricter queue-config validation rejecting stored data) is a one-off: read and write
validation are the same code.

## Phase 1: one way to change a status, over a unit of work

### 1a. `StateManager._UnitOfWork`

A small object that collects the writes accompanying a status change and routes each one
either into the task state's transaction or to a list run after it commits, decided once by
the `_atomic_*` attributes (themselves decided by `backend_key`, see "Atomic mode per store"
in CLAUDE.md):

```python
uow = self._unit_of_work()
uow.dlq_add(task, now)          # staged if _atomic_dlq, else after commit
uow.dlq_remove(task)
uow.scheduler_add(task, run_at)
uow.requeue(task)               # stage_requeue, or enqueue + forget outcome after commit
uow.remove_heartbeat(task)
uow.reopen_scope(task)          # stage_reopen_scope_task, or reopen_scope_task first
uow.cron_clear_active_run(cron_id)
```

It replaces the `if self._atomic_x is not None: ... else: ...` pairs in the write paths it
covers. Saga ordering stays what it is today: the task record is written first, the other
stores after it, so a crash leaves a record that the Cleaner or a resume can act on.
Operations that must precede the record in saga mode (`reopen_scope`) are run before it.

### 1b. `StateManager.transition`

```python
async def transition(task, *, expected: TaskStatus, uow=None, require=None) -> bool
```

The generalisation of `_save_if_status`: save `task` only if its stored status is still
`expected` (and `require` accepts the stored record), with the unit of work's staged ops in
the same transaction and its after-commit ops run only if the write applied. The run
outcome follows from the target status, as it already does in `_save_if_status`. Returns
whether the write applied.

`ALLOWED_TRANSITIONS` (in `models/task_status.py`) lists every `expected -> new` pair;
`transition` asserts the pair is listed. A test enumerates the table so a new pair is a
deliberate change.

Paths moved onto it:

- `_retry_stuck_dag_tasks` (resume and DLQ resubmit): per task, compare-and-set from the
  stuck status it read, with requeue, DLQ removal, outcome forget and the scope reopen in one
  transaction. A task whose write does not apply is skipped and not reported as resubmitted.
  **Fixes R4.** The scope reopen moves into the transaction so a second, losing resume can no
  longer clear the mark of a task the first one already requeued.
- `complete_cron_task`: compare-and-set from `STARTED`, cron active-run clear in the unit of
  work, returns whether it applied; `handle_success` honours it for cron tasks. **Fixes R6.**
- `fail_task`, `fail_continuation`, `_save_failure`, `_mark_task_stale`,
  `schedule_retry_task`, `requeue_if_started`, `save_started_task_outcome`: rewritten over
  `transition`/unit of work, no behaviour change.

### 1c. Enforcement

An AST test over `jobbers/` fails if `save_task(` or `stage_save(` is called outside a short
allowlist of functions, each of which writes a task that does not exist yet or is the
transition machinery itself. A future plain status write then has to be justified in the
allowlist.

### 1d. DLQ resubmit (R5)

One path for every entry, decided by the stored record:

- stored and stuck: retried through `transition` (DAG tasks via `_retry_stuck_dag_tasks`);
- stored and not stuck: the entry is stale and removed (a resume or resubmit already ran);
- not stored, standalone task: resubmitted from the DLQ copy, as before;
- not stored, DAG task: **kept**, and reported as not resubmittable (its run's tracking is
  gone, so there is nothing to rejoin). **Fixes R5.**

## Phase 2: one attempt lifecycle (R1, R7)

`TaskProcessor._attempt(task)`, an async context manager used by both `process()` and
`_redo_continuation`. It owns:

- the claim (compare-and-set `SUBMITTED -> STARTED`);
- the heartbeat and `task_in_registry` (so `max_concurrent` counts a redo: **R7**);
- `CancelledError`: user cancel, stale cancel and the shutdown policy, exactly as `process()`
  handles them today, written once;
- the exit rule: the heartbeat is removed only if the attempt wrote a non-`STARTED` status.
  An attempt that leaves by any other route keeps its heartbeat, so the Cleaner's stall check
  finds it. **Fixes R1.**

## Phase 3: a completed task stays completed; what it spawns is cancelled (R2)

Decided: a task that completed before the cancel reached it is `COMPLETED`; the cancel does
not rewrite that. What it would start is cancelled. So `post_process` has no cancelling
shortcut and runs in full (joins, arm close), and the cancel is applied where work is
spawned: `submit_tasks_batch` and `dispatch_fanout` record each task spawned into a
cancelling run `CANCELLED` (stuck, no DLQ entry) instead of queueing it. The run halts where
the cancel caught it, and a resume continues from those tasks. **Fixes R2.**

## Phase 4: systematic tests

- **Crash points.** A test wrapper around the real adapters (FakeRedis and SQLite) that, at
  the Nth awaited store call, raises a `BaseException` and fails every later call too (a
  process that died there: no `finally` gets to write). Each DAG scenario (chain, join,
  fan-out, router) runs once per N, then the Cleaner (stall and frozen-continuation checks)
  and resumes until the run completes. Asserts: the run completes; no task function runs
  again after its result was stored; every successor and collector is submitted exactly once;
  the collector's parents are exactly the arms' terminals.
- **Invariants**, checked after each scenario and offered as a Cleaner audit later:
  every pending task is in flight or stuck; a run is resumable exactly when it has a stuck
  task; the outcome sets match stored statuses; a queue entry exists only for a `SUBMITTED`
  task; a heartbeat exists only for a `STARTED` task.

Hypothesis is not a dependency today; the crash-point sweep is deterministic and does not
need it. A `RuleBasedStateMachine` over the same invariants is a later addition.

## Phase 5: lenient reads (R3), sweep cleanup (R8)

- `QueueConfig` validation stays strict at the API. Adapters load stored rows through a
  lenient path that accepts data written before the stricter rules (a hyphenated name,
  `rate_numerator=0`, partial rate fields), reads "no usable rate limit" as none, and logs the
  queue by name. **Fixes R3.**
- `clean_dag_runs` with `include_in_progress` reports the `SCHEDULED` tasks it deleted, and
  `StateManager.clean` removes their scheduler entries. **Fixes R8.**

## Not in scope

- Splitting `StateManager` into separate services. It follows naturally once phases 1-3
  land; doing it first would be churn without a fix.
- Removing the `redo` flag from post-processing. Phase 3 narrows where it matters; most
  uses stay, because the `-1` ambiguity of fan-in and scope reports is real.
- Context variables for correctness state. `current_task` stays for task code; the unit of
  work is passed explicitly.

## Progress

- [x] Phase 1 (R4, R5, R6). `StateManager.transition` + `_UnitOfWork`; `ALLOWED_TRANSITIONS`
  and the AST allowlist in `tests/test_transitions.py`. Also moved onto it: claim, cancel,
  `requeue_task` (now a compare-and-set from SUBMITTED), the close's saga save, cron
  completion (`complete_task`), the redo's finish (`finish_redo`). Found on the way: a resume
  decided whether to keep a task's scope mark by its status (`CONTINUATION_FAILED`), but a
  redo the Cleaner or a shutdown left `STALLED` has its continuation pending too; it now goes
  by `continuation_pending`. The scope reopen is staged into the requeue's transaction
  (`stage_reopen_scope_task`), so a losing retry clears nothing.
- [x] Phase 2 (R1, R7). `TaskProcessor._running`; a redo's shutdown follows the task's
  `on_shutdown` policy, or fails the continuation when the task's code is not loaded.
- [x] Phase 3 (R2). Spawn-time cancel in `submit_tasks_batch`/`dispatch_fanout`; tests in
  `tests/test_dag_run_cancellation.py` (top-level successor, an arm closing, the last arm's
  collector, a fan-out dispatched during the cancel), each failing on both backends with the
  old early return or without the spawn-time cancel. Found on the way and fixed: a DAG
  cancel cancelled SQL's pre-saved collector (below).
- [x] Phase 4. `tests/test_crash_points.py` sweeps chain, join, fan-out and router scenarios
  on Redis and SQL, and every kill point recovers, after the two fixes below. Its blind spot:
  it hands tasks to `TaskProcessor.process` directly, so a pop is never killed (below).
- [x] Phase 5 (R3, R8). `QueueConfig.from_stored` on every dynamic backend's read path;
  `clean_dag_runs` returns the scheduled tasks it deleted and `StateManager._clean_dag_runs`
  removes their scheduler entries.

## Decisions taken

### A DAG cancel cancelled SQL's pre-saved collector (fixed)

A fan-out saves its collector `UNSUBMITTED` at dispatch, to be submitted when the last arm
closes. SQL lists that record among the run's tasks (Redis does not), so
`request_dag_cancellation` cancels it with the queued tasks (`UNSUBMITTED -> CANCELLED`; its
docstring calls that case "practically unreachable"). The collector is then stuck, and a
resume queues it at once beside the arms it should wait for, so it runs on partial results.
`tests/test_dag_run_cancellation.py` covers it.

Done: the DAG cancel leaves an `UNSUBMITTED` task alone, and does not report it. Nothing is queued
to stop, and if the collector comes due during the cancel, the spawn-time cancel records it
`CANCELLED` then, so it is stuck only when it was actually due. `UNSUBMITTED -> CANCELLED`
leaves `ALLOWED_TRANSITIONS`.

### Found by the crash-point sweep (both fixed)

1. **Killed between the claim and the heartbeat write.** Done: `StateManager.claim_task`
   writes the heartbeat entry first and removes it if the claim loses (unless the task is now
   `STARTED` under another claim).
   Was: The claim (`SUBMITTED -> STARTED`)
   and `update_task_heartbeat` are separate writes. In between, the task is `STARTED` with no
   heartbeat entry, so the Cleaner never stalls it. Options: write the heartbeat entry first
   and drop it if the claim loses (simplest; a lost claim leaves a momentary entry), or stage
   the heartbeat into the claim's transaction (needs a staged heartbeat write on Redis; SQL's
   `heartbeat_at` is a column the save already writes).
2. **Killed between the last close and `mark_dag_run_complete`.** Done: the close that
   empties the pending set writes `complete` itself (Redis/RedisJSON close script, SQL
   `_close_in_session`), gated on no failed outcome; StateManager no longer calls
   `mark_dag_run_complete`.
   Was: The last task's close
   leaves nothing pending, but the run's `complete` status is a separate write after it.
   Options: set the run's status in the close's script/transaction when it empties the
   pending set (the outcome sets are already there to decide complete vs failed), or have the
   Cleaner finish runs with nothing pending whose status is not final.

## Found later

### A worker killed between popping a task and claiming it loses the task (fixed)

Done as a Cleaner check rather than a combined pop-and-heartbeat (which would have meant
polling on Redis, since a blocking pop cannot run inside a script):
`--unclaimed-task-age` requeues a task stored `SUBMITTED` in no queue with a new
`submitted_at`, and the claim is guarded on the `submitted_at` it popped, so a put-back
racing a live claim lets exactly one apply. SQL finds candidates by query; both Redis
backends keep a per-queue sorted set of `SUBMITTED` ids (`TASK_SUBMITTED_IDX`). Tests:
`tests/test_unclaimed_tasks.py`, and contract tests in `tests/adapters/test_task_submit_common.py`.

The original finding:


`get_next_task` takes the task off its queue (`BZPOPMIN` on Redis), and the claim is a
later write. A worker killed in between leaves the task stored `SUBMITTED`, in no queue,
with no heartbeat: no worker will pop it, the Cleaner's stall check never sees it, and a
resume does not see it either (it is not stuck). In a DAG run it also keeps the run "in
progress" forever, so the run is never aged out. Not covered by the crash-point sweep, which
does not go through the queue.


## Saga-mode detection (refactor review issues 1, 2, 4; done)

Found by the post-review refactor sweep. Saga mode had been redefined as "a store that does
not share the task state's datastore connection", but `StateManager` still asked a
different question of the task state ("does it support transactions?"), which every real
task state answers yes. So its saga branches were dead outside the `DummyTaskState`
fixture, and `force_saga` meant one thing for the scheduler/DLQ/cron stores and another for
the DAG-run staging.

- **The queue is detected like every other store.** `TaskSubmitProtocol` has a
  `backend_key`; `_queue_shared` is true when it equals the task state's and `force_saga`
  is off. Otherwise a submit or requeue commits the record `SUBMITTED` and enqueues after
  (a crash in between is a task `--unclaimed-task-age` puts back), and a cancel leaves the
  queue entry for the claim to drop.
- **The task state must support transactions.** `StateManager` raises `TypeError` unless
  it implements `AtomicTaskStateProtocol` and `AtomicDagRunProtocol`. Every
  `_atomic_state is None` branch is gone, with `save_task_if_status`,
  `compare_and_set_status`, `_record_outcome`, `_record_terminal_task_atomic`,
  `_run_schedule_pipeline`, `StateManager.stage_submit_task` and the outcome/close
  fallbacks. `force_saga` now has one meaning: every store but the task state, the queue
  included, is written after the commit.
- **`_UnitOfWork` applies the choice.** It gained `state`, `save_record`, `submit` and
  `commit`; `requeue` and `remove_from_queue` route the queue write. `submit_tasks_batch`,
  `dispatch_fanout`, `record_terminal_task`, cron dispatch, DLQ resubmit and scheduling all
  build a unit of work instead of branching. `submit_tasks_if_new(enqueue=False)` saves the
  records only, for a separate queue.
- **Scheduler dispatch is a `transition` from `SCHEDULED`** (issue 4), with the scheduler
  removal and the requeue in its unit of work; `atomic_dispatch_scheduled` is gone and
  `SCHEDULED -> SUBMITTED` is in `ALLOWED_TRANSITIONS`. It is stricter than before: the old
  dispatch queued any stored status but `CANCELLED`, so a task that had moved on (running,
  say) could be queued a second time. It works on a copy and returns the task as
  dispatched, or unchanged if not.

Tests: `tests/test_separate_queue.py` runs every queue-writing path against the real Redis
and SQL adapters with `force_saga=True` (a DAG to completion, a redone continuation's
create-only submit, a crash between commit and enqueue, a cancelled task's leftover entry,
scheduler dispatch, a retry and a resume). Dropping any of the after-commit enqueues, or the
requeue's outcome forget, fails them. `saga_state_manager` now runs `AtomicDummyTaskState`
with `force_saga=True`.

## Remaining refactor review issues (3, 5, 6, 7, 8, 9; done)

- **6. One DLQ write per stall; one shape for the Cleaner's detectors.** The stall check's
  own `dlq_saga_tasks` list added a second DLQ entry in saga mode on top of
  `_mark_task_stale`'s unit of work. It is gone; the stall check is
  `_mark_stalled_tasks`, and it, `_mark_frozen_continuations` and
  `_requeue_unclaimed_tasks` share `_repair_each` (one guarded write per candidate,
  concurrently). Test: `test_the_cleaner_dead_letters_a_stalled_task_once` in
  `tests/test_separate_queue.py`, which fails against the previous commit (2 adds).
- **7. A lost outcome is carried on the attempt.** `TaskProcessor._outcome_lost` (a set the
  outcome handlers added to and `process`/the redo discarded by hand) is replaced by
  `_Attempt.outcome_lost`. `_running` registers the attempt in `TaskProcessor._attempts`,
  so the cancellation monitor's write reaches it, and every outcome handler returns
  whether its write applied.
- **5. One Redis WATCH/MULTI helper.** `atomic_save_if_status_results` and
  `submit_tasks_if_new` go through `SharedTaskAdapterMixin._watched_transaction`. Tests in
  `tests/adapters/test_redis_task_state.py` land a write between the WATCHed read and EXEC
  on both Redis backends; replacing the retry with a give-up fails 6 of them.
- **3. Cron dispatch is one unit of work.** Its three branches (shared cron store, cron
  store with its own transactions, static) are one path: `_UnitOfWork.cron_dispatched`
  stages the reschedule and active-run marker, or runs them after the commit (in the cron
  store's own transaction where it has one). `_concurrency_guard`/`ConcurrencyStager` are
  replaced by `_previous_cron_run_active`. **Ordering change:** with the cron store on
  another datastore, the run now commits first and the reschedule follows (it used to be
  the reverse), so a crash in between fires the occurrence again rather than silently
  skipping it; the documented guarantee ("fires again, never lost") now holds. The queue
  entry is written before the reschedule. Tests: two cron tests in
  `tests/test_separate_queue.py`, one crashing the cron store after the commit.
- **8. Redis and RedisJSON share their scripts.** The submit, rate-limited submit and
  outcomes scripts are templates in `_shared.py`; each backend supplies its blob write,
  run-meta seed and count write as Lua snippets (`_lua_store_blob`, `_lua_seed_run_meta`,
  `_WRITE_RUN_COUNTS_LUA`), and `stage_register_dag_run` is shared over
  `_stage_seed_run_meta`. The two submit classes are now just constructors over
  `_SharedRedisTaskSubmitBase`, which reads `pack`/`get_task` from the paired state. The
  generated scripts are identical (whitespace aside) to the hand-written ones they replace.
- **9. Dead code.** `mark_dag_run_complete` (protocol, three implementations, two Lua
  scripts, the dummy) is removed; its tests now close the run's last task instead.

## Third code review: findings 1-8 by root cause (done)

Reproduced on Redis and SQL in `tests/test_dag_run_cancellation.py`, `test_continuation_lifecycle.py`, `test_create_only.py` and `test_worker_polling.py` and, for finding 5,
`frontend/src/utils/dagViews.test.js`; every reproduction failed before its fix.

- **A. Post-processing is the framework's own phase (findings 1, 6).** The worker calls
  `StateManager.shield_from_user_cancel` when the task's function returns or raises, and at
  the start of a continuation redo: user and DAG cancels no longer reach it (a STALE cancel
  still does), so a DAG cancel cannot cut a completed task's post-processing short.
  `request_task_cancellation` refuses a STARTED redo. A redo refreshes its own heartbeat
  (`TaskProcessor._keeping_alive`, a third of `max_heartbeat_interval`).
- **B. A run's tasks are the tasks registered in it (finding 2).** SQL's `get_dag_run`
  reads `dag_run_pending`, as Redis reads its pending and closed sets, so the pre-saved
  collector no longer keeps a cancelled run `cancelling`. The DAG page takes as roots only
  parentless top-level tasks no other task's specs name (finding 5, `runRootSpecs`).
- **C. Creating a task never overwrites one (findings 4, 7).** The submit scripts are
  create-only (`TaskAlreadyExistsError`); `StateManager.create_task` is the compare-and-set
  on absence, used by `schedule_new_task`. A resubmit returns the stored task. The API
  binds `TaskSubmission`, and `validate_task` refuses `jobbers__` names.
- **D. A fetch waits at most the poll interval (finding 3).** `--poll-interval` (default
  `DEFAULT_POLL_INTERVAL`, 1s) is `BZPOPMIN`'s timeout and SQL's wait between polls.
- Finding 8: the Plan view's tooltip no longer mentions error paths.

## Fourth code review: findings 1-5 by root cause (done, except 4)

Reproduced on Redis and SQL in `tests/test_create_only.py`, `test_stall_races.py`, `test_dag_submission_rate_limits.py` and `test_heartbeat_lease.py`; every reproduction failed
before its fix, beside control tests that pass either way.

- **A. A guard covers everything its decision read (findings 2, 3).**
  - Finding 2, the leftover of the last round's "creating a task never overwrites one":
    `submit_tasks_batch` is create-only on every call (`submit_tasks_if_new`), and the
    `only_new` flag is gone from it, `submit_in_scope`, `submit_router_choice` and
    `_submit_collector`. A first attempt the Cleaner marked a frozen continuation can still
    be running beside the resume's redo, so neither may overwrite what the other
    submitted. `submit_in_scope` reads first only for tasks in a scope, to skip
    registering one already submitted.
  - Finding 3: the stall write requires the stored heartbeat to be the one judged stale.
    `atomic_save_if_status(_results)` and `transition` take `with_heartbeat`: on Redis the
    read then loads the task's heartbeat score and the queue's heartbeat set is watched
    too (only for this write, since every heartbeat in the queue then makes it retry);
    SQL keeps the heartbeat in the row.
- **B. State written ahead of a step goes when the step is abandoned (findings 1, 5).**
  - Finding 1: a root refused by its rate limit deletes the run's fan-in sets
    (`TaskStateProtocol.discard_dag_run_fan_ins`), in `submit_dag` (only if no root was
    submitted) and in cron's `_dispatch_cron_root_task`.
  - Finding 5: the unclaimed put-back removes the dead worker's heartbeat in its unit of
    work.
  - Residual: a crash between writing a run's fan-ins and its root's refusal still leaves
    them. Rare, and it costs storage only.
- **Finding 4 not reproducible.** Both ways out of `SCHEDULED` (dispatch, and a cancel's
  `_cancel_if_unstarted`) remove the scheduler entry, so a dispatch that loses its
  compare-and-set finds it gone. Only a saga-mode crash between a cancel's commit and its
  removal strands one, and `recover_orphans` already deletes hash entries whose task is
  not `SCHEDULED`. Left for a decision.
