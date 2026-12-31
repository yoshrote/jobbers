# DAG execution, failure and recovery: design record

How a running DAG is tracked, what happens when part of it fails, and how a run is
cancelled, resumed and swept, with the reasoning and the dead ends. For how the code
works now, read [CLAUDE.md](../../CLAUDE.md) ("Task Lifecycle", "Fan-out Arm Scopes",
"Failure Handling"); this file keeps what CLAUDE.md leaves out.

Merged from `arm-instance-scopes.md`, `decision-nodes-review-fixes.md`,
`dag-run-completion-tracking.md`, `dag-cancellation-design.md` and
`dag-resume-design.md`, plus the runtime parts of `router-failure-placeholder-design.md`.
The originals are in git history: `git show 1554f90:.claude/plans/<name>.md`.

Related: [2026-09-29-dag-routing-and-queues.md](2026-09-29-dag-routing-and-queues.md) for routers and queues,
and [2026-09-29-consistency-and-races.md](2026-09-29-consistency-and-races.md) for the transaction and race
work this rests on.

## The direction: failure handling belongs to the task author

**The framework only stops the run, visibly.**

- A task that wants to carry on after an error catches it and returns a result that says
  so. It ends `COMPLETED`, and whatever reads its results (a successor, a collector, a
  router) decides what that means. `Task.is_final_attempt()` lets it re-raise on early
  attempts, so its retry policy still applies. Patterns are in `docs/task-design-guide.md`
  ("Handling failures").
- Every outcome the framework produces (`FAILED`, `STALLED`, `CANCELLED`, `DROPPED`,
  `CONTINUATION_FAILED`, a halted router placeholder) is a **stuck** task. It holds its
  run and its arm, the run reports `failed` or `partial_failure`, and a resume reruns only
  what is stuck. A collector only ever receives parents that ended `COMPLETED`.
- No `TaskResult.outcome` field was added; authors report a handled failure in their
  results. The cost to accept: a caught failure shows `COMPLETED` and never reaches the
  DLQ, so it should be reported in results, logs or metrics if it needs to be seen.

**Why error callbacks went.** They fired for exactly one outcome, an exception in the
task function. They did not fire for stalls, drops, failures before the function ran, or
failures after it finished. Every attempt to make them a recovery mechanism (joins on
error paths, degraded nodes, recovering handlers, "drop the handler's terminal when its
parent is retried") added parser rules and runtime bookkeeping, and produced bugs: a join
fed by a degraded node was sized without it, an error handler routed to the collector did
not recover the run, and a handler shared by two successors ran twice under one id.
Authors who want recovery write it; everyone else gets "a failure stops the run" and
nothing to learn.

## Tracking a run

### Per-run structures, flat key count

Nested fan-out turns a run into thousands of tasks, so every structure is keyed per
`dag_run_id` and the key count stays fixed however wide or deep the run is.

- **The run is complete when its pending set is empty.** This replaced a check that, on
  every completion, loaded every sibling task in the run to see whether all were
  finished: quadratic in the run's size.
- **A task closes out of its run only after its post-processing has registered what it
  spawned.** The old check ran before the dispatcher's arms existed, so a dispatcher that
  looked like the last active task could see the run as finished, and its `cleanup_on`
  could delete records its arms were about to read.
- **Fan-in tracking is two hashes per run** on Redis, not a set pair per collector, so
  nested collectors no longer multiply keys. A predecessor's report deletes its own
  `pending:` field. An earlier version kept a separate "closed" marker and could not tell
  an id that was never a member from one not yet closed, so an unrelated id could
  decrement another join's count. A contract test for an unknown id caught it.
- **The run's last close marks it complete**, in the same script or transaction, gated on
  no failed outcome. A separate completion write after the close was a crash point that
  left an empty run stuck `running`; the crash-point sweep found it.

### Arm-instance scopes

A fan-out's collector used to wait on a fan-in set of **task ids**, the arm terminals
found at dispatch. Anything that changed which task finished an arm had to move that
obligation by hand: `delegate_fan_in` (a protocol method, three adapters, a Lua script),
`propagate_fan_in`, a pre-saved collector carrying delegated callbacks, and an "exactly
one successor claims each obligation" rule. Each was a place routers and nested fan-outs
leaked into join tracking, and each produced bugs:

- a nested fan-out's outer collector never fired, because it was rebuilt from a spec
  captured before delegation;
- a per-item resume released the outer join early;
- what an outer join waited on depended on whether a router failed.

They also cost expressiveness: the parser had to forbid a router inside an arm, and any
work after a nested fan-out.

**The idea:** track completion per arm instance, the way the run already did one level
up. Each arm instance gets a `scope_id`, inherited by everything it spawns. The instance
is complete when nothing in it is pending, and the collector waits on instances, never on
task ids. So no mechanism needs to know *what* a successor is: a chain step, a router's
choice, a placeholder and a nested collector are all just more pending work in the scope.
A nested fan-out keeps its enclosing arm open because its collector is registered pending
in the dispatcher's scope.

Decisions inside it:

- **The top level has no scope.** The run's own pending set already tracks it, so scope
  operations only run for tasks with a `scope_id`.
- **The fan-out's id is its collector's id**, fixed at parse time.
- **A terminal is a task that closed without registering a successor in its scope and
  does not feed an explicit join.** The registrant mark is stored rather than inferred. A
  router that declines makes its parent a terminal under this rule with no special case.
- **Terminals come in item order, then id order.** ULIDs are minted monotonically, one
  item after another at dispatch, and each scope stores its item index so a clock step
  backwards cannot reorder items. `get_tasks_bulk` must answer in request order, which
  `FromParent(many=True)` relies on.
- **The scope close runs at the end of `post_process`, not in `finalize_dag_run_task`.**
  Closing an arm's last task submits the collector, and the collector must be pending in
  the run before that task closes out of the run.
- **Stuck tasks never close out of their scope**, as they never close out of the run, so
  an arm with a failed task holds its collector until a resume. That is what keeps the
  run resumable: the work downstream of the failure has not happened.
- **Registration happens with submission, in one transaction.** Registering after the
  submit let a fast successor close (as a non-member) before it was registered, leaving a
  pending entry nothing removed.
- **No compatibility path.** A tracking-version flag was written at first, then removed
  (with `require_scope_tracking` and its cache): no deployment holds data from an older
  scheme.

### Run outcomes are derived per task, never incremented

A run's `failed`/`completed` counts and its status used to be counters, incremented by
whoever saw an outcome, separately from the status write, and decremented by hand on
resume (`reconcile_dag_run_task_retry`). Three review findings had that one cause:

- a worker's outcome that lost to the Cleaner's `STALLED` was still counted, and its
  retry overwrote `STALLED` and ran the task again;
- the same for a continuation redo that lost to `STALLED`;
- a DLQ resubmit of a DAG task left its run `partial_failure` after the task succeeded.

Now each task has one recorded outcome (Redis sets, the SQL `dag_run_outcomes` table),
and every write rewrites the counts and status from them. A stuck outcome is recorded in
the same transaction as the status write that makes the task stuck, a lost compare-and-set
records nothing, and requeueing a task forgets its outcome. SQL moves the stored counts
by what each write changed, under the locked `dag_runs` row: a full recount made a run's
outcome writes cost the square of its size.

## Continuation failures

Two gaps, found in the first `decision-nodes` review:

- **G1, a failure before the function runs** (bad parameters, a `FromParent` shape error,
  a raising dependency) escaped `process()`. The task was left `STARTED`, with no retry
  and no DLQ entry, until the Cleaner stalled it. Fixed by moving parameter resolution,
  dependency setup and the call into the `try` that handles function errors.
- **G2, a failure after success.** If post-processing raised, the task stayed `COMPLETED`
  with its successors never submitted, only logged and counted, and the run could finish
  `complete` with work missing.

**Decided:** a failure after the function succeeded is materially different from a task
failure, as `STALLED` is, so it gets its own stuck status, `CONTINUATION_FAILED`. A resume
or DLQ resubmit redoes only the continuation and never calls the function again.

- **The function's results are kept, and so is a returned fan-out** (`pending_fanout`).
  Without storing it, a redo could not repeat a dynamic fan-out.
- **Most continuation failures are transient store errors**, so the worker retries inline
  first: 3 attempts, 0.2 s and 1 s apart, each one a redo. The status is still the
  backstop, not replaced by the retry.
- **The redo must be safe to run beside another attempt.** This started as a `redo` flag
  with an "already done?" check before each step. That was wrong, because a first attempt
  can still be running beside a resume's redo. It ended as one create-only spawn step, the
  same for both; see [2026-09-29-consistency-and-races.md](2026-09-29-consistency-and-races.md).
- **A resume must not clear the scope mark of a task whose continuation is pending.** What
  it registered stays registered, and a redo that skips a done step does not mark it
  again, so its close would wrongly record it as an arm terminal. This is decided by
  `continuation_pending`, not by status: a redo that the Cleaner or a shutdown left
  `STALLED` has its continuation pending too.
- **A `-1` from a join or scope close may be this task's own report from another
  attempt**, so it always asks whether the join or collector is due, and submits it
  create-only if so. Otherwise a failure between finishing a fan-out and submitting its
  collector lost the collector.

**Frozen continuations.** A worker killed during post-processing (SIGTERM, OOM, a lost
host) left the task stored `COMPLETED` and pending in its run, with nothing in flight to
notice it. SIGTERM was the common case: `CancelledError` is a `BaseException`, so it
escaped `post_process`'s `except Exception`. The run reported `running`, `resume-check`
said there was nothing stuck, and the sweep eventually deleted it. The fix detects the
frozen state the way the Cleaner detects a stall:

- the worker writes `continuation_pending` with the `COMPLETED` save;
- the close clears it, as a compare-and-set on `COMPLETED`;
- the Cleaner's `--frozen-continuation-age` marks a task still flagged that long after
  completion `CONTINUATION_FAILED`.

The threshold is the framework's, not the task's heartbeat interval: it must exceed the
slowest legitimate post-processing, such as a large fan-out dispatch.

**Post-processing is the framework's own phase.** Once the function returns or raises,
user and DAG cancels no longer reach the task (`shield_from_user_cancel`); only a stale
cancel does. Before that, a cancel could cut a completed task's post-processing short,
leaving it `COMPLETED` and pending. A long redo refreshes its own heartbeat, because it
has no function to call `task.heartbeat()`.

## Cancellation

The first design (on `main`) did three things:

- it cancelled queued and scheduled tasks in bulk;
- it sent one trailing broadcast for running tasks, which covers a task that started
  during the sweep;
- it checked a persisted "cancelling" flag where new work is spawned and where a retry
  happens.

The branch kept that shape and closed its gaps:

- **A completed task stays completed.** A task that finished before the cancel reached it
  keeps `COMPLETED` and runs its post-processing in full: it reports to its joins and
  closes in its arm. What it would spawn is recorded `CANCELLED` (stuck, no DLQ entry)
  instead of queued. "No need to rewrite history as if the cancel had won the race." An
  early return in `post_process` for cancelling runs once skipped the arm close, so the
  collector could never be reached.
- **Mark first, then list.** Listing the run's tasks before marking it missed a task
  spawned in between, and that task ran. Marking checks that the run exists and sets the
  flag in one step, so a run swept mid-request gets no flag that nothing would delete.
- **The flag is read under the spawn's own guard**, not before it. On Redis it is a key
  of its own rather than a run-metadata field: every outcome write rewrites the metadata,
  so watching a field there would have made spawns retry constantly.
- **Nothing goes back into a cancelling run.** Every put-back of a DAG task (a retry, a
  scheduled retry, a `RESUBMIT` shutdown, scheduler dispatch, the unclaimed put-back) is
  guarded on the flag under the status guard, and records the task `CANCELLED` instead.
  The worker's own check, outside any guard, only saves a round trip.
- **A run's tasks are the tasks registered in it.** A fan-out's collector saved at
  dispatch (`UNSUBMITTED`) joins the run only when it is submitted. SQL used to list it,
  so a cancel cancelled it, a resume then queued it beside the arms it should wait for, and
  a cancelled run stayed `cancelling` forever.
- **A cancel request is stored with the heartbeat, then broadcast.** Pub/sub delivers at
  most once, so a worker reconnecting during the broadcast never saw it and ran the task
  to completion. Workers now poll stored requests and run cancel flags every
  `--cancel-poll-interval` seconds.
- **The Cleaner's stall signals the worker** with a `stale` kind of cancel, so a live but
  slow worker frees its slot. The stored status stays `STALLED`, never `CANCELLED`, so
  resume semantics are unchanged. A late completion after a stall is dropped, not applied,
  and counted (`tasks_completed_after_stale`).

## Resume and DLQ resubmit

- **Resume works only on runs not yet swept**: the task records, run index and tracking
  must still exist. `resume-check` says up front whether a run is resumable.
- **`CANCELLED` is treated like any other stuck status.** A run is often in a mixed
  state: some branches failed, then someone cancelled the rest.
- **A resume resets the retry budget** (`retry_attempt = 0`), like re-running a failed CI
  job, and appends a note to the task's errors. It does not clear them.
- **One retry path for resume and DLQ resubmit** (`_retry_stuck_dag_tasks`). Each task
  moves from the stuck status it was read with to `SUBMITTED`, with the scope reopen, the
  requeue and the DLQ removal in the same transaction. Two retries racing (a
  double-clicked resume, a resume beside a DLQ resubmit) requeue it once. The original
  design accepted the double requeue as harmless; it was not.
- **DLQ resubmit decides each entry by the stored record:**
  - stuck: retried;
  - no longer stuck: the entry is removed;
  - missing, standalone task: recreated from the DLQ copy, only if still absent;
  - missing, DAG task: kept and not resubmitted, since its run is gone and the entry may
    be the only record of the failure.
- **A router placeholder is resumed like any stuck task.** Its parent's results are
  already required to survive, since resume requires every task record in the run, so
  nothing was snapshotted onto it.

## Retention and sweeping

The Cleaner has three jobs, and DAGs were bolted onto a design built for single tasks:

1. **Upkeep:** trimming sets and sorted sets, and repairing what a crash left half done.
2. **Bounding history.**
3. **Getting back to a clean slate** for development and testing.

- **A run owns its tasks' records.** The age sweep of finished tasks used to delete a
  `COMPLETED` parent regardless of its run, which could leave a run waiting on a resume
  permanently unresumable. It now skips DAG tasks, and `clean_dag_runs` deletes them with
  their run, only once the run's last task finished before the cutoff. So the resume
  window starts at the failure. On Redis that includes every fan-out's collector, read
  from the run's fan-out list, since a pre-saved collector joins the run's sets only when
  submitted.
- **Tracking has no TTL by default.** It lives exactly as long as the run's index. The
  only remaining way for a join never to fill was its set expiring first, so the expiry
  was removed rather than detected. `fan_in_ttl` stays as an opt-in bound. SQL never
  honoured the TTL, and leaked fan-in rows forever because nothing could find them by run;
  those tables now carry `dag_run_id`.
- **"In progress" is judged by the pending tasks, not the run's stored status.** An
  earlier version kept only runs whose status was `running`, and swept a
  `partial_failure` or `cancelling` run with branches still running.
  `--sweep-in-progress-dag-runs` skips the check, for developer environments.
- **The Cleaner's stall records the failure against the run**, as the worker would have.
  Without it, a run whose worker died reported `running` forever, which with no TTL meant
  never swept.
- **The Cleaner never imports task code.** It used to look up each task's heartbeat
  interval in a registry it never populated, so `--stale-time` stalled nothing.
  `Task.attach_config()` now copies `max_heartbeat_interval` and `dead_letter_policy` onto
  the stored task.
- **Developer resets are separate flags, each going through the normal write paths.**
  - The queue-age flags (`--min-queue-age`/`--max-queue-age`) were removed. On Redis they
    dropped queue entries and left the tasks `SUBMITTED`, never to run, holding any DAG
    run forever. On SQL they deleted task rows of any status.
  - `--cancel-queued-tasks` replaces them, saving each queued task `CANCELLED` through the
    path a DAG cancel uses.
  - `--clear-scheduled-and-dlq` is kept separate from the other flags.

## Known limits, accepted

- A task that hangs with no `max_heartbeat_interval` keeps its run `running` and unswept.
  A heartbeat interval is the documented remedy.
- The two-router decline case in [2026-09-29-dag-routing-and-queues.md](2026-09-29-dag-routing-and-queues.md).
- A single rate-limited root that is refused deletes the run's fan-in sets before raising;
  a crash in between leaves them behind. Rare, and it costs storage only.
- A scheduler entry left by a saga-mode crash between a cancel's commit and its removal
  of the entry. Not reproducible otherwise, and `recover_orphans` already deletes entries
  whose task is not `SCHEDULED`. Left as is (2026-12-29). Raised again by the next
  review as "a dispatch that loses its compare-and-set leaves the hash entry, so
  `DELETE /queues` returns 409": a lost dispatch means a cancel or another dispatch moved
  the task, and both remove the entry, so it is the same saga-mode window. Still left as is.
