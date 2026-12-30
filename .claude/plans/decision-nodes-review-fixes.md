# decision-nodes review: findings and fix plan

## Direction

**Failure handling belongs to the task author. The framework only stops the run, visibly.**

- A task that wants to carry on after an error catches it itself and returns a result that says so
  (e.g. `{"ok": False, "error": ...}`). It ends `COMPLETED`, and whatever consumes its results
  (a successor, a collector) decides what a failure means. Nothing new is needed for this; it
  already works.
- A router that wants a fallback catches the error inside the router and returns the fallback
  candidate. A router that raises, matches no candidate, is ambiguous or isn't registered
  **halts**: a `FAILED` placeholder, DLQ, run resumable. Those failures are code, config or deploy
  bugs, and halting is the right response.
- Every outcome the framework itself produces (`FAILED`, `STALLED`, `DROPPED`, `CANCELLED`,
  `CONTINUATION_FAILED`) holds
  the run: stuck, reported as `failed` / `partial_failure`, resumable. A collector only ever
  receives parents that ended `COMPLETED`.
- **Error callbacks are removed**: `X -.-> E`, `on_error`, `merge(on_error=)`. So is the router
  fallback (`R -.-> D`). `-.->` stops being Jobbers syntax.

Why: error callbacks fired for only one outcome (`FAILED` from an exception in the task function).
They didn't fire for stalls, drops, failures before the function ran, or failures after it
finished. Every attempt to make them a recovery mechanism (joins on error paths, degraded nodes,
recovering handlers) added parser rules and runtime bookkeeping, and produced F1/F5 below. Authors
who want recovery opt in by writing it; everyone else gets "a failure stops the run" and nothing to
learn.

## Findings, and what happens to them

All reproduced with throwaway tests on both `state_manager_real_ta` (Redis) and
`state_manager_sql`, except F4 (Redis adapter only) and G1 (Redis only).

| # | Finding | Disposition |
| --- | --- | --- |
| F1a/F1c | A join fed by a router's degraded node is sized without it, and a fallback rejoining a candidate is rejected. | **Gone**: degraded nodes are removed. |
| F1b | A join that never fills isn't detected. At the top level the run reports `complete` and `J` never runs; in an arm the collector is released with `parent_ids == []`. | With error paths and degraded nodes gone, the parser's existing "mixed predecessors" error stops a dead end being drawn. The other runtime cause, a fan-in set expiring before it fills, is gone too: tracking no longer has a TTL by default (phase 5). **Resolved, phase 5.** |
| F2 | A router declining after a halt and resume reports a different arm terminal than declining inline (`[classify, side]` vs `[side]`). | **Fixed, phase 4.** |
| F3 | Scope tables missing from `TABLE_GROUPS`. | **Fixed**, with a regression test. |
| F4 | A stored hyphenated queue name raises `ValidationError` on every read. | **No action**: existing deployments are out of scope. |
| F5 | An error callback routed back to the collector doesn't recover the run. | **Gone**: by the new direction, recovery lives in the task author's code. |
| D1 | The spec's halt/fall-back table says the placeholder inherits the parent's fan-in. | **Gone**: the table is rewritten in phase 3. |
| G1 | A failure *before* the task function runs (bad parameters, `FromParent` shape error, a dependency raising, `TypeError` from the call) escapes `process()`. The task is left `STARTED` with no retry and no DLQ entry; the Cleaner eventually marks it `STALLED`. | **Fixed, phase 1.** |
| G2 | A failure *after* success (`post_process` raising: callback wiring, store error) leaves the task `COMPLETED` with its successors never submitted. It's only logged and counted. The run can then finish as `complete` with work missing (inferred from `_finish_dag_run_if_terminal`, not yet reproduced). | **Fixed, phase 1b**: `CONTINUATION_FAILED`, redone on resume. |

## Phase 0: drop compatibility machinery -- done

**Done:** the DAG run tracking version (constant, column, Redis/RedisJSON metadata field, Lua
placeholder, `get_dag_run_tracking_version`, `require_scope_tracking` and its cache,
`new_run`, `UnsupportedDagRunTrackingError`, their tests, CLAUDE.md).

**Found, then decided:** removing `_LEGACY_FANOUT_RE` did not make `-->>` "fail as an unknown
edge": the parser had no unknown-edge error, so `A -->> B` (and `---`, `->`, `==o`, `-.-`,
`A & B --> C`) parsed with the edge silently dropped and both ends as roots. **Decided: reject
unknown arrows.** `_reject_unknown_edges` fails any line whose text between recognised edges is
not a bare node id, and any edge-less line containing something arrow-like; `-->>` gets a hint
naming `==>`. `_LEGACY_FANOUT_RE` survives only to choose that hint.


No system is running this code, so nothing has to read data written by an older version. This
removes code before the other phases touch it.

- **DAG run tracking version.** Remove `DAG_RUN_TRACKING_VERSION` (`constants.py`, whose own
  comment says "nothing reads it yet"), the `tracking_version` column and Redis metadata field, the
  `__TRACKING_VERSION__` placeholder substituted into the submit Lua scripts, and
  `get_dag_run_tracking_version`. Also remove `StateManager.require_scope_tracking` with its bounded
  cache and the `new_run=True` special case, and `UnsupportedDagRunTrackingError`. That's 54
  references across 10 modules, plus tests in `test_task_state_common.py`, `test_state_manager.py`
  and `conftest.py`. The scope operations stay routed through `StateManager`; they just stop
  checking a version first.
- **`RouterPlaceholderParams.mode`**: make it required. Its `SIMPLE` default only exists so
  placeholders written before the field existed stay readable.
- **The old fan-out syntax error**: remove `_LEGACY_FANOUT_RE` and its check (decided: it served
  its purpose). `-->>` then fails as an unknown edge; drop its test.
- CLAUDE.md: remove the "tracking_version / one version check" bullet under Fan-out Arm Scopes and
  the "`mode` defaulting to `SIMPLE`" sentence under Router Registration.

Already settled the same way: F3 (tables are created fresh, no `ALTER`) and F4 (no hyphenated
queues exist to migrate).

## Phase 1: failures before the task function runs (G1) -- done

**Done:** `TaskProcessor._call_task_function` holds parameter resolution, dependency setup and
the call, and `process` awaits it inside the try that handles function exceptions; the timeout
still covers only the function. Tests: `tests/test_pre_function_failures.py` (wrong parameters,
a raising dependency, a `FromParent` key the parent did not produce; Redis and SQL). A singular
`FromParent` on a join can't reach the worker: the parser rejects it at submit.


Independent of everything else; do first.

- **G1.** In `TaskProcessor.process`, move parameter resolution (`FromParent`), `DependencyResolver`
  entry and the `function(**kwargs)` call inside the `try` that already handles exceptions, so a
  failure there goes through `handle_unexpected_exception`: `FAILED`, DLQ per policy, heartbeat
  removed, run stuck and resumable. Keep `DependencyResolver.__aexit__` errors (the known
  hard-to-cover lines in `di.py`) on the same path.
- Tests (real backend, per CLAUDE.md): one per G1 cause → `FAILED`, run `partial_failure`,
  resumable.

## Phase 1b: continuation failures get their own status (G2) -- done

**Implemented** as planned, plus four things the plan missed, all found while making the redo safe:

- **Resume must not clear the registrant mark.** `reopen_scope_task` drops it, and a
  continuation-failed task's registrations stay in place (the redo skips them), so without the
  mark its close would record it as an arm terminal although it has a successor. `resume_dag_run`
  skips `reopen_scope_task` for `CONTINUATION_FAILED`; `submit_in_scope(only_new=True)` also
  re-marks the registrant even when it submits nothing.
- **Only-new must also skip scope registration**, not just the submit: re-registering a successor
  that already ran and closed makes it pending again, and its scope never closes.
- **A repeated close loses the collector.** If the failed attempt's close finished the fan-out but
  submitting the collector failed, the redo's close reports `-1`. New
  `TaskStateProtocol.get_scope_fanout` lets the redo ask whether the fan-out is finished. Same shape
  for joins: `get_fan_in_remaining`.
- **A router choice must not re-initialise its branch's joins** when the choice already exists:
  that would reset counts under running tasks. `submit_router_choice(only_new=True)` checks first.

Redo runs the task `STARTED` with a heartbeat (so a dead worker leaves something the Cleaner can
stall), then CAS-saves `COMPLETED` with the marker cleared, or `CONTINUATION_FAILED` again. It does
not need the task's code. Known gap: SQL cannot lock a row that does not exist, so two concurrent
redos submitting the same brand-new id can both submit it; that needs two predecessors of one join
redone at the same moment. The optional inline retry was not done. Tests: `tests/test_continuation_redo.py`
(Redis and SQL, through `TaskProcessor.process`), contract tests in `test_task_state_common.py`.

**Original plan:**

**Decided:** a failure *after* the task function succeeded is materially different from a task
failure, the same way `STALLED` is, so it gets its own status. Resuming redoes only the
continuation, never the function.

The *continuation* is everything `post_process` does with a completed task's stored results:
chain successors, fan-in reports, fan-out dispatch and router selection. Routing stays inline in
the `TaskProcessor`, not queued as its own task; it is one phase of the task that produced the
results. That avoids queueing a task just to sort another task's results. (A router *failure* is
still the halt placeholder, not a continuation failure: `RouterError` doesn't escape
`post_process`.)

### Status

- Add a new `TaskStatus` value, `CONTINUATION_FAILED`. Results are kept,
  and the error is appended as today (`post_process failed: ...`).
- It is in `terminal_statuses()` and `stuck_statuses()`, so it never closes out of its run or
  scope, holds the run (`failed` / `partial_failure`, counted like `STALLED`), and is resumable.
- DLQ per the task's `dead_letter_policy`, like `FAILED`.
- `_handle_post_process_failure` sets it, replacing today's "log, count, leave `COMPLETED`".
  `finalize_dag_run_task` must then treat it as stuck (no close).
- Lifecycle diagram (CLAUDE.md), `StatusBadge`, `openapi.json`.

### Resume and replay redo only the continuation

- `resume_dag_run` / DLQ resubmit requeue the task as usual. The worker sees a task whose
  continuation is pending (status on entry, or a stored marker if the status has been reset to
  `SUBMITTED` by the requeue). It **skips the function** and runs `post_process` on the stored
  `results`, then finalises as `COMPLETED`.
- `dynamic_fanout` (a `TaskResult.fanout` returned by the function) is not in `results` today. It
  must be persisted with the task, or a continuation retry can't redo a dynamic fan-out.

### The continuation must be safe to redo

A continuation that failed partway may already have submitted some successors. Redoing it must not
duplicate them. **Today `submit_task` does not dedupe an existing id; it sets the task back to
`SUBMITTED`.** So:

- **Successors with pre-assigned ids** (chain, router choice, collector): submit only if the
  stored task is absent or `UNSUBMITTED`; otherwise skip. That needs a conditional submit on the
  task-submit adapters (Lua `EXISTS`/status check in Redis; `INSERT … ON CONFLICT DO NOTHING` or a
  status-guarded update in SQL). Add a contract test.
- **Fan-in reports**: removing the predecessor from the set is already idempotent.
- **Scope registration** (`register_scope_tasks`): verify that registering an id twice is a no-op
  on both backends. Members are keyed by `(scope_id, task_id)`, so it should be.
- **Fan-out dispatch**: arms get freshly minted ids, so a redo would dispatch a second set. Key the
  dispatch on the fanout id (the collector's id, unique per dispatcher instance): if
  `init_fanout` finds it already recorded, the arms were already submitted, so skip it. If the
  failure was *between* `init_fanout` and arm submission, that leaves no arms. So record "arms
  submitted" after submission, or submit arms and `init_fanout` in one transaction on atomic
  backends.
- **Router choice**: routers are pure, so re-running on the same stored results picks the same
  candidate. Its submission is then covered by the pre-assigned-id rule.

### Retry inline before giving up (done)

Most continuation failures will be transient store errors. Once redoing is safe, `post_process`
can retry a small fixed number of times with a short backoff before setting the status. Cheap, and
it saves an operator resume for a blip. It's not a substitute for the status.

### Tests (real backends)

- Make `post_process` raise after the first successor is submitted (patch the second
  `submit_in_scope` / `submit_task`). Check the status, that the run is held, and the DLQ entry.
  Resume, and check the function is **not** called again, the first successor is not re-run, and
  the rest are submitted exactly once.
- The same with a fan-out dispatcher (failure after `init_fanout`): resume, and check one set of
  arms and one collector.
- The same with a router parent (routing is re-run on stored results, same choice).

## Phase 2: support authors handling their own failures -- done

`Task.is_final_attempt()` (`not should_retry()`), reached as `get_current_task().is_final_attempt()`;
"Handling failures" in `docs/task-design-guide.md`; real-backend test in
`tests/test_handled_failures.py`.


- `Task.is_final_attempt()` (or a property): true when `should_retry()` would be false, so a task
  can re-raise retryable errors on earlier attempts and catch them only on the last one, keeping
  its retry policy. Reachable from the task context (`jobbers.context`).
- Docs: a "Handling failures" section in `docs/task-design-guide.md` showing:
  - a task returning an outcome on its last attempt;
  - a collector sorting parents by that outcome (`FromParent(many=True)` lists, or
    `parent_results()`);
  - a router with an internal fallback (`try` / `except` → return the fallback candidate).

  Note the costs: a caught failure doesn't reach the DLQ and shows `COMPLETED`, so report it in
  results (and logs or metrics) if it needs to be visible.
- **Decided: no `TaskResult.outcome` field.** Authors report a handled failure in their results.

## Phase 3: remove error callbacks and the router fallback -- done

Built as listed below. Two details the list did not say:

- A placeholder that completes (a resume that routed) now leaves the rhombus router-purple in both
  the backend generator and `dagViews.js`, rather than the old amber `degraded`.
- `-.->` gets its own hint in the unknown-edge error ("There are no error edges...").


Inventory from a grep of `error_callback|ErrorCallback|on_error|post_process_error|generate_error_callbacks|fired_by|reopen_scope_task`
(roughly 200 hits across 14 files, plus tests).

#### Parser (`jobbers/utils/mermaid_dag.py`)

- Drop `-.->` from the edge tokenizer. It then fails like any other unknown edge, with no
  migration message needed.
- Remove `error_map`, error-path branch tagging, the leaf `ErrorCallback` (`DAGNode.on_error`)
  handling, the degraded-node rules, and the `degraded` classDef in rendering.
- Branch tagging remains for router candidates only. "Mixed predecessors" stays a parse error (now
  only router branch + unconditional).

#### Models (`jobbers/models/dag.py`, `task.py`)

- Remove `ErrorCallback`; the `error_callback` field on `SimpleCallback`, `FanInCallback`,
  `DynamicFanOutCallback` and `RouterCallback`; `RouterCallback.degraded_callback`;
  `DAGNode.on_error` and `merge(on_error=)`; and `Task.generate_error_callbacks()`.
- Remove `DagRunStatus.DEGRADED`. Precedence goes back to `failed > partial_failure > complete > running`.
- `RouterPlaceholderParams`: drop anything used only for the fallback shape. A placeholder is
  always `FAILED`.

#### Runtime (`task_processor.py`, `state_manager.py`, `system_tasks.py`)

- Remove `post_process_error` and its call, the fall-back branch of `_handle_router_failure`, and
  `record_terminal_task(outcome="degraded")`. `_record_halt_placeholder` becomes the only path.
- `submit_in_scope`: drop `fired_by`. `reopen_scope_task` keeps clearing the registrant mark and
  loses the "drop handler terminals" half.
- Keep `parent_errors()` as a debugging aid. Update its docstring: a parent is always `COMPLETED`
  when its child runs, so it returns errors from that parent's earlier, retried attempts.
- Metrics: remove `router_fallbacks`. `router_failures` now always means "halted".

#### Storage

- Remove `degraded_count` (`dag_runs`, Redis run metadata, and the precedence logic in every
  `get_dag_run`).
- Remove the `fired_by` columns (`dag_scope_members`, `dag_scope_terminals`), the Redis
  `fired_by` bookkeeping in `_shared.py`, and that part of the reopen Lua script.
- Removed fields and columns are simply deleted. There are no legacy readers (see phase 0).

#### API and frontend

- `task_routes.py`: drop `error_callback` traversal in registry validation.
- `frontend/src/utils/dagViews.js` (+ test): drop error edges and degraded styling.
- Regenerate `openapi.json` (callback schemas lose fields, `DagRunStatus` loses `degraded`).

#### Tests

- Delete the error-callback, degraded and recovering tests. Many are in
  `tests/test_fanout_arm_processing.py` (`ERROR_IN_ARM`, `JOIN_ON_ERROR_PATH` and the resume/terminal
  ones), `tests/utils/test_mermaid_dag.py` and `tests/utils/test_mermaid_router.py`.
- Add one parse-error test: `-.->` is rejected.

#### Docs

- `docs/mermaid-dag-spec.md`: operator table, router failure section (halt only), parse-error table.
- `docs/dag-composition.md`: remove the error-callback sections. Rewrite "When an arm fails" as
  "the arm holds until resumed; to carry on past a failure, handle it in the task" and link to
  phase 2's section.
- `docs/task-definition-reference.md`: remove `on_error` references; reword `parent_errors()` as debugging.
- CLAUDE.md: Router Failure Handling (halt only; no `degraded_callback` vs `error_callback`
  distinction); Fan-out Arm Scopes (no error-path conditionality, no handler terminals); remove the
  `DEGRADED` paragraph and `router_fallbacks` from the metrics table; add the failure-handling
  direction above.

## Phase 4: rerun-router terminal (F2) -- done

Built as below. To compute the flag, `TaskProcessor._run_routers` runs all of a parent's routers
first and writes their placeholders after, so a placeholder can see whether another router chose.
One case stays approximate: two routers on one parent that both halt, where one later resumes and
chooses while the other resumes and declines. The decliner reports the parent as a terminal; an
inline run would not have. Which way the other router goes is unknowable when the flag is written.
**Accepted as is (2026-12-28).** The collector gets the parent's result as one extra input. The
alternatives, deciding at the last placeholder's close (per-parent counting on Redis and SQL) or
rejecting two routers on one node inside an arm at parse time, were declined unless the shape turns
up in a real diagram.
Test: `test_a_resumed_router_that_declines_ends_the_arm_as_an_inline_decline_would`.


Smaller after phase 3, since only the halt shape exists.

- Add a required `parent_is_terminal_on_decline: bool` to `RouterPlaceholderParams` (no default:
  there are no old placeholders to read), set by
  `build_router_placeholder`: true only when the parent spawned no other in-scope successor and
  feeds no join.
- `_close_in_scope`: for `RERUN_ROUTER_TASK`, substitute the parent as the terminal only when the
  router declined and the flag is set.
- The flag is needed because storage can't tell the cases apart: the halt placeholder's
  registration marks the parent as a registrant either way.
- Test: an arm with `X --> R; X --> S`; inline decline and halt-resume-decline give the same
  `collect.parent_ids`, with and without the sibling.

## Phase 5: unfilled-join safety net (F1b) -- done, by removing the TTL

The only way left for a join to never fill was its fan-in set expiring first. Rather than detect
that, the expiry is gone:

- `fan_in_ttl` defaults to `None`. Fan-in and scope tracking live exactly as long as the run's
  index, and the Cleaner's `clean_dag_runs` (`--completed-task-age`) deletes them together. The
  per-run keys already gave a non-scan way to find them from the `dag-runs` zset.
- `clean_dag_runs` skips any run with a pending task still active (`SUBMITTED` / `STARTED` /
  `SCHEDULED`; `dag_run_in_progress` in `models/dag.py`), so in-flight tracking is never swept.
  It goes by the pending tasks, not the run's stored status: an earlier version kept only runs
  whose status was `running`, which swept a `partial_failure` or `cancelling` run with branches
  still running. Once nothing is in flight (only stuck tasks, an `UNSUBMITTED` pre-saved
  collector, or pending ids with no blob) the run is waiting on an operator and ages out.
- The Cleaner's `--sweep-in-progress-dag-runs` (`clean_dag_runs(include_in_progress=True)`) drops
  that check, for developer environments with abandoned runs.
- SQL never honoured the TTL, but leaked `task_fan_in` / `fan_in_anchors` rows forever (nothing could
  find them by run). Both tables now carry `dag_run_id` and are deleted with the run. (`create_all`
  does not add the column to an existing table; phase 0 drops compatibility with older data.)
- `fan_in_ttl` remains as an opt-in upper bound. On Redis, "no expiry" is written as an effectively
  infinite TTL, so the existing NX/GT extend-only rule covers runs that mix set and unset ttls. A
  resume refreshes with `ttl=None`, lifting any bound.
- `FAN_IN_TRACKING_EXPIRED` and `dag_run_fan_in_alive` stay, reachable only with an opt-in TTL.
  An unfilled join in that case is the documented consequence of choosing the bound.

- The Cleaner's stall path now records the `failed` outcome against the run, as
  `finalize_dag_run_task` would have if the worker had survived. Before, a run whose worker died
  reported `running` forever, which would now mean it is never swept. (Since the per-task outcome
  change below, it is staged with the `STALLED` write itself, and there is no reconcile left to
  undo a missing increment.)

Known limit: a run whose task hangs with no `max_heartbeat_interval` stays `running` and is never
swept. Heartbeats are the documented remedy: a stalled task records a failure, so the run then
ages out normally.

## Review follow-up: findings 1-6 -- done

A code review of the branch found six problems, each reproduced in
`tests/test_review_repros.py` on Redis and SQL (since split by topic, into `tests/test_router_reruns.py`, `test_stall_races.py`, `test_dag_run_sweep.py`, `test_dag_resume_and_dlq_resubmit.py`, `test_continuation_lifecycle.py`, `test_mixed_backends.py` and `test_migrations_runner.py`). Findings 2, 3
and 6 had one cause: a run's `failed`/`completed` counters were incremented by whoever saw an
outcome, separately from the status write, and decremented by hand on resume.

- **2.** A worker outcome (failure, cancel, shutdown, retry) that lost to the Cleaner's `STALLED`
  was still counted, and a retry overwrote `STALLED` and ran the task again.
- **3.** The same for a continuation redo that lost to `STALLED`.
- **6.** A DLQ resubmit of a DAG task left its run `partial_failure` after the task succeeded, and
  a DLQ entry left behind by a resume could run a completed task again.

The fix replaces the counters with per-task outcomes (Redis sets, SQL `dag_run_outcomes`) from
which the counts and status are rewritten on every write; records a stuck outcome in the same
transaction as the compare-and-set status write (`StateManager._save_if_status`); makes retries
compare-and-set on `STARTED`; forgets a task's outcome when it is requeued; and gives resume and
DLQ resubmit one retry path (`_retry_stuck_dag_tasks`). `reconcile_dag_run_task_retry` is gone.
See "DAG run outcomes" in CLAUDE.md.

Findings 1, 4 and 5 were fixed separately:

- **1.** A `jobbers__rerun_router` task is safe to run again (a SIGTERM after it acted leaves
  it `STALLED` for another resume): a simple rerun submits its choice `only_new`, and a
  per-item rerun skips the dispatch if the fan-out's collector already has a record. Resume
  now removes a requeued task's DLQ entry in the requeue's transaction, so a resumed task no
  longer reads as a permanent failure. Clearing a rerun task's registrant mark on resume was
  checked and is harmless: a rerun task never reports itself as a terminal.
- **4.** Redis's `clean_dag_runs` also reads `DAG_RUN_FANOUTS` and deletes each fan-out's
  collector record; a collector saved at dispatch joins the run's sets only when submitted.
- **5.** `run_migrations` brings an existing table up to date in place
  (`_upgrade_existing_tables`): adds missing columns (each new column must be nullable or have
  a server default) and indexes, and raises `SchemaMismatchError`, changing nothing, for what
  it cannot fix by adding.

Two older problems found while fixing these, reproduced in the same file:

- **7.** (Fixed.) A SIGTERM while a completed task's
  post-processing runs: the `CancelledError` escapes `post_process`, which only catches
  `Exception`. The task stays stored `COMPLETED`, pending in its run, never closed; its
  successors are never submitted. The run reports `running`, `resume-check` says
  `no_stuck_tasks`, and the sweep eventually deletes it, since a `COMPLETED` pending task is
  not active. Fixed by detecting the frozen state, like a stall: the worker saves
  `continuation_pending` (and `pending_fanout`) with the `COMPLETED` write, and
  `finalize_dag_run_task` clears them in the transaction that records the outcome and closes
  the task, which is now a compare-and-set on `COMPLETED`. The Cleaner's
  `--frozen-continuation-age` marks a task still flagged past the threshold
  `CONTINUATION_FAILED` (`_mark_frozen_continuations`, compare-and-set on `COMPLETED` with the
  flag still set), so a resume redoes only the post-processing. A slow worker that finishes
  afterwards cannot close it; it counts `tasks_completed_after_stale`. Tests:
  `tests/test_frozen_continuations.py`.
- **8.** (Fixed.) Mixed backends in atomic mode. `StateManager` staged a scheduler's or DLQ's
  writes into the task state's transaction whenever the store implemented its Atomic
  sub-protocol, without checking they shared a datastore, so with SQL task state and a Redis
  DLQ or scheduler (or the reverse) `fail_task`, DLQ resubmit and `schedule_retry_task`
  raised. `FORCE_SAGA_MODE` did not help: it only cleared the unused `_atomic_mode` flag. Now
  `_atomic_scheduler`/`_atomic_dlq` are set only when their `backend_key` equals the task
  state's (as `_atomic_cron` already was) and `force_saga` is off; otherwise each write path
  takes its saga branch for that store, and `_save_if_status` runs `saga_extra` after an
  atomic save too.

## Decisions

- Failure handling is the task author's; error callbacks and the router fallback are removed.
- No compatibility with older stored data (phase 0).
- A continuation failure is its own status; resume redoes only the continuation (phase 1b).
- The old `-->>` friendly error is removed.
- `parent_errors()` is kept for debugging.

## Open questions

1. ~~**Phase 5 (expired joins)**~~: resolved by defaulting `fan_in_ttl` to off (see phase 5).
2. ~~**`TaskResult.outcome` (phase 2)**~~: decided, not added.
3. ~~**The new status's name**~~: decided, `CONTINUATION_FAILED`.
4. ~~**Phase 1b's inline retry**~~: done. `TaskProcessor._post_process_retrying`: 3 attempts in
   all, 0.2s and 1s apart, every retry a redo (`redo=True`). Counted in `continuation_retries`.
   Tests: the inline-retry section of `tests/test_continuation_redo.py`.
5. ~~**Single-task cancel of a queued DAG task**~~: done. `request_task_cancellation` now goes
   through `_cancel_unstarted`, which records the task against its run.
6. ~~**`request_task_cancellation`'s saga branch**~~: resolved by the cancel/pickup
   compare-and-sets. A worker claims a popped task by saving it `STARTED` only if it is still
   stored `SUBMITTED` (`StateManager.claim_task`); every cancel saves `CANCELLED` only if the
   task still has the status it was read with (`_cancel_if_unstarted`), and on losing re-reads
   and signals it. The leftover saga queue entry is now harmless: its worker fails the claim.
   The same race existed on every atomic backend: a pop between cancel's read and its write
   left the task running, reported cancelled, with no signal sent. Tests:
   `tests/test_cancel_claim_race.py` (Redis and SQL).
7. ~~**A stall-discarded result still runs `post_process`.**~~: fixed. When `handle_success`'s
   compare-and-set from `STARTED` fails, `process()` returns without post-processing or closing
   the task out of its run. Test: `tests/test_stalled_result_discarded.py`.
