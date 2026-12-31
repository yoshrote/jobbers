# Consistency and races: what the decision-nodes reviews taught

The storage and concurrency work behind the DAG features: the race classes that kept
recurring, the structure that removed each one, and the backend, performance and testing
lessons picked up along the way. For how the code works now, read
[CLAUDE.md](../../CLAUDE.md) ("Failure Handling", "Adapter Architecture",
"Testing"); this file keeps the reasoning and the history.

Merged from `state-transition-refactor.md`, `idempotent-spawn-and-heartbeat-lease.md` and
`stale-task-cancellation-design.md`, plus the review findings recorded in
`decision-nodes-review-fixes.md` and the performance and complexity reviews done in
conversation. The originals are in git history:
`git show 1554f90:.claude/plans/<name>.md`.

Related: [2026-09-29-dag-execution-and-failure.md](2026-09-29-dag-execution-and-failure.md) for the DAG
behaviour these guarantees serve.

## The race classes, and what removed each

The branch had nine review rounds. Most findings in each round were a new instance of
an old class, because the earlier fix lived in one call site and nothing stopped the
next site repeating the mistake. What finally worked each time was a structure that makes
the mistake hard to write, not another spot fix.

| Class | Typical instance | Structure that removed it |
| --- | --- | --- |
| A status write that does not compare-and-set on the stored status | A retry overwrote the Cleaner's `STALLED` and the task ran twice; a resume and a DLQ resubmit both requeued one task; a cancel racing a pop left the task running but reported cancelled | `StateManager.transition`: every status change is a compare-and-set listed in `ALLOWED_TRANSITIONS`, and an AST test fails on any other record write outside a short allowlist |
| Writes to other stores decided by hand at each call site | A stall wrote its DLQ entry twice in saga mode; a sweep left scheduler entries behind | `UnitOfWork`: the one place that stages a companion write into the task state's transaction or runs it after the commit |
| A second copy of the attempt lifecycle | A cancelled redo stayed `STARTED` with its heartbeat removed; a redo did not count against `max_concurrent` | `TaskProcessor._running`, shared by a first attempt and a redo |
| An early return that skips bookkeeping | A cancelling run's early return skipped the arm close, so the collector was never reached | `post_process` has no shortcuts; a cancel is applied where work is spawned |
| A check done in a read before the write it guards | A fan-out dispatched twice, resetting a running collector; a router branch's join counts reset under it | `transact_on_records` and `StateManager.spawn`: read under the guard, plan, commit only if nothing changed |
| A fact read or written in a different step from the write that depends on it | A spawn read the cancel flag before its transaction; run membership was written after the commit; a cancel checked the run existed, then set the flag | Read the fact under the same guard (the cancel flag, membership staged with the record, a check-and-mark script) |
| Counters moved by whoever saw an event | A lost outcome was still counted; a resumed task stayed counted as failed | Outcomes recorded once per task; counts derived from them |
| State written before a step and not removed when the step is abandoned | A rate-limit refusal left a run's fan-in sets; a lost claim left a heartbeat | Do the step in one transaction (a DAG is submitted whole); create the lease inside the claim |
| One value stored in two places | The heartbeat was in the SQL row and overwritten by every record save, while Redis kept it outside the record's guard | One owner: the heartbeat lives only in the lease |

## Rules of thumb for new code

- **Every status change goes through `transition`.** If a write cannot be a
  compare-and-set, its allowlist entry has to say why.
- **A guard covers everything its decision read.** If the decision read the heartbeat,
  the cancel flag or `submitted_at`, the write must require it unchanged. The stall write
  requires the stored heartbeat to be the one judged stale, so a worker that heartbeats in
  between keeps its task.
- **There is no "first attempt" premise.** Any step may run beside another attempt of the
  same step (a frozen continuation still running beside a resume's redo), so no step may
  check "already done?" with a read outside its write.
- **Creating never overwrites.** A creation is a compare-and-set on absence; a retried
  request returns the stored task. On SQL that is a plain insert, and a duplicate key
  reruns the plan from a fresh read (capped at 5 attempts).
- **Markers make a multi-record step all-or-nothing.** For example, a fan-out's collector
  record is proof the whole dispatch happened. They come from `jobbers/spawn_markers.py`,
  never from the call site: a placeholder written with no markers once landed beside a
  choice another attempt had submitted.
- **When a compare-and-set loses, decide again from a fresh read** with the same rules,
  never a hand-written second copy of them for "it moved on" (`request_task_cancellation`).
  A retry is the exception: the loser leaves the task alone, because a task stuck again by
  then is a new failure nobody has looked at.
- **Companion writes are staged with the record, or recorded to be redone.** Never write
  them "after" with nothing to catch a crash in between.
- **What a task carries must not be written by whoever happens to hold a copy.** Records
  carry no heartbeat and no cancel request.
- **Derived values are rewritten from their source**, never incremented.

## Atomic mode and saga mode

- **A store joins the task state's transaction only when it shares its datastore
  connection** (`backend_key`). A Redis `MULTI` covers one server, and a Redis pipeline and
  a SQL transaction cannot hold each other's writes. The first version checked only
  whether a store implemented its Atomic sub-protocol, so mixed backends (SQL task state
  with a Redis DLQ or scheduler) raised on `fail_task`, DLQ resubmit and scheduled retries.
- **The task state must be transactional** (`TypeError` otherwise). Saga mode had been
  redefined per store while `StateManager` still asked the task state "do you support
  transactions?", which every real task state answers yes. So the saga branches were dead
  outside a test double, and `force_saga` meant different things in different places. Now
  the queue is decided like every other store, and `force_saga` has one meaning: every
  store but the task state is written after the commit.
- **Saga ordering: the task record first, then everything else**, so a crash leaves a
  record the Cleaner or a resume can act on. Each after-commit write has a backstop:
  - a lost enqueue is an unclaimed task, put back by `--unclaimed-task-age`;
  - a lost scheduler or DLQ add is recorded in the transaction as a `PendingSagaWrite`,
    cleared by token once it ran, and redone by `--saga-write-age`. Before that, a crash
    left a task `SCHEDULED` that was never dispatched, or failed and missing from the DLQ;
  - a lost removal only leaves an entry its reader drops.
- **Cron dispatch commits the run before rescheduling**, so a crash in between fires the
  occurrence again rather than skipping it. The documented promise was "fires again, never
  lost"; the old order broke it.

## Claims, leases and the Cleaner

- **The pop-to-claim gap.** A pop takes the task off its queue and the claim is a later
  write, so a worker killed in between left a task `SUBMITTED` in no queue, which nothing
  would ever run. A combined pop-and-claim was rejected, because a blocking pop cannot run
  inside a script, which would have meant polling. Instead the Cleaner puts such a task
  back, and both the put-back and the claim are guarded on the `submitted_at` they read,
  so exactly one applies. Redis keeps a per-queue sorted set of `SUBMITTED` ids so the
  Cleaner does not scan.
- **The heartbeat is a lease.**
  - It is created only by the claim, in the claim's transaction. The first fix, writing
    the heartbeat first and removing it if the claim lost, needed a compensating write and
    a re-read.
  - Beats only refresh an existing lease, so a beat that lands after the task finished
    cannot recreate one.
  - Every write that takes a task out of `STARTED` ends the lease in the same transaction.
- **A stall is authoritative.** Once the Cleaner writes `STALLED`, a late completion from
  a worker that was only slow is dropped and counted, not applied; recovery is a resume.
  The Cleaner's own `STALLED` write was at first unconditional too, and could overwrite a
  real outcome that landed between its scan and its write. That is the mirror image of the
  bug the stall work set out to fix.
- **The Cleaner's checks share one shape** (`_repair_each`): find candidates, make one
  guarded write per candidate, and count what applied.

## Backend lessons

**Redis**

- One helper for compare-and-set (`_watched_transaction`): `WATCH`, read, decide, stage
  after `MULTI`, and retry from the read on `WatchError`. Two loops written by hand had
  drifted from it.
- **Watch narrowly.** Run metadata is rewritten by every outcome, so the cancel flag got a
  key of its own. The stall write watches a queue's whole heartbeat set, so it alone pays
  for retries on every heartbeat in that queue.
- **Never block forever.** `BZPOPMIN` with timeout 0 waited on a snapshot of the queue
  list, and an idle worker once took a task from a queue paused while it waited. Fetches
  now wait at most `--poll-interval`.
- **`EXPIRE NX` on a persistent key shrinks it.** "No expiry" is written as an effectively
  infinite TTL, so extend-only rules still hold.
- **Pub/sub delivers at most once.** Anything that must arrive is stored and polled too.
- **redis-py can swallow a cancel on Python 3.11.** A cancel landing inside a pub/sub call
  wrapped in a timeout came back as that timeout, which a read reports as "no message":
  about one cancel in twenty was lost, and the cancelled listener read on forever (a
  worker's shutdown cancels it, so the shutdown could hang; a full Postgres run hung on
  its test twice). A blocking read alone did not fix it: the cancel was already lost
  during the subscribe. Each pub/sub loop now raises a cancel still pending on its task
  (`Task.cancelling()`) after every redis-py call (`_raise_if_cancel_pending`), and the
  listener's reads wait up to a second rather than polling every 10 ms.

**SQL**

- **An absent row cannot be locked.** Two creators of one new task are serialised by
  locking the run's `dag_runs` row as an anchor, and the primary key decides between them.
  A creator acting on a stale "absent" read used to overwrite with an upsert.
- **One lock order:** task rows in id order, then `dag_runs`. The first spawn primitive
  locked `dag_runs` first, the reverse of every status change: a deadlock on Postgres.
  SQLite has no row locks, so only the Postgres run showed it.
- **SQLite and transactions.** The `aiosqlite` driver sends no `BEGIN` before a
  `SAVEPOINT`, so a savepoint that ran first opened the transaction and committed it on
  release. A killed fan-out dispatch kept its collector's record, and the resume skipped
  the fan-out. Every engine now comes from `create_sql_engine`, which sends
  `BEGIN IMMEDIATE` itself. It has to be immediate: under a deferred `BEGIN`, two
  transactions that each read then write had SQLite refuse one with `database is locked`.
  `:memory:` gave every session one shared connection, so tests moved to a file per test.
- **Close what you open on every exit, `BaseException` included.** A batch whose read
  raised leaked its connection.
- **`create_all` never alters tables.** `_upgrade_existing_tables` adds missing columns
  and indexes, so a new column must be nullable or have a server default. Every new table
  must be in `TABLE_GROUPS`, or it is never created outside tests.

## Performance lessons

The aim is that a run's per-task cost stays flat as the run grows.

- **Quadratic paths found and removed:**
  - every completion loading every sibling to check for completion;
  - every outcome write recounting the run on SQL.
- **Scans over all retained history replaced by indexes of the rows that matter:**
  - frozen continuations, through a flagged-only zset on Redis and a three-column index on
    SQL. With two columns, SQLite picked between it and the status index at random;
  - unclaimed tasks, through a per-queue `SUBMITTED` zset.
- **Round trips independent of fan-out width.** Records are read in one call (`MGET`,
  `JSON.MGET`, `IN (...)` in chunks of 500), and consecutive inserts are merged into one.
  A 10-arm fan-out used to cost 24 Redis round trips or 160 SQL statements; it now costs
  3 or 6 whatever its width (`tests/adapters/test_scaling.py`).
- **Kept by choice:** every outcome and close of a run locks its single `dag_runs` row on
  SQL, which serialises a run's tasks. The close's mutex and the lock order rely on it.
- **Still open:**
  - Redis `clean_terminal_tasks` reads every key one at a time;
  - a Redis compare-and-set costs three round trips per task.

## Testing lessons

- **A test double proves calls, not atomicity.** Several shipped races had only
  `Dummy*` coverage. Anything touching ordering, idempotency or races needs a test on a
  real backend; the double is not made protocol-complete instead.
- **The double must copy on read.** It once returned the stored object itself, so the
  Cleaner's in-memory mutation corrupted the compare-and-set it was testing. Real backends
  deserialise a new object per read.
- **Reproduce first, fix by root cause, then undo-check.** Every finding got a test that
  failed before its fix. Then each fix was switched off in turn to confirm its test fails,
  beside control tests that pass either way. Twice a first reproduction passed against the
  old code too, and had to be rewritten.
- **The crash-point sweep** (`tests/test_crash_points.py`) kills a scenario at every awaited
  store call in turn, with every later call failing too, then runs the Cleaner and resumes
  to completion. It checks that no function runs twice and that every successor and
  collector is submitted exactly once. It found:
  - the gap between the claim and the heartbeat;
  - the gap between the last close and the completion write;
  - the SQLite savepoint bug.

  Its blind spot is the queue: it hands tasks to the processor directly, so the
  pop-to-claim gap needed its own test.
- **Run the SQL tests on Postgres too** (`JOBBERS_TEST_SQL_URL`). Only Postgres has row
  locks, and the lock-order deadlock showed up only there.
- **fakeredis cannot replace the real Redis Stack** (checked with 2.42.1). It has no
  RediSearch, and on RESP3 it returns redis-py 8's reply shapes differently (`ZPOPMIN`
  comes back flat).
- **Watch for clock-tick flakes.** A 1 µs age with a strict `<` comparison misses a record
  written in the same tick. `test_a_lost_scheduled_retry_is_redone_by_the_cleaner[redis]`
  still has this.

## Review history

| Round (date) | Found | Root cause | Commit |
| --- | --- | --- | --- |
| First router review (2026-10-04) | A router error dropped the parent's other successors; the router's `-.->` never fired | No record or status for a failed routing | `198c670`, `23c1d30` |
| `decision-nodes` review (2026-12-27) | F1–F5 (error paths, joins on degraded nodes), G1 and G2 (failures before and after the function) | Error callbacks as recovery; post-processing outside the failure model | `3e3428c`, `94bcdc8` |
| Review follow-up, findings 1–8 (2026-12-28) | Lost outcomes counted; unsafe rerun; collector records not swept; no in-place SQL upgrade; frozen continuations; mixed backends raising | Counters incremented by whoever saw an event; atomic mode decided by protocol, not connection | `9383536`, `b6e9bc5`, `6b9fae8`, `98f618f` |
| Eight-finding review, R1–R8 | Double requeue, cron completion over `STALLED`, a redo's lifecycle copy, cancel shortcut, DLQ cleanup, strict reads | The first four classes in the table above | `f056aa0` |
| Refactor review, issues 1–9 | Dead saga branches, a separate-queue gap, duplicate stall DLQ writes, three cron paths, duplicated Lua | Saga mode decided by the wrong question | `708b619`, `4e4cda0` |
| Third review, findings 1–8 (2026-12-29) | A cancel cut post-processing short; SQL listed the pre-saved collector; resubmits overwrote; a blocking pop waited forever | Post-processing not the framework's own phase; membership defined two ways; creation not create-only | `fd9a068` |
| Fourth review, findings 1–5 | Run fan-ins left by a refused root; a stall guard that could not see the heartbeat; a stale heartbeat carried by a put-back | A guard not covering what its decision read; state written ahead of a step | `933ef6d` |
| Spawn and lease refactor | Double fan-out dispatch; join reset under a running branch | Checks outside the write they guard | `789e18e` |
| Rounds 5 and 6 | Lock order; cancel flag read outside the guard; membership after the commit; upsert creation; check-then-mark; SQLite savepoints | A fact read in a different step from the write | `e005fe5`, `548d426` |
| Performance check, items 1–9 | Quadratic recount; full-history scans; per-record round trips; lost saga adds; lost cancel broadcasts | Per-task cost growing with run size; after-commit writes with no backstop | `8873903`, `974b96f` |
| Complexity check, items 1–5 | A 2,785-line `StateManager`; a parser function at complexity 71; long `process` and worker `main` | Code that had not been split by concern | `e2ea484`, `8410645` |
| Branch review | SQL create upserting; static config read strictly; one Cleaner failure ending the pass; a redo shielded after its claim; `endpoint` read as `end`; DAG cancels counted twice; watchers stopped before tasks drained | Each its own: a create that was not an insert, a read path that missed the lenient rule, an await before the guard it needed | `9245eaa` |
| Second branch review | A losing user cancel skipping a completed task's post-processing and sharing its task object; the run sweep deleting a run resumed after its read; a redo's router placeholder beside an existing choice; a claimed redo's cancel reported accepted | A decision read outside the write it guards (the sweep, the placeholder), and one object written by two coroutines. A late cancel now cancels the task's DAG run instead (the user's rule: the task stands as it ran, the run stops) | `4841291` |
| Refactor: guarded deletes, one writer per attempt | The Redis terminal sweep deleting a task a DLQ resubmit had just requeued (found while looking for the pattern) | Deletes had no guarded primitive: now `delete_tasks_if`, enforced by an AST test. The cancel monitor and the attempt both wrote the task: now the monitor only decides, and the attempt writes. Verifying it, a full run hung on a lost pub/sub cancel (see Backend lessons) | `c4626c4` |
| Refactor: one decision per cancel, markers in one place | (none new) | The single-task cancel re-decided by hand when its compare-and-set lost, and the redo check was missing from that copy: now one decision table rerun from a fresh read. Markers were chosen at each spawn call site, and one placeholder had none: now `jobbers/spawn_markers.py`, enforced by an AST test | after `c4626c4` |

## Still open

- The two Redis performance items above.
- The clock-tick flake above.
- `TaskProcessor._call_task_function` is at complexity 15, against a threshold of 12.
- Not built: a `RuleBasedStateMachine` (Hypothesis) over the crash-sweep invariants; a
  Cleaner audit of the invariants (every pending task is in flight or stuck; a queue entry
  only for a `SUBMITTED` task; a heartbeat only for a `STARTED` task).
- Queue-config edits still notify other processes in a separate Redis write; left as is.
