# Arm-instance scopes: tracking fan-out completion by subgraph, not by task

Status: **implemented** on `decision-nodes`. Where the implementation settled things
differently from the text below:

- **The root scope is not routed through the scope API** (step 2 dropped). The run's
  pending set already tracks the top level and a top-level task has no arm to close, so
  scope operations only run for tasks with a `scope_id`. That removed a refactor with no
  behaviour change.
- **The scope close runs at the end of `post_process`**, not in `finalize_dag_run_task`
  (§3.2 step 2 said finalize). Closing an arm's last task submits the collector, and the
  collector must be pending in the run before that task closes out of the run, or the run
  could see zero pending tasks and be swept early. It is therefore not staged into the
  same transaction as the run close (§3.5); ordering is what makes it safe (§3.6).
- **The fan-out's id is the collector's id.** No separate fan-out identifier: the
  collector's id is fixed at parse time and already unique per outer arm instance.
- **Terminal detection** is "not a registrant and does not feed an explicit join". The
  registrant mark is kept in storage, which also covers the `jobbers__rerun_router` task
  (it submits during its own run, not in `post_process`).
- **A second per-item routing failure during a resume raises** instead of writing a new
  placeholder. The placeholder's id is the rerun task's id, so a fresh FAILED placeholder
  would be overwritten as COMPLETED when the task returned, and the arm would close with
  nothing in it. This also fixes code review finding 1.
- **SQL now reopens a closed `dag_run_pending` row on resubmit** (as Redis's SADD does),
  so a re-fired error handler is pending in its run again.
- `tracking_version` is written to the run metadata on every backend, and enforced:
  every scope operation goes through `StateManager.require_scope_tracking`, which
  raises `UnsupportedDagRunTrackingError` for a missing or unknown version. That is
  the branch point for a future version.

Done ahead of this plan, because it was a prerequisite worth having anyway:
`SQLTaskState` now implements `AtomicDagRunProtocol`. Every backend stages a task's
outcome and its close in one transaction (§3.5).

Audience: jobbers maintainers, and a future session picking this up cold. Builds on
[mermaid-arm-subgraphs.md](mermaid-arm-subgraphs.md), which made arms scopes in the
parser. This plan does the same at runtime.

## 1. Problem

A fan-out's collector waits on a fan-in set of **task ids**: the arm terminals that
`DAGNode.find_terminals` finds at dispatch time. Anything that changes which task
finishes an arm has to move that obligation by hand:

| Mechanism | Why it exists |
| --- | --- |
| `delegate_fan_in` (protocol, 3 adapters, a Lua script) | Swap one task id for another in a live fan-in set |
| `propagate_fan_in` (on `DynamicFanOut` and `DynamicFanOutCallback`) | A nested dispatcher hands its arm's obligation to its own collector |
| `_delegate_outer_fan_in`, plus the pre-saved collector carrying delegated callbacks | Transfer the `FanInCallback` itself to that collector |
| `unclaimed()` / `delegated` in `post_process` | Make sure only one successor claims each obligation |
| `_delegate_fan_ins` in router failure handling | The placeholder or degraded node takes the parent's obligation |

Every one of these is a place routers and nested fan-outs leak into fan-in tracking.
They have produced bugs:

- **Collector built from a stale spec.** A nested fan-out's outer collector never
  fired, because the collector was rebuilt from a spec captured before delegation.
  Fixed on `decision-nodes` by reading the pre-saved copy.
- **Code review finding 3.** A per-item resume releases the outer fan-in early.
- **Code review finding 6.** What an outer join waits on depends on whether a router
  failed.

They also cost expressiveness. The parser has to reject a `-->` router inside an arm,
and any work after a nested fan-out in its arm, because the terminal-based obligation
cannot follow the work there.

## 2. Idea

Track completion per **arm instance** instead of per task:

- Each arm instance (one per item of a fan-out) gets an id, its **scope id**.
- Every task spawned in that instance records the scope id.
- The instance is complete when its set of pending tasks is empty.
- The collector waits on the fan-out's instances, never on task ids.

A successor is registered in its scope before its parent closes. So no mechanism needs
to know *what* the successor is: a chain step, a router's choice, a degraded node, a
placeholder, or a nested fan-out's collector are all just more pending work in the
scope. That is the run-level pending set (`DAG_RUN_PENDING`, `close_dag_run_task`)
again, one level down. The run itself becomes the root scope.

## 3. Design

### 3.1 Model

- `Task.scope_id: ULID | None`. The arm instance a task belongs to; `None` means the
  root scope (the run). Inherited by every successor, the way `dag_run_id` is.
  `dag_run_id` is unchanged: run membership, cancellation, resume and the DAG detail
  page all key off it, and an instance lives inside a run, not instead of one.
- **Fan-out record**, created when a dispatcher's fan-out is driven:
  - `fanout_id`
  - `parent_scope_id`, the dispatcher's own scope
  - `collector_id`
  - `open_instances`, a count
- **Scope record**, one per arm instance:
  - `scope_id`
  - `fanout_id`
  - a pending set of task ids
  - `terminals`, a list of task ids

  Parent links live on these records, not on tasks, so a task carries one new field.

### 3.2 Lifecycle

1. **Dispatch.** Dispatcher `D`, in scope `P`, completes with N items. In one
   transaction:
   - create the fan-out record with `open_instances = N`;
   - create N scope records, each pending on its arm root;
   - pre-save collector `C` and register it **pending in `P`**;
   - submit the arm roots, each with its own `scope_id`.

   `D` then closes out of `P` as usual. `P` stays open because `C` is pending in it.
   That is what replaces `propagate_fan_in`: a nested fan-out keeps its enclosing arm
   open by construction.
2. **Ordinary completion.** Task `T` in scope `S` completes:
   - `post_process` submits its successors into `S`; submitting registers them as
     pending (already true at run level);
   - `finalize_dag_run_task` then closes `T` from `S`'s pending set;
   - if `T` registered no successor in `S`, it is appended to `S.terminals`.

   `post_process` already knows what it submitted, so it reports that rather than
   anything being inferred.

   **The collector's inputs (decided).** The terminal rule above stands: a task that
   closed without registering a successor in its scope. The cases:

   - **Decided: an error-callback node is a terminal of its scope.** When `X -.-> E`
     fires and `E` completes with no successors, `E` is recorded in `S.terminals`, like
     any other task that ends a path. Its completion does **not** change the arm's
     outcome: `X` is still stuck and still pending in `S`, so the instance stays open,
     the collector keeps waiting, and the run still reports the failure (§3.4, §6.2).
     `E` handles the failure; it does not resolve it.
   - **Decided: an error handler's terminal entry is dropped when its failed parent
     is retried.** Resuming the run resubmits `X`, and that removes `E` from
     `S.terminals` in the same write that re-registers `X` as pending. `E`'s task
     record and its run history stay; it just stops being one of the arm's outputs. If
     `X` then succeeds, the arm closes with only the resumed path's terminals, so the
     collector never sees a stale handler's results. If `X` fails again, `E` fires
     again and is recorded as a terminal again.

     Implementation notes:
     - The removal is keyed by the failed task. Record each error-callback terminal
       together with the id of the task whose failure fired it (`E` → `X`), so
       retrying `X` knows which entries to drop. A handler shared by several sources
       is dropped only by the retry of the source that fired it.
     - `E` fires again under its pre-assigned id, so resubmitting it must re-open its
       membership on every backend. Today the backends disagree. Redis re-adds `E` to
       the run's pending set. SQL's insert into `dag_run_pending` hits `E`'s existing
       `closed=True` row, swallows the `IntegrityError`, and leaves `E` closed. The
       scope close inherits this, so SQL must re-open the row (`closed=False`) on
       conflict. Add a contract test: submit, close, resubmit, and the task is pending
       again on all three backends.
     - The run's completed count also counts `E` once per firing. That is accurate
       (it ran twice), but the run detail page should not read it as distinct tasks.
   - **Decided: a router that declines makes its parent a terminal.** The parent's
     results are what reached the end of that path. Under the general rule this needs
     no special case: a declined router registers nothing in `S`, so its parent closed
     without registering a successor. A parent with another successor besides the
     router (`A --> R; A --> B`) is not a terminal; the path continues through `B`.
   - **Decided: `parent_ids` order is stable — item order, then template order within
     an instance.** It is cheap because of how ids are minted:
     - python-ulid 3.x mints monotonically within a process;
     - every task that can end an instance gets its id when the arm template is copied
       at dispatch, one item after another, each instance's tasks in a fixed walk
       order. That covers chain tasks, router candidates, degraded and error nodes,
       placeholders (which reuse the router node's id) and a nested collector.

     So sorting terminals by id gives item order, then template order. Two
     safeguards:
     - each scope record also stores its **item index**, and the collector is built
       sorted by `(item_index, id)`, so a clock step backwards mid-dispatch cannot
       reorder items;
     - `get_tasks_bulk` must answer in request order, which `parent_results()` and so
       `FromParent(many=True)` rely on.

     Already in place on `decision-nodes` for today's runtime:
     - a collector's `parent_ids` are sorted, both pre-saved and at fan-in completion;
     - the `get_tasks_bulk` ordering requirement is stated on the protocol;
     - tests: `test_a_collectors_parents_come_in_item_order` and
       `test_parent_lookups_follow_parent_ids_order`.
3. **Instance closes.** When `S`'s pending set empties, decrement its fan-out's
   `open_instances`. At zero, submit `C` with `parent_ids` = the union of every
   instance's `terminals`. This is one script on Redis, and one locked transaction on
   SQL.
4. **Joins** (`A --> J; B --> J`) keep `FanInCallback` sets exactly as now, scoped
   per instance via `fresh_copy` as now. They lose every delegation path: nothing
   ever moves a join obligation again. An edge from a dispatcher into a join means
   "after the dispatcher", like any other edge (§6.3).

### 3.3 What routers stop knowing

| Case | Today | With scopes |
| --- | --- | --- |
| Router picks a task | Parent releases its join obligation immediately (finding 6) | The chosen task is pending in `S`; joins are untouched |
| Router declines | Same | Nothing registered; the parent is a terminal of `S` |
| Halt | Placeholder takes the parent's obligation via `delegate_fan_in` | Placeholder is pending in `S` and stuck; `S` stays open until resume |
| Fall back | Degraded node takes the obligation | Degraded node is pending in `S` |
| Per-item failure, and resume | Placeholder holds the outer obligation, then releases it early on resume (finding 3) | Placeholder is pending in `P`. On resume it becomes the dispatcher: it creates the fan-out, registers `C` in `P`, then closes |

`_handle_router`, `_handle_router_failure`, `_handle_per_item_router_failure` and
`_handle_declarative_fanout` lose their `fan_in_cbs` parameters and return values.
`post_process` loses `unclaimed`/`delegated`.

### 3.4 Failure semantics (decided: kept)

A task in a stuck status (FAILED, STALLED, CANCELLED, DROPPED, CONTINUATION_FAILED) never closes out of its
scope, exactly as it never closes out of the run today. An arm with a failed task
therefore holds its collector until the run is resumed. That is today's behaviour, and
it is what keeps runs resumable: the work downstream of the failure has not happened,
so a resume can still complete it. An error-handled failure (`X -.-> E`) also keeps the
arm open (§6.2).

The rationale is written up for users in docs/dag-composition.md, "When an arm fails",
and linked from the resume section of docs/interacting-with-dags.md.

### 3.5 Storage

- **Redis / RedisJSON.** Keep key count flat per run, as the fan-in structures do now:
  - one hash of scope counters;
  - one hash of fan-out counters;
  - one set of `scope|task` pending members, which keeps the `-1` "not a member"
    sentinel that makes closes idempotent;
  - one hash of scope terminals.

  Close and cascade run in one Lua script that returns what to submit. TTL follows
  the run's fan-in TTL.
- **SQL.** A `scope_tasks(scope_id, task_id, state)` table and a `fanouts` table, with
  row locks as in `close_dag_run_task`. The scope close is a staged op on every
  backend, like the run close it extends:
  - `SQLTaskState.stage_close_dag_run_task` exists. It shares `_close_in_session`
    with the direct call.
  - `SQLTransactionBatch.execute()` returns one result per staged op, as a Redis
    pipeline does.

  So the scope close joins the same transaction as the run close.
- `TaskStateProtocol` gains the scope operations. Contract tests go in
  `test_task_state_common.py` and run on all three backends.

### 3.6 Ordering and crashes

Correctness needs successors registered **before** their parent closes. It does not
need the two to happen in one transaction, and the processor already orders them
(`post_process` runs before `_maybe_cleanup`/`finalize_dag_run_task`). A crash between
the two leaves the parent pending: the scope stays open, never closes early. That is
the same failure mode the run level has today, and the Cleaner's stall handling covers
it the same way. Staging the close (§3.5) adds the other half: a task's outcome and its
close commit together, so neither can be recorded without the other.

## 4. What it removes

- `delegate_fan_in`: the protocol method, three implementations and the Lua script.
- `propagate_fan_in` on `DynamicFanOut` and `DynamicFanOutCallback` (§6, question 1).
- `_delegate_outer_fan_in`, `_delegate_fan_ins`, and the pre-saved-callbacks read in
  `Task.generate_callbacks`.
- `DAGNode.find_terminals` for arms, and arm-collector fan-in keys. Arm collectors get
  their parents from scope terminals instead.
- `unclaimed`/`delegated` in `post_process`, and the "exactly one successor may claim
  each fan-in obligation" rule in CLAUDE.md.
- Parser rules that exist only for the runtime: no `-->` router in an arm, and a
  nested fan-out must be its arm's tail.
- Code review findings 3 and 6, by construction.

Not removed: `FanInCallback`, `init_fan_in`, `fan_in_complete` and
`get_fan_in_members` for explicit joins.

## 5. What it adds

- One `Task` field (`scope_id`), two records, and the scope protocol methods on three
  backends.
- One more write per task completion inside an arm: the scope close.
- `can_resume_dag_run` checks scope tracking alongside fan-in tracking.
  `_dag_run_uses_fan_in` grows a scope equivalent.
- For display, `scope_id` gives the collapsed-arm view its grouping, and the scope
  records give its counts (see mermaid-arm-subgraphs.md §3).

Net concept count for users is lower. `propagate_fan_in` and the tail rules go away,
and nothing replaces them in the diagram dialect.

## 6. Decisions

### 6.1 `propagate_fan_in=False` — decided: drop it

On the programmatic API it means "my completing, not my fan-out's, closes my arm": a
detached nested fan-out. Nothing in the diagram dialect can express it, and a detached
fan-out is better modelled as its own run.

### 6.2 Does an error-handled failure close its scope? — decided: no, for now

`X -.-> E` inside an arm leaves the arm open, because `X` is stuck and the run is still
in an error state. The error callback reacts to the failure; it does not resolve it.

**Revisit later:** using `-.->` to fail an arm *gracefully* and let execution continue.
That is, a handled failure closes the instance, and the collector runs with that
instance contributing the handler's result, or nothing. It would make error edges a
recovery mechanism rather than only a notification. It also changes what "resumable"
means, and what a collector can assume about its input, so it needs its own design.

### 6.3 An edge from a dispatcher into a join — decided: literal (option 1)

**The shape.** `B` is a dispatcher, and also has a plain `-->` edge into a join `J`
that has another parent:

```mermaid
flowchart TD
    A["load_reference_data"]
    B["dispatch_records"]
    X["process_record"]
    C["aggregate"]
    J["publish"]

    B -->> X
    X --o C
    A --> J
    B --> J
```

**What it means today.** It depends on whether the target is a join:

- `B --> J`, where `J` is a join, means **after `B`'s whole fan-out**. The fan-out
  callback claims `B`'s fan-in obligation for `J` (`propagate_fan_in`) and moves it to
  the collector `C` (`delegate_fan_in`). `J` waits for `A` and `C`, and `J`'s
  `parent_ids` become `[A, C]`. So `J`'s `FromParent` values come from `C`'s results,
  not from `B`'s, although the diagram draws the edge from `B`.
- `B --> Y`, where `Y` has no other parent, means **after `B` alone**. `Y` runs as soon
  as `B` completes, concurrently with the fan-out, and reads `B`'s results.

The same arrow from the same node means two different things, depending on how many
other edges point at the target. Nothing in the diagram shows which one applies.

**Why it is a decision now.** `propagate_fan_in` (dropped, §6.1) is the only thing
that produces the first meaning. Without it, `B --> J` would literally mean "after
`B`", the same as `B --> Y`. Three options:

1. **Literal.** Every edge means "after its source". `J` waits for `A` and `B`, and
   reads `B`'s results; the fan-out runs alongside. To wait for the fan-out, draw
   `C --> J`.
   - For: one meaning per arrow; consistent with `B --> Y`; nothing hidden. Inside
     arms it is what scopes already give: a nested dispatcher with its own successors
     becomes legal, and its arm stays open until both its successors and its collector
     finish.
   - Against: silently changes what an existing `B --> J` diagram does. `J` would run
     before the fan-out it probably meant to wait for. There are no running systems,
     so the risk is only to diagrams written in the meantime.
2. **Rewrite in the parser.** The parser moves a dispatcher's *join* edges onto its
   collector, which keeps today's meaning without any runtime support.
   - For: no behaviour change.
   - Against: keeps both meanings, and the hidden one. A plain `B --> Y` would still
     mean "after `B`", so the arrow's meaning still depends on the target's other
     edges.
3. **Reject.** A dispatcher may not have a `-->` into a join; the parser says to draw
   `C --> J` (after the fan-out) or put a task between (after `B`).
   - For: no silent change; the diagram must say which it means.
   - Against: forbids a shape that option 1 gives a perfectly clear meaning. And it
     leaves the asymmetry with `B --> Y`, which stays legal and means "after `B`".

**Decision: option 1.** An edge means "after its source", whatever else points at its
target. In the example:

- `J` and the fan-out (`X` arms, then `C`) are **independent siblings**. Their shared
  facts are that `B` is a parent of both, and that both are enqueued only after `B`
  completes successfully.
- `J`'s parameters, timing and status have nothing to do with `X` or `C`. `J` waits
  for `A` and `B`, reads `B`'s results through `FromParent`, and may run before,
  during or after the fan-out.
- If any of `J`, an `X` arm or `C` fails, the run ends in a partial failure, through
  the existing run counters. None of them waits on another, so their relative order
  does not matter for the outcome.
- To make something wait for the fan-out, start its edge at the collector:
  `C --> J`.
- If the two branches meet again (`J --> K; C --> K`), `K` is an ordinary join over
  `J` and `C`: a static fan-in set, initialised by `submit_dag`, untouched by scopes.
  Knowing when the whole run is complete does not need a join; that is the root
  scope's pending set (the run's, today).

  Checking this shape found a bug on `main`, fixed on `decision-nodes`. The fan-out
  re-minted the collector's ids when it dispatched (`cb.collector.fresh_copy()`), but
  `submit_dag` had initialised `K`'s set with the collector's *spec* id. `K` never
  fired. The collector now keeps its spec id; see
  `test_a_collector_branch_can_rejoin_a_sibling_branch`. Scopes must preserve this:
  a fan-out's collector id is fixed at parse time. Only arm instances get fresh
  ids.

Consequences for implementation (step 7):

- `post_process` stops treating a dispatcher's `FanInCallback`s as claimable by its
  fan-out. They are discharged when the dispatcher completes, like any other task's.
  This falls out of dropping `propagate_fan_in` (§6.1).
- docs/mermaid-dag-spec.md gains the rule: "an edge from a dispatcher means after the
  dispatcher; to wait for its fan-out, start the edge at the collector". The nested
  fan-out section's sentence about `propagate_fan_in` goes.
- Inside an arm, this makes a nested dispatcher with its own successors legal: its
  arm instance stays open until both its successors and its collector finish (§3.2).
  The parser's tail rule for nested dispatchers is lifted with step 5.
- Test: in the example, `J` runs once `A` and `B` complete, while `X` arms are
  still pending. A failing `X` arm leaves `J` unaffected, and the run reports a
  partial failure.

Until step 7 lands, the runtime keeps today's behaviour: a dispatcher's join edge
waits for the collector.

### 6.4 Migration — decided: no compatibility path, but a version flag

There are no running systems to migrate, so the old fan-in delegation path is deleted,
not kept for a release. The run's metadata still gets a **tracking version**
(`dag_runs.tracking_version` on SQL, a field in the run meta hash on Redis), written
when the run is created, so a future change to tracking can tell old runs from new
without guessing. Version 1 is arm-instance scopes. A run with no version is treated
as unsupported, rather than handled by a legacy path.

## 7. Steps

1. Scope protocol methods and both records on Redis, RedisJSON and SQL, with contract
   tests on all three.
2. Root scope = run: express the run pending set through the scope API, with no
   behaviour change.
3. Fan-out dispatch creates scopes, registers the collector in the parent scope, and
   records terminals; arm collectors submit from scope terminals. Write the run's
   tracking version (§6.4). Terminals follow §3.2, including dropping an error
   handler's entry when its failed parent is retried.
4. Routers: remove the `fan_in_cbs` plumbing and the placeholder and degraded
   delegation. Add real-backend tests for halt, fall back, per-item resume with an
   outer join (finding 3), and join consistency across outcomes (finding 6).
5. Parser: lift the router-in-arm and nested-tail rules. Add runtime tests for a
   router inside an arm and for work after a nested collector.
6. Docs: CLAUDE.md (Router Failure Handling, fan-in claim rule), mermaid-dag-spec.md,
   and dag-composition.md (`propagate_fan_in`).
7. Delete the old path in the same change: `delegate_fan_in`, `propagate_fan_in` and
   arm `find_terminals`. There is no migration window (§6.4). The §6.3 decision lands
   here too, with its parser and doc change.
