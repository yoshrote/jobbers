# DAG routing and queues: design record

What the `decision-nodes` branch decided about routers, queues and the mermaid dialect,
why, and what was tried and dropped. For how the code works now, read
[CLAUDE.md](../../CLAUDE.md) ("Queues", "Queue & Role System", "Router Registration",
"Router Failure Handling"); this file keeps the reasoning that CLAUDE.md leaves out.

Merged from `router-nodes.md`, `lane-routing-flat-lanes.md`, `lane-as-primitive.md`,
`router-failure-placeholder-design.md` and `mermaid-arm-subgraphs.md`. The originals are
in git history: `git show 1554f90:.claude/plans/<name>.md`.

Related: [2026-09-29-dag-execution-and-failure.md](2026-09-29-dag-execution-and-failure.md) for what happens
at runtime once a DAG is running, and [2026-09-29-consistency-and-races.md](2026-09-29-consistency-and-races.md)
for the storage guarantees underneath.

## Where things stand

- **A router** is a registered plain `def` drawn as a rhombus. It picks one of its
  declared candidates, or none, from a parent's results: once (`A --> R`), or once per
  item of a fan-out (`A ==> R`).
- **A queue is named directly.** An edge's `|queue|` label names the queue of the node it
  points into, and a root takes its queue from a `start((start))` marker. There is no
  logical layer above the queue and no resolution step. The queue must exist when the
  DAG is submitted.
- **A router failure halts.** It leaves a `FAILED` `jobbers__rerun_router` placeholder
  under the router node's own id, in the DLQ, and the run is resumable. There are no
  error edges and no declared fallbacks.

## How it got here

| Date | Step |
| --- | --- |
| 2026-09-29 | Router nodes, plus a split of "queue" into a logical **lane** and a physical **queue**, joined by stored routing rules (`router-nodes.md`). |
| — | **Flat lanes**: move the lane onto the edge and make it a stored `Lane` object. Designed in full, never built. |
| 2026-10-01 | **The pivot**: a lane *is* a queue. The whole routing layer was deleted, net −1224 lines (`lane-as-primitive.md`). |
| 2026-10-04 | Router failures become placeholder tasks, with a halt mode and a fallback mode (`router-failure-placeholder-design.md`). |
| 2026-10-17 | Error callbacks allowed on leaves; a run of parser bugs. The parser is rebuilt around arms as scopes and bottom-up wiring (`mermaid-arm-subgraphs.md`). |
| 2026-12-28 | Error callbacks, router fallbacks and the degraded status are removed. Root routers are rejected, edge weights deferred, `RouteTo` kept. Queue priority, pause, DAG queue checks and the delete guard land. |

## Why there is no layer above the queue

The lane/queue split was introduced to fix a real bug: with a routing config present,
`resolve_queue` discarded the requested queue, so `fulfil_order:priority` and
`fulfil_order:standard` silently collapsed onto one queue. Naming the two concepts
separately made that bug impossible to express.

But the split bought exactly **one capability: repointing a name at a different
physical queue at runtime, without a diagram edit.** Everything else it seemed to offer
(per-destination rate limits and capacity, router-selected destinations) works on a
destination named directly. Against that one operation it cost:

- `RoutingConfig`/`RoutingRule`/`RoutingStrategy`, 169 references across 13 modules,
  three adapter implementations, a SQL table and a CRUD API;
- `resolve_queue` and its nine call sites, two destination fields on `Task`, and a
  "requested vs resolved" concept;
- a whole problem class that exists only because two names can point at one thing, or
  one name at several. The flat-lanes plan's register had 7 repoint issues (R1–R7), 5
  shared-queue issues (S1–S5) and an unsettled choice between lane-scoped and
  pool-scoped rate limits.

The trade was one runtime lever against about a third of the routing subsystem. Deleting
it needed no rekeying, no dashboard break, and no migration beyond dropping a table.

**What was lost, knowingly:**

| Lost | What covers it now |
| --- | --- |
| Redirecting work to another queue without a deploy | Nothing. Pause (stop sending), role membership (stop consuming, move capacity) and rate limits (slow down) cover stop and starve, not redirect. The documented operating story (`docs/queue-operations.md`) never relied on repointing. |
| Per-version routing (v1 and v2 of a task on different queues, set in config) | Different labels in the diagram. |
| Several names sharing one execution pool | Inexpressible; `WORKER_CONCURRENT_TASKS` is the blunt version. |
| A central weighted split applying to every submitter | Only for cron DAGs, whose specs are stored. API-submitted DAGs carry their own diagram, so this would need a stored DAG template, a separately useful feature. |

**Variants that were considered and dropped on the way:**

- **Per-task overrides on a lane** (flat-lanes §13): divert one task type to a drain
  queue mid-incident. Dropped because it brought back the precedence chain the design
  was deleting, and a diagram would stop telling the whole story about where work runs.
- **Flat lanes** as a whole: still an indirection, so still carrying the whole repoint
  and shared-queue problem class, just declared in a different place.

## Queue decisions that stand

- **A destination must be declared.** A typo'd label used to enqueue into a queue no
  role polled, and the task sat `SUBMITTED` forever: not failed, not stalled, not in the
  DLQ. Now an unknown queue is a 400 at submit, and `check_dag_queues` walks the whole
  spec, router candidates and collectors included, before anything is written. Cron
  dispatch checks again and skips a run whose queue was deleted since. `POST /cron-dags`
  does not go through `submit_dag`, so it calls the check itself.
- **Queue names are identifiers** (`^[a-zA-Z_][a-zA-Z0-9_]*$`), so every queue can be
  written in a mermaid label. Hyphens were the live case.
- **The `default` queue and role have fixed names** and are created at Manager and
  Worker startup when missing, never overwritten. A `DEFAULT_LANE` setting was
  considered and not added. The old hardcoded `TaskGenerator.DEFAULT_QUEUES` meant
  edits to role `default` did nothing; it is gone.
- **Pop order is strict priority** across a worker's queues, ties rotating one place per
  fetch, and the same on Redis and SQL. Before, the queues were a `set` all the way down,
  so the order was arbitrary despite a docstring claiming otherwise, and SQL popped the
  oldest task across all queues. Starvation of lower queues is accepted and documented.
- **Pause is pop-side only.** A paused queue still accepts submissions, retries,
  scheduler dispatch and fan-out arms, and workers take nothing from it. Rejecting
  submissions would have broken fan-outs and retries already under way. `max_concurrent:
  0` already meant "unlimited" and a zero rate meant "not limited", so neither could
  mean stop.
- **Rate limits are all-or-none**, and they gate first submits only: retries, requeues,
  DLQ resubmits and everything spawned inside a run bypass them. A DAG with several
  roots on a rate-limited queue is refused, because roots submitted one at a time
  against the limit could leave earlier roots running and a join waiting forever while
  the API reported nothing submitted. The documented pattern is a single starting task
  on the rate-limited queue.
- **Deleting a queue with work returns 409** (queued, running or scheduled), with
  `?force=true` to override. Scheduled tasks live in per-queue sets enumerated through
  the queue list, so a deleted queue's scheduled tasks became invisible to everything;
  the Cleaner's `--report-stranded-scheduled` finds them.
- **A queue no role holds** gets a warning on save, not a refusal.
- **Strict on write, lenient on read** (`QueueConfig.from_stored`), so a stored config
  that predates a rule does not fail every worker whose role holds it.
- **`max_concurrent` is per worker**, an in-memory count in each process, not a global
  cap.
- **What belongs on the queue:** would the author writing the edge label know the
  answer? Retries, backoff, DLQ policy, timeouts, heartbeat interval and shutdown policy
  belong to the work, so they stay on `TaskConfig`. A queue-level override of any of them
  would bring back a precedence chain. Role membership is deployment topology and stays
  on the role.

**Config propagation** (built for repointing, and kept, because queue config is still
runtime-editable and cached per process):

- Every queue-config write bumps one shared `config:version`, and each process drops its
  cache when it moves (`refresh_config_if_stale`, throttled to `CONFIG_POLL_INTERVAL`).
  Before this, only workers ever noticed a change; a scheduler or a second Manager kept
  the old config until restart.
- **Negative lookups are cached**, so a process that probed a queue name before the queue
  existed rejected every submission to it until restart. The version bump on create is
  what expires that `None`.
- **Write the version first, then clear the cache, then adopt the value written.**
  Checking for staleness before the write let another replica's write land in between,
  after which this process held its own newer value and never noticed the other change.
  For the same reason `delete_queue` invalidates after the delete.

## Router decisions that stand

- **A router is a selector over declared candidates, not a free-form destination.** It
  returns a task name or a `RouteTo(task, queue=, version=)` that must match exactly one
  candidate, or `None` to end the path. Adding a destination is a diagram edit,
  reviewable in the same diff as the code. Candidates must differ in
  `(name, version, queue)`, and a bare name that matches several is an error naming
  them.
- **Routers are pure, synchronous `def`s**, enforced at registration, because they run
  inline on the worker's event loop. They cannot read config, so any parameters come
  from the diagram.
- **Routing is part of the parent's post-processing**, not a queued task. Queueing a task
  only to sort another task's results costs a queue hop for nothing.
- **Two branches of one router may converge**: a node fed only by mutually exclusive
  branches of the same router is wired as a plain successor on each, not a join. A node
  fed by both a router branch and an unconditional edge is a parse error, because its
  join could not be sized. Classification has three cases: `fan_in`, `alternatives`
  (same router, different candidates) and `mixed`.
- **`RouteTo` was kept (2026-12-28).** The flat-lanes plan would have had a router return
  an edge label, with an unlabeled edge as an `else` branch. That broke two ways once
  labels were queues: an unlabeled edge already means the `default` queue, and requiring
  distinct labels would stop a router choosing between two tasks on one queue.
  `RouteTo` and a bare task name already cover every case.

### Router failures

The design started from four bugs: a router error escaped `post_process` and dropped the
parent's unrelated successors; the documented `R -.-> err` edge never fired on a router
failure (it fired when the *parent* failed); there was no record, status, DLQ entry or
retry for a failed routing; and retrying meant re-running the parent, whose results were
fine.

- **The placeholder carries the router node's own id.** That makes a repeat failure an
  overwrite instead of a duplicate, puts the router node in the run's task index (so
  resume sees it as stuck), and lets the diagram colour the rhombus with no new mapping.
  There is no placeholder on the happy path, so a healthy run stores nothing extra. A
  router that resolved stays purple: the node that turns green is the candidate it
  picked.
- **One policy, halt.** The system cannot know at failure time whose bug it was, and does
  not need to. The operator decides at resume time: a router bug is fixed, deployed and
  resumed; bad parent results mean re-running the parent or the run; and a run not worth
  continuing is cancelled.
- **No automatic retries.** A router is a pure function of stored results, so retrying it
  later fails the same way until a deploy changes it. Retrying an unregistered router in
  place (for rolling deploys) was proposed and not kept: every failure halts and is
  tagged with its `reason`.
- **Per-item routing is all-or-nothing, and that is what makes the retry safe.** Every
  arm is built before any is dispatched, so a failure leaves no arm, no collector and no
  fan-in set, and a resume re-drives the whole fan-out with fresh arm ids. It was first
  declared out of scope on the belief that arms were dispatched incrementally; they are
  not.
- **A rerun is safe to run again**, since a shutdown can stop it after it acted. A second
  routing failure during a re-drive raises rather than writing a new placeholder: the
  placeholder's id is the running task's own id, so the worker would overwrite it as
  `COMPLETED` and the arm would close with nothing in it.
- **A router never touches its parent's joins.** The parent's joins are discharged when
  the parent completes; the choice or the placeholder is just more work in its scope. The
  earlier hand-off of the parent's join obligation to the placeholder (`delegate_fan_in`,
  with an "exactly one claimant" rule once two successors could claim it) went away with
  arm scopes.
- **A rerun that declines reports the parent as its arm's terminal only if an inline
  decline would have**, recorded at halt time (`parent_is_terminal_on_decline`), because
  the placeholder's registration marks the parent either way. One case stays approximate:
  two routers on one parent that both halt, one later choosing and the other declining.
  Accepted (2026-12-28): the collector gets the parent's result as one extra input.
- **A task recorded terminal before it exists** must also be added to its run. Run
  membership is written by the submit, not by the record save, so a placeholder saved
  alone was invisible to resume.

## Removed or rejected

| What | Decision | Why |
| --- | --- | --- |
| Lane/queue split, `RoutingConfig`, `/task-routing`, `Task.lane`, `lane_resolutions` | Removed 2026-10-01 | See "Why there is no layer above the queue". |
| Flat lanes: a `Lane` model, `/lanes` API, lane-scoped rate limits | Never built | Same indirection, same problems. |
| Routers at the DAG root | Rejected 2026-12-28 | Saves one queue hop. Costs user code inside the Manager's submit request, a second failure model (no task to carry a placeholder, so a 400 instead of halt-and-resume), a cron exception or the Scheduler importing user code, and parser rules. Instead: **(A)** the submitter calls the router function itself and submits the chosen root, so that queue's rate limit applies, but not usable for cron; or **(B)** a first task whose job is to route, followed by an ordinary router, which works for cron but rate-limits only the first task. Both are in `docs/mermaid-dag-spec.md`. |
| Router returns an edge label; `RouterBranch`; unlabeled `else` edge | Dropped 2026-12-28 | See "`RouteTo` was kept". |
| Error callbacks (`-.->`, `on_error`, `merge(on_error=)`) | Removed 2026-12-28 | They fired for one outcome only, an exception in the task function: not stalls, drops, failures before the function ran or after it finished. Each attempt to make them a recovery mechanism added parser rules and runtime bookkeeping, and bugs. See [2026-09-29-dag-execution-and-failure.md](2026-09-29-dag-execution-and-failure.md). |
| Router fallback (`R -.-> D`), `degraded_callback`, `DagRunStatus.DEGRADED`, `router_fallbacks` | Removed 2026-12-28 | A router that wants a fallback returns its fallback candidate itself. |
| `propagate_fan_in`, `delegate_fan_in` | Removed with arm scopes | Scopes track arms without moving obligations. |
| `-->>` for dynamic fan-out | Replaced by `==>` | `==>` is a standard mermaid arrow; `-->>` is a parse error with a hint. |

## Deferred

- **Weights on edge labels** (`|"queue(weight=90)"|`), deferred 2026-12-28.
  - Settled if it is built:
    - router edges only, since a task's edges all fire;
    - validated at submit, which keeps the parser registry-free so the admin UI can
      render a stored diagram with no task code loaded;
    - the label reuses the node's parameter sub-grammar, without `@version`;
    - Mermaid needs the label quoted.
  - Open:
    - a built-in `weighted` router (recommended);
    - how a custom router receives edge parameters, preferably only routers that declare
      a `branches` argument;
    - all-or-none weights, positive weights, a repeatable random choice for tests and
      resume, and whether a weighted router may decline.
- **A global (cross-worker) concurrency cap.** The per-queue heartbeat set already gives a
  cross-worker count of running tasks.
- **Stored DAG templates**, which would give API-submitted DAGs a central place for
  weights.

## Parser lessons

- **Callbacks snapshot what they carry.** `DynamicFanOutCallback` and `RouterCallback`
  copy their nodes with `to_spec()` when built, so anything attached later was silently
  missing. Three successive ordering rules (a topological sort of dispatchers, a nesting
  depth sort for routers, a dependency-ordered pass) each missed a case. The fix that
  held is structural: a memoised post-order walk (`_finish`) that attaches a node's
  callbacks only after everything downstream of it is finished. Do not reintroduce an
  ordering rule.
- **Arms are scopes in the parser too.** Every node belongs to exactly one scope, the top
  level or one arm. Three rules are checked once against scopes: one owner per node, no
  `-->` edge across an arm boundary, and every `--o` from an arm reaching the same
  collector. A fourth rule ("hand-offs are tails": no router in an arm, nothing after a
  nested fan-out) existed only because the runtime could not follow the work, and was
  lifted when it could.
- **Every edge must reach the spec, and every arrow must be understood.** Before, an
  unknown arrow (`-->>`, `---`, `->`, `A & B --> C`) parsed with the edge dropped and both
  ends treated as roots. Now both are parse errors.
- **Roots come back in declaration order.** They were a `set`, so a two-root diagram's
  order changed with `PYTHONHASHSEED`, a latent test flake.
- **Lex task nodes before routers.** A task label may carry a `{STATUS}` suffix, which the
  rhombus pattern would otherwise read as a router.
- **An edge means "after its source", whatever else points at its target.** A dispatcher's
  edge into a join used to mean "after the whole fan-out", while the same arrow to a node
  with no other parent meant "after the dispatcher". To wait for a fan-out, start the edge
  at the collector. Checking this shape found that a fan-out re-minted its collector's id
  at dispatch while `submit_dag` had initialised a downstream join with the spec id, so
  the join never fired: **a collector keeps its spec id; only arm instances get fresh
  ids.**
- **One field, one meaning.** The fallback was first stored in the router's
  `error_callback` slot, which on every other callback means "the parent failed" and is
  filled from the source node's `-.->` edge. That made a parent's own error edge
  unreachable, and submitted the router's fallback when the parent failed.
