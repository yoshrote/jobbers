# Plans and design records

Internal records of why Jobbers is shaped the way it is: decisions, the options turned
down, and the lessons that produced them. User-facing docs are in [docs/](../../docs/), and
the current behaviour is summarised in [CLAUDE.md](../../CLAUDE.md). When this folder and
the code disagree, the code wins. Fix the record.

## File names

Every file here except this one is named `YYYY-MM-DD-<topic>.md`, so the folder sorts by
when each effort started. Take the date from the first of these that applies:

1. The creation date of the GitHub issue the work belongs to (the tracking issue, if there
   are several).
2. The date of the first commit on the branch the work was done on.
3. The date the plan was written: a date it states itself, or else the commit that added it.

The date is when the effort started, so it does not change when the file is edited later.
Leave out the day if only the month is known.

## Design records

| File | Covers |
| --- | --- |
| [2026-09-29-dag-routing-and-queues.md](2026-09-29-dag-routing-and-queues.md) | Router nodes; why a queue is named directly with no layer above it; queue rules (priority, pause, rate limits, delete guard, config propagation); router failure placeholders; the mermaid parser's lessons; what was removed, rejected or deferred |
| [2026-09-29-dag-execution-and-failure.md](2026-09-29-dag-execution-and-failure.md) | Failure handling as the task author's job; run tracking, arm-instance scopes and per-task outcomes; continuation failures and frozen continuations; cancellation; resume and DLQ resubmit; retention and the Cleaner's sweeps |
| [2026-09-29-consistency-and-races.md](2026-09-29-consistency-and-races.md) | The race classes the reviews kept finding and the structure that removed each; atomic and saga modes; claims and the heartbeat lease; Redis, SQL and SQLite lessons; performance and testing lessons; the review history |
| [2026-08-15-benchmark-experiments.md](2026-08-15-benchmark-experiments.md) | Why a worker runs one fetch loop: the parallel fetch loop measurements on Redis and SQL, and the per-role pub/sub hazard they surfaced |
| [2026-12-05-applications-design.md](2026-12-05-applications-design.md) | Jobbers applications: packaging tasks and routers (with settings, migrations for their own state, hooks) for DAG authors; why apps define no queues (§13) |
| [2026-08-09-worker-stall-detection-design.md](2026-08-09-worker-stall-detection-design.md) | Proposal, not built: detecting a wedged worker process rather than a task |

## Comparisons with other frameworks

[airflow](2026-08-09-airflow-comparison.md), [celery](2026-03-29-celery-comparison.md),
[dramatiq and arq](2026-08-09-dramatiq-arq-comparison.md), [hatchet](2026-08-09-hatchet-comparison.md),
[temporal](2026-06-12-temporal-comparison.md).

## Older code reviews

[2026-07-code-review.md](2026-07-code-review.md) and
[2026-07-18-code-review-parent-params.md](2026-07-18-code-review-parent-params.md), from
before the `decision-nodes` branch.

## Merged plans

These were folded into the three design records on 2026-12-29. Read an original with
`git show 1554f90:.claude/plans/<name>.md`.

| Original | Now in |
| --- | --- |
| `router-nodes.md`, `lane-routing-flat-lanes.md`, `lane-as-primitive.md`, `router-failure-placeholder-design.md`, `mermaid-arm-subgraphs.md` | [2026-09-29-dag-routing-and-queues.md](2026-09-29-dag-routing-and-queues.md) |
| `arm-instance-scopes.md`, `decision-nodes-review-fixes.md`, `dag-run-completion-tracking.md`, `dag-cancellation-design.md`, `dag-resume-design.md` | [2026-09-29-dag-execution-and-failure.md](2026-09-29-dag-execution-and-failure.md) |
| `state-transition-refactor.md`, `idempotent-spawn-and-heartbeat-lease.md`, `stale-task-cancellation-design.md` | [2026-09-29-consistency-and-races.md](2026-09-29-consistency-and-races.md) |
