# Plans and design records

Internal records of why Jobbers is shaped the way it is: decisions, the options turned
down, and the lessons that produced them. User-facing docs are in [docs/](../../docs/), and
the current behaviour is summarised in [CLAUDE.md](../../CLAUDE.md). When this folder and
the code disagree, the code wins. Fix the record.

## Design records

| File | Covers |
| --- | --- |
| [dag-routing-and-queues.md](dag-routing-and-queues.md) | Router nodes; why a queue is named directly with no layer above it; queue rules (priority, pause, rate limits, delete guard, config propagation); router failure placeholders; the mermaid parser's lessons; what was removed, rejected or deferred |
| [dag-execution-and-failure.md](dag-execution-and-failure.md) | Failure handling as the task author's job; run tracking, arm-instance scopes and per-task outcomes; continuation failures and frozen continuations; cancellation; resume and DLQ resubmit; retention and the Cleaner's sweeps |
| [consistency-and-races.md](consistency-and-races.md) | The race classes the reviews kept finding and the structure that removed each; atomic and saga modes; claims and the heartbeat lease; Redis, SQL and SQLite lessons; performance and testing lessons; the review history |
| [benchmark-experiments.md](benchmark-experiments.md) | Why a worker runs one fetch loop: the parallel fetch loop measurements on Redis and SQL, and the per-role pub/sub hazard they surfaced |
| [worker-stall-detection-design.md](worker-stall-detection-design.md) | Proposal, not built: detecting a wedged worker process rather than a task |

## Comparisons with other frameworks

[airflow](airflow-comparison.md), [celery](celery-comparison.md),
[dramatiq and arq](dramatiq-arq-comparison.md), [hatchet](hatchet-comparison.md),
[temporal](temporal-comparison.md).

## Older code reviews

[code-review-2026-07.md](code-review-2026-07.md) and
[code-review-parent-params-2026-07-18.md](code-review-parent-params-2026-07-18.md), from
before the `decision-nodes` branch.

## Merged plans

These were folded into the three design records on 2026-12-29. Read an original with
`git show 1554f90:.claude/plans/<name>.md`.

| Original | Now in |
| --- | --- |
| `router-nodes.md`, `lane-routing-flat-lanes.md`, `lane-as-primitive.md`, `router-failure-placeholder-design.md`, `mermaid-arm-subgraphs.md` | [dag-routing-and-queues.md](dag-routing-and-queues.md) |
| `arm-instance-scopes.md`, `decision-nodes-review-fixes.md`, `dag-run-completion-tracking.md`, `dag-cancellation-design.md`, `dag-resume-design.md` | [dag-execution-and-failure.md](dag-execution-and-failure.md) |
| `state-transition-refactor.md`, `idempotent-spawn-and-heartbeat-lease.md`, `stale-task-cancellation-design.md` | [consistency-and-races.md](consistency-and-races.md) |
