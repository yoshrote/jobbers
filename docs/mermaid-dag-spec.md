# Jobbers Mermaid DAG Spec

Jobbers uses a subset of the [Mermaid](https://mermaid.js.org/) `flowchart TD` dialect to represent task dependency graphs.  The format is human-writable, renders natively in GitHub / GitLab markdown, and is the canonical serialisation for:

- **Cron DAG CRUD** (`POST /cron-dags`, `GET /cron-dags/{id}`, etc.)
- **Ad-hoc DAG submission** (`POST /submit-dag`)
- **Task detail DAG view** (`GET /task-status/{id}` → `dag_diagram` field)

---

## Node label grammar

Every node uses a **quoted rectangular-bracket label**:

```text
node_id["task_name[@version][(param=val, ...)]"]
```

A **router node** uses a rhombus instead, naming a `@register_router` function:

```text
node_id{"router_name[@version][(param=val, ...)]"}
```

| Section | Required | Meaning |
| --- | --- | --- |
| `task_name` | yes | Registered task name — must match a `@register_task(name=...)` declaration |
| `@version` | no | Integer task version; defaults to `0` when omitted |
| `(key=val, …)` | no | Task parameters passed to the task function; values are type-coerced (see below) |
| `{…}` | **reserved** | Output-only; appended by the generator for status / timestamps / metrics. **Stripped silently on parse** so UI-exported diagrams can be re-submitted without editing. |

A task's queue is not part of its label: it is the label on the edge into it (see [Queues](#queues)). `task_name:queue` is a parse error that names the replacement.

### Parameter value coercion

Values inside `(...)` are coerced in this order:

| Input | Result type |
| --- | --- |
| `~<base64>` | base64-decoded JSON — any JSON type (list, dict, `null`, etc.) |
| `null` (case-insensitive) | `None` |
| `true` / `false` (case-insensitive) | `bool` |
| Integer literal (`42`, `-7`) | `int` |
| Float literal (`3.14`) | `float` |
| Quoted string (`"hello"`, `'world'`) | `str` (quotes stripped) |
| Anything else | `str` |

Quoted values may contain commas and spaces: `msg="hello, world"`.

The serializer emits human-readable `key=val` for all scalar types and `null`. For complex values (lists, dicts) it emits `key=~<base64-JSON>` — a Mermaid-safe encoding that keeps the key name readable while hiding the value in a compact blob:

```text
fetch_data(limit=100, ids=~WzEsMiwzXQ==, config=~eyJyZXRyaWVzIjozfQ==)
```

---

## Edge semantics

| Arrow | Meaning |
| ----- | ------- |
| `-->` | **Success callback** — fires when the source task completes successfully. Automatically promoted to a `FanInCallback` when the destination has ≥ 2 incoming `-->` edges. |
| `-.->` | **Error callback** — fires only when the source reaches `FAILED` status (retries exhausted or unexpected exception). `CANCELLED`, `STALLED`, and `DROPPED` outcomes do **not** trigger this, nor do tasks that are still retrying. Each source node may have **at most one** `-.->` target. Diagrams with more than one `-.->` from the same source are rejected with a parse error. |
| `==>` | **Dynamic fan-out** — the source task's results drive a runtime fan-out. The destination is the arm-chain root template. See the Dynamic fan-out section below. |
| `--o` | **Fan-in boundary** — marks the arm terminal. The destination is the collector task submitted once all arm instances have completed. |

Every arrow is valid mermaid, so a jobbers diagram renders in any mermaid viewer. Fan-out was once written `-->>`, or `--"key">>` for a custom items key; mermaid rejects both, and both are now parse errors that name `==>`. A fan-out always reads `results["items"]`.

### Queues

A task's queue is the pipe label on the edge into it, on any arrow:

```mermaid
flowchart TD
    start((start)) -->|heavy| A["fetch"]
    A -->|bulk| B["transform"]
    B --> C["publish"]
    A -.->|ops| E["on_fetch_failed"]
```

`A` runs on `heavy`, `B` on `bulk`, `E` on `ops`, and `C` on `default`: an unlabelled edge means the default queue, never "the same queue as before".

- **Roots.** A root has no incoming edge, so it is labelled from a **start marker**, a circle node (`start((start))`, any id and text) that is not a task. A start marker's edges must be labelled `-->` edges, each to a node with no other predecessor.
- **Joins and collectors.** A node with several incoming edges takes its labelled edges' queue, and they must agree; unlabelled ones defer to them. A diagram that gives one node two queues is a parse error.
- **Fan-outs.** `A ==>|heavy| B` runs every arm instance's `B` on `heavy`. To spread a fan-out across queues, route each item: `A ==> R` and then `R -->|us| US["process"]`, `R -->|eu| EU["process"]`. The router's `RouteTo("process", queue="eu")` selects between the two.
- **Routers.** A router does not run on a queue, so a label on the edge *into* a router is a parse error. Label its candidates' edges instead.
- Labels follow the queue-name rule (`[a-zA-Z_][a-zA-Z0-9_]*`), and the queue must exist — see [queue-operations.md](queue-operations.md).

The generator writes the queue on every edge into a node, and draws a `start((start))` marker for a root on a non-default queue, so its output parses back to the same spec.

Edges involving a **router node** (`R{"..."}`) mean something different — see the Router nodes section below:

| Edge | Meaning |
| ----- | ------- |
| `A --> R` | The router runs **once** over `A`'s results and submits the one candidate it picks. A router takes exactly one incoming edge. |
| `A ==> R` | The router runs **once per item** in `A.results["items"]`; each item is routed independently. |
| `R --> B` | `B` is a **candidate** the router may select. A router needs at least one. |
| `R -.-> err` | The router's **degraded** path — fires when the router raises or resolves to no/several candidates. Distinct from the parent's own `A -.-> err`, which fires when `A` itself fails; one diagram may declare both, and `A --> R; A -.-> E` runs `E` on a failure of `A`. Not allowed on a per-item (`==>`) router. |

---

## Fan-in detection

Fan-in is inferred automatically from edge structure — no special syntax needed.

If two or more `-->` edges point at the same destination node, all predecessors are wired as `FanInCallback` predecessors.  The destination (collector) task is only submitted once *all* predecessors have completed successfully.

```mermaid
flowchart TD
    A["split_work"]
    B["process_chunk_a"]
    C["process_chunk_b"]
    D["merge_results"]

    A --> B
    A --> C
    B --> D
    C --> D
```

`D` is the fan-in collector.  It runs only after both `B` and `C` finish.

---

## Node ID rules

- In **user-authored diagrams**: node IDs can be any alphanumeric identifier (`A`, `fetch_step`, `branch_1`).  A fresh ULID is assigned to each on submission.
- In **system-generated diagrams** (task detail, cron DAG response): node IDs are the actual task ULIDs.  This lets the diagram be used as a lossless round-trip representation.

---

## Reserved `{...}` section

The generator (`dag_spec_to_mermaid`) only ever draws the DAG as submitted. The admin UI's Summary and Execution views of a run are built on the frontend from this output plus task records (see [interacting-with-dags.md](interacting-with-dags.md#viewing-a-run)), so the generator's line format is a contract with `frontend/src/utils/dagViews.js`. `test_generator_line_format_contract` pins it.

The generator appends a status section inside the label and colourises nodes when task status is available:

```mermaid
flowchart TD
    01JXXX["fetch_data{COMPLETED|2026-03-30T10:00Z|43ms}"]:::completed
    start((start)) -->|heavy| 01JXXX
    01JYYY["process_data{STARTED}"]:::running
    01JZZZ["merge_results{submitted}"]:::pending

    01JXXX --> 01JYYY
    01JYYY --> 01JZZZ

    classDef completed fill:#90EE90,stroke:#2D862D,color:#000
    classDef running   fill:#87CEEB,stroke:#0066CC,color:#000
    classDef pending   fill:#F0F0F0,stroke:#999,color:#000
    classDef failed    fill:#FFB3B3,stroke:#CC0000,color:#000
    classDef cancelled fill:#E0E0E0,stroke:#666,color:#000
    classDef stalled   fill:#FFD580,stroke:#CC8800,color:#000
```

The `{...}` section is **always stripped** by the parser, so copying a live-status diagram from the UI and submitting it via `POST /submit-dag` works without any edits.

---

## Full example

```mermaid
flowchart TD
    A["fetch_data(url=https://api.example.com,limit=100)"]
    start((start)) -->|heavy| A
    B["process_chunk_a"]
    C["process_chunk_b"]
    D["merge_results"]
    E["notify_slack(channel=ops)"]
    err["notify_failure(channel=alerts)"]

    A --> B
    A --> C
    B --> D
    C --> D
    D --> E
    A -.-> err
```

What this describes:

1. `A` (`fetch_data`, queue `heavy`, params `url` and `limit`) runs first.
2. `A` fans out to `B` and `C` in parallel.
3. `B` and `C` fan in to `D` — `D` runs only once both complete.
4. `D` chains to `E` (`notify_slack`).
5. If `A` fails permanently, `err` (`notify_failure`) is submitted instead.

---

## API usage

### Submit an ad-hoc DAG

```http
POST /submit-dag
Content-Type: application/json

{
  "diagram": "flowchart TD\n    A[\"fetch_data\"] --> B[\"process_data\"]"
}
```

Response:

```json
{ "root_task_ids": ["01JXXX..."] }
```

### Create a cron-scheduled DAG

```http
POST /cron-dags
Content-Type: application/json

{
  "name": "nightly_etl",
  "cron_expr": "0 2 * * *",
  "diagram": "flowchart TD\n    A[\"extract:heavy\"] --> B[\"transform\"] --> C[\"load\"]",
  "enabled": true,
  "concurrency_policy": "skip_if_running"
}
```

The `diagram` field is regenerated from the stored `DAGTaskSpec` on every `GET` response, so ULIDs replace the original node identifiers.

### View task DAG

```http
GET /task-status/01JXXX...
```

If the task is the root of a DAG (`dag_callbacks` is non-empty), the response includes:

```json
{
  "id": "01JXXX...",
  "name": "fetch_data",
  "status": "completed",
  "dag_diagram": "flowchart TD\n..."
}
```

---

## Dynamic fan-out

Dynamic fan-out lets a diagram declare that a dispatcher task's output determines how many arm instances to spawn at runtime.  The number of arms is unknown at submission time; the dispatcher task returns a list of parameter dicts and the processor spawns one arm instance per entry.

### Syntax

```mermaid
flowchart TD
    A["fetch_records"]
    B["process_record"]
    C["aggregate_results"]

    A ==> B
    B --o C
```

| Edge | Meaning |
| ---- | ------- |
| `A ==> B` | `A` is the **dispatcher**; `B` is the **arm template** (root of each arm instance). |
| `B --o C` | `B` is the **arm terminal** (last step of each arm); `C` is the **collector** submitted once all arms complete. |

### Result data convention

The dispatcher task returns a plain dict.  The processor reads a list under a configured key and spawns one arm instance per entry:

```python
@register_task(name="fetch_records", version=1)
async def fetch_records(**kwargs) -> dict:
    records = await db.fetch_pending()
    return {"items": [{"record_id": r.id} for r in records]}
```

**Items key:** always `"items"`.  Each entry is shallow-merged into the arm template's static parameters (entry values take precedence over template defaults).

If the key is missing or its value is not a list, the processor submits the collector immediately (zero-arm degenerate case) and logs a warning.

### Multi-step arm chain

The arm template can itself be a chain of tasks connected by `-->` edges:

```mermaid
flowchart TD
    A["fetch_records"]
    B["start_processing"]
    E["finish_processing"]
    C["aggregate_results"]

    A ==> B
    B --> E
    E --o C
```

Each arm instance runs `B → E`.  The `--o` edge identifies `E` as the terminal that fans into `C`.

### Static fan-in within each arm

An arm chain can contain its own static fan-in:

```mermaid
flowchart TD
    A["fetch_records"]
    B["split_chunk"]
    B1["process_part_a"]
    B2["process_part_b"]
    D["merge_chunk"]
    C["aggregate_all"]

    A ==> B
    B --> B1
    B --> B2
    B1 --> D
    B2 --> D
    D --o C
```

`B1` and `B2` are a static fan-in within each arm instance.  `D` is the arm terminal.

### Nested fan-out

An arm task can itself be a dispatcher, producing a nested fan-out:

```mermaid
flowchart TD
    A["split_batches"]
    B["process_batch"]
    D["aggregate_batch"]
    R["process_record"]
    C["aggregate_all"]

    A ==> B
    B ==> R
    R --o D
    D --o C
```

`B` dispatches an inner fan-out over `R`.  `R` instances fan into `D` (inner collector); `D` instances fan into `C` (outer collector).  Each outer arm instance stays open until its `D` has run, so `C` waits for every inner fan-out.

A nested fan-out can sit anywhere in its arm. It can come later in the chain
(`A ==> X; X --> B; B ==> R; R --o D; D --o C`); `B` can have other successors beside its fan-out
(`B --> Q`); and work can follow the inner collector (`D --> Z; Z --o C`). The outer collector waits for
all of it, because each arm instance is tracked as a unit: it is finished when nothing in it is still
running or waiting to run.

### Node IDs in live diagrams

In system-generated diagrams (task detail view), arm nodes are expanded with their actual execution ULIDs.  This means each arm instance appears as a distinct node in the diagram, and the manager UI can link each node to `GET /task-status/{id}` for per-arm statistics.

### Constraints

- Each dispatcher node may have **at most one** `==>` edge.  Multiple fan-out edges from the same source are rejected with a parse error.
- Each arm terminal may have **at most one** `--o` edge.
- `--o` cannot be used as a generic Mermaid circle-head arrow in Jobbers diagrams; it always means "fan-in boundary".
- An arm is its own scope: everything reachable from the `==>` target through `-->` and `-.->`
  edges, up to the `--o` edges. The arm is entered only by its `==>` and left only by `--o`. Any
  other edge across that boundary is a parse error, for example `Z --> Y` from outside into the arm,
  or `X --> C` from an arm node to the collector. Each arm is cloned once per item, so an edge
  between it and an outside node has no meaning.
- Every `--o` leaving one arm must reach the same collector. A node belongs to at most one arm, so
  two fan-outs cannot share arm nodes. `--o` outside an arm is a parse error.
- Error callbacks (`-.->`) work on any node: the dispatcher, any node inside an arm (including its
  last step), and a collector. Inside an arm, the error handler runs inside that arm instance. As for
  any failure in an arm, the arm stays open until the failed task is resumed; see
  [When an arm fails](dag-composition.md#when-an-arm-fails).

---

## Router nodes

A router node picks **which task** handles a payload at runtime. Rectangles are tasks; diamonds are routers.

```mermaid
flowchart TD
    A["measure_payload"]
    R{"route_by_size(threshold=100)"}
    B["fast_path"]
    C["slow_path"]
    D["report"]
    err["notify_bad_route"]

    A --> R
    R --> B
    R -->|heavy| C
    B --> D
    C --> D
    R -.-> err
```

When `A` completes, `route_by_size` runs and selects `fast_path` or `slow_path`. Only the selected branch is ever submitted.

### Writing a router

```python
from jobbers.registry import register_router
from jobbers.models.router import RouteTo

@register_router(name="route_by_size", version=1)
def route_by_size(results: dict, *, threshold: int) -> str | RouteTo | None:
    if results["bytes"] < threshold:
        return "fast_path"
    return RouteTo("slow_path", queue="heavy")
```

- `results` is the parent task's result dict — or, in per-item mode, one **item** from it.
- Keyword arguments come from the node label's `(key=val, ...)`.
- Routers must be plain `def`, not `async def`. They run inline on the worker's event loop during
  callback handling, so they must be fast, pure, and do no I/O. `async def` is rejected at registration.
- Routers are loaded by the same `task_module` import that loads tasks — define them alongside your
  `@register_task` functions; no extra CLI flag is needed.

### The return value is a selector

`RouteTo` narrows the router's **declared candidates**; it does not name a free-form destination. This
keeps the diagram a complete description of what can happen.

| Return value | Behaviour |
| --- | --- |
| `None` | The path ends; nothing is submitted. |
| `"fast_path"` | Shorthand for `RouteTo("fast_path")`. |
| `RouteTo(task)` | Match by name. **Ambiguous** (and an error) when several candidates share that name. |
| `RouteTo(task, queue="priority")` | Match by name *and* queue. |
| `RouteTo(task, version=2)` | Match by name *and* version; combine with `queue` as needed. |

A selection matching zero or more than one candidate is an error (see Failure handling below).

### Same task, different queues

Candidates may share a task name as long as their queue or version differs — routing a subset of work
to a higher-priority queue is the motivating case:

```mermaid
flowchart TD
    A["classify_order"]
    R{"route_by_tier"}
    P["fulfil_order"]
    S["fulfil_order"]
    C["confirm"]

    A --> R
    R -->|priority| P
    R -->|standard| S
    P --> C
    S --> C
```

```python
@register_router(name="route_by_tier", version=1)
def route_by_tier(results) -> RouteTo:
    return RouteTo("fulfil_order", queue="priority" if results["tier"] == "gold" else "standard")
```

Each queue's capacity and rate limits stay the operator's call — see [resource-management.md](resource-management.md).

### Converging branches are not a fan-in

Above, `C` has two incoming `-->` edges, which would normally promote it to a `FanInCallback`. Because
both predecessors are branches of the same router, exactly one ever runs, so each is wired as a plain
success callback instead and `C` fires as soon as the taken branch completes.

A node fed by **both** a router branch and an unconditional predecessor is rejected at parse time: a
fan-in set cannot be sized when one of its predecessors may never run.

An ordinary fan-in *inside* a single branch works normally — those predecessors all run together.

### Per-item routing

A `==>` edge into a router routes every item of the dispatcher's result list independently, so one
fan-out can spread arms across several queues:

```mermaid
flowchart TD
    A["fetch_records"]
    R{"route_by_region"}
    US["process_record"]
    EU["process_record"]
    C["aggregate"]

    A ==> R
    R -->|us| US
    R -->|eu| EU
    US --o C
    EU --o C
```

```python
@register_router(name="route_by_region", version=1)
def route_by_region(item) -> RouteTo | None:
    return RouteTo("process_record", queue=item["region"])
```

The router receives one item at a time. Returning `None` for an item drops it — that item contributes
no arm. `C`'s fan-in is sized from the arms actually spawned, so it still fires exactly once. Every
candidate's arm must terminate at the same `--o` collector.

### Routers and fan-outs together

Outside an arm, a router and a fan-out compose freely:

| Shape | Example |
| ----- | ------- |
| Route after a fan-out completes | `A ==> X; X --o C; C --> R; R --> D` |
| Fan out from a router's choice | `A --> R; R --> B; B ==> X; X --o C` |
| Route on a fan-out's error node | `A ==> X; X --o C; A -.-> E; E --> R` |
| Fan out from a degraded node | `R -.-> D; D ==> X; X --o C` |
| Route after a nested fan-out's outer collector | `A ==> B; B ==> X; X --o IC; IC --o OC; OC --> R` |

Edge declaration order does not matter. **Inside an arm**, routers work too:

| Shape | Example |
| ----- | ------- |
| Route each item into its arm (per-item) | `A ==> R; R --> US; R --> EU; US --o C; EU --o C` |
| Route partway through an arm | `A ==> X; X --> R; R --> F; R --> S; F --o C; S --o C` |

The collector waits for whichever branch each arm's router picked. If a router inside an arm
declines (returns `None`), that arm ends at the router's parent, and the parent's results are what the
collector receives for it.

**An edge out of a dispatcher means "after the dispatcher"**, like any other edge. In
`B ==> X; X --o C; B --> J`, `J` runs as soon as `B` completes, alongside the fan-out, and reads
`B`'s results. To make something wait for the fan-out, start its edge at the collector: `C --> J`.

### Failure handling

A router that raises, is unregistered, or makes a selection matching zero or several candidates
produces a **placeholder task** — `jobbers__rerun_router`, carrying the router node's own id. The
parent task stays `COMPLETED` (it did its own work correctly) with its own `errors` untouched, and its
unrelated callbacks still fire. Returning `None` is *not* a failure: it is a deliberate decline, and
how you drop an item in per-item mode.

Which of two shapes you get depends on whether the router declares a `-.->` edge **off the rhombus**
(`R -.-> D`). An error edge off the *parent* (`A -.-> E`) is a different thing entirely — it fires when
`A` fails, in which case the routing never ran at all — and does not make a router fall back. There is
no separate policy to set:

| | no `R -.->` (**halt**) | `R -.->` declared (**fall back**) |
| --- | --- | --- |
| Placeholder status | `FAILED` | `COMPLETED`, with the error in `errors` |
| Branch | not run | the `-.->` node runs instead |
| Inherits the parent's fan-in | yes — the collector waits on the placeholder | no — the `-.->` node does |
| DAG run status | stuck; resumable | `degraded` |
| In the DLQ | yes (`DeadLetterPolicy.SAVE`) | no |

The placeholder runs on the parent's queue and shares the router node's id, so the rhombus in a
rendered diagram carries its state: red when halted, amber (`degraded`) when the fallback was taken,
and the usual purple when the router resolved normally — purple means "decision point", and the node
that went green is the candidate it picked.

**Resuming a halted router.** Deploy a fix, then `POST /dags/{dag_run_id}/resume`. The placeholder is
`FAILED`, so it is already a stuck task; resuming re-runs the router against the parent's *stored*
results. The parent is never re-run and siblings are never re-triggered. Because candidate ids are
assigned at parse time, the re-run submits the same task id it would have the first time, so resuming
twice is harmless. `GET /dags/{dag_run_id}/resume-check` says up front whether the run is still
resumable — the run's whole task history has to be intact, which is the same requirement every resume
has.

Metrics: `router_failures` (tagged `router`, and `reason` — `unregistered` / `raised` /
`no_candidate` / `ambiguous` / `invalid_return`) and `router_fallbacks` (tagged `router`).
`halted = router_failures - router_fallbacks`. An unregistered router is the one transient reason — a
rolling deploy where some workers lack it — and is recorded as `retryable` on the placeholder.

**Per-item mode** is all-or-nothing: the first item the router cannot route abandons the *whole*
fan-out — no arm, no collector, no fan-in set — and leaves a `FAILED` placeholder exactly as the halt
shape above does. Partial dispatch would be worse than none: the collector's fan-in set would be sized
for arms that exist alongside arms that never will. Because nothing was submitted, a resume simply
re-drives the entire `DynamicFanOutCallback` (which the placeholder carries) with freshly minted arm
and collector ids; there is no half-built fan-out to reconcile against. There is no fall-back shape,
which is why `R -.->` on a per-item router is a parse error — a degraded node would have to stand in
for some items and not others.

### Constraints

- A router needs at least one `-->` candidate, and **exactly one** incoming edge — it cannot be a
  DAG root, be fed by two parents, or be reached by both `-->` and `==>`. Candidate ids are assigned
  at parse time, so a second parent would submit the same candidate task ids a second time. Give each
  parent its own router node.
- A candidate's only incoming edge is its router's. Another path into it (`A --> B`, `A ==> B`,
  `X --o B`, `X -.-> B` where `B` is a candidate) is a parse error for the same reason.
- A degraded node's only incoming edge is its router's `-.->`. Two routers cannot share one
  (`R1 -.-> D; R2 -.-> D`), and neither can a router and a task (`R -.-> D; X --> D` or `X -.-> D`):
  `D`'s id is pre-assigned, so two failures would submit it twice, and making that safe would need an
  implicit fan-in. Draw one degraded node per router. Together with the candidate rule, this means no
  task is reachable from two routers, whether as a choice or as a fallback.
- Candidates must be tasks: router chaining (`R1 --> R2`) is not supported. A candidate may itself
  feed a router (`R1 --> B; B --> R2`) — that is a task between the two, not chaining, and nests to
  any depth.
- Candidates must be distinguishable — no two may share the same `(name, version, queue)`.
- A router cannot be a dispatcher (`R ==>`), an arm terminal (`R --o`), a collector (`X --o R`), or the
  target of an error edge (`X -.-> R`).
- A **per-item** router (reached by `==>`) cannot declare a degraded edge (`R -.-> D`); the fan-out is
  all-or-nothing. Put the `-.->` on the dispatcher to handle the dispatcher's own failure.
- A queue label on the edge into a router is a parse error; routers do not run on a queue.
- A router selects at most one candidate. Conditional broadcast is not expressible.

---

## Known limitations

| Feature | Status |
| ------- | ------ |
| Multiple `-.->` error edges from the same source node | **Parse error.** The parser rejects diagrams with more than one error edge per source. |
| An edge crossing a fan-out arm boundary, other than `==>` in and `--o` out | **Parse error.** An arm is cloned per item. |
| Multiple arm template chains from one dispatcher | **Not supported.** Each dispatcher has a single arm template. |
| Router chaining (`R1 --> R2`) | **Parse error.** Candidates must be task nodes. |
| A router selecting several candidates | **Not supported.** One candidate, or none. |
| A router with two incoming edges | **Parse error.** Exactly one parent; one router node per parent. |
| A candidate with an incoming edge besides its router's | **Parse error.** It would be submitted twice. |
| A degraded node shared by two routers, or with any other incoming edge | **Parse error.** It would be submitted twice; give each router its own degraded node. |
| A node fed by both a router branch and an unconditional edge | **Parse error.** The fan-in set cannot be sized. |
| A join mixing an error path with any other predecessor (`A --> B; A -.-> E; E --> C; B --> C`) | **Parse error.** An error path runs only if its source fails, so the join's set cannot be sized. A join wholly inside one error path is fine. |
| A degraded edge on a per-item router (`A ==> R; R -.-> D`) | **Parse error.** The fan-out is all-or-nothing; see Failure handling. |

---

## Implementation notes

- **Parser**: custom regex-based (`jobbers/utils/mermaid_dag.py`), no third-party mermaid library required.  The grammar is small enough that a purpose-built parser is simpler and has zero extra dependencies.  If the grammar grows substantially, [`lark`](https://github.com/lark-parser/lark) (pure Python) is the recommended upgrade path.
- **Frontend rendering**: [`mermaid`](https://www.npmjs.com/package/mermaid) npm package.
- **Frontend validation**: [`@mermaid-js/parser`](https://www.npmjs.com/package/@mermaid-js/parser) npm package for real-time syntax checking in the editor.
