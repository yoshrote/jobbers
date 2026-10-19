# Mermaid parser: arms as subgraphs, bottom-up wiring

Status: **implemented** on `decision-nodes` (steps 1–6).

One finding from implementing it: the runtime test for step 5 showed that a nested
fan-out's outer collector never fired. That includes the canonical arm-root shape,
which predates this plan. `Task.generate_callbacks` built the collector from the arm's
callback spec, which was captured before `_delegate_outer_fan_in` added the outer
obligation to the pre-saved collector. It now takes the pre-saved copy's callbacks.
Only mock-based tests had covered the delegation.

**Superseded in part by [arm-instance-scopes.md](arm-instance-scopes.md).** The runtime now
tracks arms as scopes too, so rule 4 of §2.2 ("hand-offs are tails") is lifted: a `-->`
router inside an arm, a nested dispatcher with its own successors, and work after a
nested collector are all legal. The pre-saved-callbacks fix above went away with the
delegation it worked around. Rules 1-3 stand.

Audience: jobbers maintainers, and a future session picking this up cold.

## 1. Problem

`parse_mermaid_dag` builds a mutable `DAGNode` graph. `.then()` / `DAGNode.merge()`
hold live references, but a `DynamicFanOutCallback` or `RouterCallback` **snapshots**
the nodes it carries with `to_spec()` at the moment it is built. Anything attached to
one of those nodes afterwards is silently missing from the submitted spec.

That has produced a series of "X vanishes with no parse error" bugs, each fixed with
its own ordering rule: `_topo_dispatchers` (nested fan-outs), a nesting-depth sort
(nested routers), and most recently a combined dependency-ordered pass (a router on a
collector, an arm node, or a fan-out's error node). Each fix was another ordering
scheme layered on the builder.

Separately, fan-out arms are identified by a global BFS (`arm_node_ids`) plus a
recursive collector search (`_find_arm_collector`). Neither knows where an arm's
boundary is, so edges that cross it are not validated. On the parser as of this
plan, all of these parse without error:

| Diagram | What happens |
| --- | --- |
| `A -->> X; X --> Y; Y --o C; Z --> Y` | `Z --> Y` silently dropped |
| `A -->> X; X --> M; M --o C; X --> C` | `X --> C` silently dropped |
| `A -.-> E` with `A` a leaf (top level, arm terminal, or collector) | `E` silently dropped |
| `A -->> R; R --> US; R --> EU; US --> M; EU --> M; M --o C` | `M` wired as a fan-in on two mutually exclusive branches; never fires |
| `A -->> B; B -->> Y; Y --o IC; IC --o OC; B --> Q` | parses; the outer collector fires before `B`'s nested fan-out finishes |
| `A -->> X; B -->> X; X --o C` | one arm claimed by two fan-outs |

And one shape the runtime supports but the parser rejects:
`A -->> X; X --> B; B -->> Y; Y --o IC; IC --o OC` (a nested fan-out mid-arm).

## 2. Design

### 2.1 Bottom-up wiring

Wire every node's callbacks only after every node downstream of it is complete. That
is a memoised post-order walk (`_finish(nid)`): before attaching a node's fan-out or
router callback, finish everything that callback will snapshot (arm entries, collector,
candidates, error and degraded nodes) and the node's own chain successors. A snapshot
can then never miss anything, by construction rather than by an ordering rule. A node
re-entered while it is still being finished is a cycle and a parse error.

`.then()` / `merge()` stay as they are. They are live, so their order never mattered.

This replaces `_topo_dispatchers`, the nesting-depth sort and the step-ordering pass.

### 2.2 Arms are scopes

Every task node belongs to exactly one **scope**: the top level, or the arm of one
fan-out (the innermost one, for nested fan-outs). An arm's scope is computed by
walking from its entry (the `-->>` target, or a per-item router's candidates) through
`-->` and `-.->` edges. A nested dispatcher is treated as one compound node: the walk
skips its arm (which is its own scope) and continues at its collector. Walking stops
at `--o` edges, which leave the arm.

Rules, each checked once against scopes rather than per shape:

1. **One owner.** A node claimed by two arms is a parse error.
2. **No crossing edges.** A `-->` or `-.->` edge must join two nodes in the same scope.
   The only ways in and out of an arm are its `-->>` entry and its `--o` exits.
3. **One collector.** Every `--o` leaving an arm goes to the same collector, and there
   is at least one.
4. **Hand-offs are tails.** Inside an arm, completion is tracked by the arm's
   terminals. A step that hands its work off asynchronously can only be a tail:
   - a `-->` router may not sit in an arm (unchanged rule);
   - a nested dispatcher may not have its own `-->` successors, and its collector must
     leave the arm directly with `--o`. The nested collector inherits the arm's fan-in
     obligation (`propagate_fan_in`). Anything after it would run untracked.

With rule 4, a nested fan-out *mid-arm* (`X --> B; B -->> ...`) becomes legal: `B` is
`X`'s chain terminal, and its fan-out hands the obligation on to its collector.

### 2.3 One fan-in classification

Arm-internal fan-in is currently a separate pass with no router awareness: any node
with 2+ predecessors becomes a fan-in. That is why converging per-item branches hang.
With scopes, one predecessor map and one `_classify_predecessors` call cover every
scope. Predecessors are always same-scope (rule 2), and per-item candidates already
carry branch tags.

### 2.4 Every edge is consumed

Any edge that does not end up in the spec is a parse error. That catches the
silently-dropped leaf error edge. Supporting it properly needs a node-level error
callback in the model (error callbacks currently ride on success callbacks). That is
out of scope here, so for now it is rejected with a message saying so.

## 3. Out of scope

- Runtime changes. The spec format is unchanged, and every currently valid diagram
  produces the same spec, modulo fresh ULIDs.
- Collapsed arm rendering. Scopes give the generator what it needs:
  - render an arm as one `[["name ×N · k failed"]]` subroutine node;
  - make it a mermaid `click` target on `DagDetail.jsx` that opens the arm's own
    subgraph and instance list.

  Superseded: arm rendering now lives on the frontend (`frontend/src/utils/dagViews.js`,
  Summary and Execution views). The backend keeps only the plan view, and
  `expand_fanouts` was removed.
- A `-->` router inside an arm. That needs a successful routing to hand its parent's
  fan-in obligation to the chosen branch (see code review finding 6).
- Node-level error callbacks (§2.4).

## 4. Steps

1. Scope computation and rules 1–4 replace `arm_root_ids`, `arm_node_ids`,
   `_find_arm_collector` and `dispatcher_collectors`.
2. One predecessor map plus classification for all scopes; delete the arm-internal
   wiring pass.
3. `_finish` post-order replaces the wiring-order pass.
4. Consumed-edge check, which rejects leaf error edges.
5. Tests: each row of the §1 table, mid-arm nested fan-out (parse, plus a runtime test
   of the fan-in hand-off), and the existing parser and runtime suites unchanged.
6. Docs: `docs/mermaid-dag-spec.md` constraints and known limitations, and the
   CLAUDE.md parser note.
