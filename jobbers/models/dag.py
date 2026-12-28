"""
DAG node classes for describing task dependency graphs.

- `DAGTaskSpec` — pre-configured task specification with a pre-assigned ULID.
- `SimpleCallback` — submit a task immediately when the parent completes.
- `FanInCallback` — submit a task only after *all* fan-in predecessors complete;
  uses a Redis set to track remaining predecessor IDs.
- `DAGCallback` — discriminated union of the callback types.
- `DAGNode` — fluent builder for constructing the DAG graph; call `to_task()` on
  root nodes to get `Task` objects ready for submission via `StateManager.submit_dag`.

## Usage

**Linear chain:**

```python
a = DAGNode("fetch_data")
b = DAGNode("process_data")
c = DAGNode("save_results")
a.then(b)
b.then(c)
```

**Fan-out then fan-in (diamond):**

```python
root = DAGNode("split_work")
branch_a = DAGNode("process_chunk_a")
branch_b = DAGNode("process_chunk_b")
collector = DAGNode("merge_results")

root.then(branch_a, branch_b)
DAGNode.merge(branch_a, branch_b, into=collector)
```

**Error callbacks:**

Pass `on_error` to `then()` or `merge()` to submit a task when a node fails
permanently (status `FAILED`, after its retries). `CANCELLED`, `STALLED`,
`DROPPED` and `CONTINUATION_FAILED` do not fire it. The error
task receives `parent_ids=[failing_task.id]` so it can look up the failure
details via `await get_current_task().parent_results()`.

```python
# Fire a notification task if "process_data" fails:
err = DAGNode("notify_failure", parameters={"channel": "ops"})
a.then(b, on_error=err)

# Fire a shared error handler if any fan-in predecessor fails:
err = DAGNode("handle_pipeline_error")
DAGNode.merge(branch_a, branch_b, into=collector, on_error=err)
```

Error callbacks only fire on *permanent* failure — tasks that are being retried
do not trigger them. The error node itself is a plain `DAGNode` and can have its
own `then()` chain if further steps are needed on failure.
"""

from __future__ import annotations

import datetime as dt  # noqa: TC003 -- resolved at runtime by Pydantic (DAGRunSummary.submitted_at)
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING, Annotated, Any, Literal, Self, get_args, get_origin, get_type_hints

from pydantic import BaseModel, Field, field_serializer, model_validator
from ulid import ULID

from jobbers.models.router import RouterFailureReason, RouterMode
from jobbers.models.task_status import TaskStatus

# ---------------------------------------------------------------------------
# Serialisable specs (stored inside Task.dag_callbacks in Redis)
# ---------------------------------------------------------------------------


class DAGTaskSpec(BaseModel):
    """
    Serialisable specification for a single task node.

    The `id` is pre-assigned at DAG construction time so that fan-in sets can
    reference it before the task is ever submitted.
    """

    id: ULID = Field(default_factory=ULID)
    name: str
    queue: str = "default"
    version: int = 0
    parameters: dict[str, Any] = {}
    dag_callbacks: list[DAGCallback] = []

    @field_serializer("id", when_used="json")
    def serialize_id(self, value: ULID) -> str:
        return str(value)

    def fresh_copy(self) -> tuple[DAGTaskSpec, dict[ULID, ULID]]:
        """
        Return a copy of this spec tree with brand-new ULIDs for every node.

        Fan-in keys (`dag:fan-in:{old_id}`) are rewritten to reference the new
        collector IDs so runs of the same cron entry never share Redis keys.

        Returns `(fresh_spec, id_map)` where `id_map` maps old → new ULID.
        """
        id_map: dict[ULID, ULID] = {}
        return self._remap(id_map), id_map

    def _remap(self, id_map: dict[ULID, ULID]) -> DAGTaskSpec:
        """Recursively rebuild this spec with remapped ULIDs and fan_in_keys."""
        new_id = id_map.setdefault(self.id, ULID())
        new_callbacks: list[DAGCallback] = []
        for cb in self.dag_callbacks:
            if isinstance(cb, SimpleCallback):
                new_err = cb.error_callback._remap(id_map) if cb.error_callback else None
                new_callbacks.append(
                    SimpleCallback(
                        task=cb.task._remap(id_map),
                        error_callback=new_err,
                    )
                )
            elif isinstance(cb, FanInCallback):
                new_err = cb.error_callback._remap(id_map) if cb.error_callback else None
                new_child = cb.task._remap(id_map)
                new_collector_id = id_map.setdefault(cb.task.id, new_child.id)
                new_fan_in_key = f"dag:fan-in:{new_collector_id}"
                new_callbacks.append(
                    FanInCallback(
                        task=new_child,
                        fan_in_key=new_fan_in_key,
                        error_callback=new_err,
                    )
                )
            elif isinstance(cb, ErrorCallback):
                new_callbacks.append(ErrorCallback(error_callback=cb.error_callback._remap(id_map)))
            elif isinstance(cb, RouterCallback):
                new_err = cb.error_callback._remap(id_map) if cb.error_callback else None
                new_degraded = cb.degraded_callback._remap(id_map) if cb.degraded_callback else None
                new_callbacks.append(
                    RouterCallback(
                        router=cb.router._remap(id_map),
                        error_callback=new_err,
                        degraded_callback=new_degraded,
                    )
                )
            else:
                # DynamicFanOutCallback: remap the arm source and collector specs
                new_err = cb.error_callback._remap(id_map) if cb.error_callback else None
                new_callbacks.append(
                    DynamicFanOutCallback(
                        arm_root=cb.arm_root._remap(id_map) if cb.arm_root is not None else None,
                        arm_router=cb.arm_router._remap(id_map) if cb.arm_router is not None else None,
                        collector=cb.collector._remap(id_map),
                        fan_in_ttl=cb.fan_in_ttl,
                        error_callback=new_err,
                    )
                )
        return DAGTaskSpec(
            id=new_id,
            name=self.name,
            queue=self.queue,
            version=self.version,
            parameters=self.parameters,
            dag_callbacks=new_callbacks,
        )


class SimpleCallback(BaseModel):
    """Submit `task` immediately when the parent task completes."""

    type: Literal["simple"] = "simple"
    task: DAGTaskSpec
    error_callback: DAGTaskSpec | None = None  # Submit when the parent task fails permanently


class FanInCallback(BaseModel):
    """
    Submit `task` only once all fan-in predecessors have completed.

    `fan_in_key` is a Redis key for a set of pending predecessor task IDs.
    Each predecessor removes its own ID via `TaskStateProtocol.fan_in_complete`;
    when the set becomes empty the collector task is submitted.
    """

    type: Literal["fan_in"] = "fan_in"
    task: DAGTaskSpec
    fan_in_key: str  # Redis SSET key tracking remaining predecessors
    error_callback: DAGTaskSpec | None = None  # Submit when this predecessor fails permanently


class ErrorCallback(BaseModel):
    """
    Submit ``error_callback`` when the parent task fails permanently; nothing on success.

    Every other callback carries an optional ``error_callback`` alongside its success
    path, so a node's ``-.->`` edge normally rides on one of them. A node with no
    success path -- a leaf, an arm's last step, a collector with nothing after it -- has
    nothing to carry one, and this callback is how its error handler is recorded.
    ``generate_error_callbacks`` treats it like any other (deduplicating by spec id), and
    ``generate_callbacks`` ignores it.
    """

    type: Literal["error"] = "error"
    error_callback: DAGTaskSpec


# The dispatcher result key a declarative fan-out reads its items from. Fixed: a
# diagram has no way to name another, so neither does the callback.
FANOUT_ITEMS_KEY = "items"


class DynamicFanOutCallback(BaseModel):
    """
    Declarative dynamic fan-out driven by the dispatcher task's result data.

    The processor reads arm parameters from the dispatcher task's results and
    spawns one arm instance per entry.

    ``arm_root`` is a template ``DAGTaskSpec`` for the root of each arm chain.
    Each entry in ``dispatcher.results["items"]`` (a list of dicts) is
    shallow-merged into the arm root's parameters (entry values take precedence
    over the template's static parameters).

    ``collector`` is submitted once every arm instance has finished: each instance
    is tracked as a scope (``Task.scope_id``) that closes when it has no pending
    work left. The collector keeps its spec id; it is also the fan-out's id.

    This callback type is produced by the mermaid parser when it encounters a
    ``==>`` fan-out edge.  Task functions that need runtime control over arm
    structure should continue to use ``DynamicFanOut`` / ``TaskResult`` instead.
    """

    type: Literal["dynamic_fanout"] = "dynamic_fanout"
    arm_root: DAGTaskSpec | None = None
    # Set instead of ``arm_root`` when the arm root is chosen per item by a
    # router (mermaid ``A ==> R``). Exactly one of the two is always set.
    arm_router: RouterSpec | None = None
    collector: DAGTaskSpec
    fan_in_ttl: int | None = None
    error_callback: DAGTaskSpec | None = None

    @model_validator(mode="after")
    def _check_arm_source(self) -> Self:
        if (self.arm_root is None) == (self.arm_router is None):
            raise ValueError("DynamicFanOutCallback requires exactly one of arm_root or arm_router")
        return self


class RouterSpec(BaseModel):
    """
    Serialisable specification for a router node (a mermaid rhombus).

    ``router``/``version`` name a ``@register_router`` function; ``parameters``
    come from the node label. ``candidates`` are the task nodes the router's
    outgoing ``-->`` edges point at -- the router selects exactly one of them,
    or none.

    ``id`` is pre-assigned so generated diagrams can give the router node a
    stable identifier alongside the task ULIDs.
    """

    id: ULID = Field(default_factory=ULID)
    router: str
    version: int = 0
    parameters: dict[str, Any] = {}
    candidates: list[DAGTaskSpec] = []

    @field_serializer("id", when_used="json")
    def serialize_id(self, value: ULID) -> str:
        return str(value)

    def _remap(self, id_map: dict[ULID, ULID]) -> RouterSpec:
        return RouterSpec(
            id=id_map.setdefault(self.id, ULID()),
            router=self.router,
            version=self.version,
            parameters=self.parameters,
            candidates=[c._remap(id_map) for c in self.candidates],
        )


class RouterCallback(BaseModel):
    """
    Run a router when the parent task completes and submit the candidate it picks.

    Produced by the mermaid parser for a ``parent --> R`` edge into a rhombus
    node. The router runs synchronously during callback handling; see
    ``TaskProcessor._handle_router``.
    """

    type: Literal["router"] = "router"
    router: RouterSpec
    # Submit when the *parent* task fails permanently -- the same meaning this field has on
    # every other callback, from a `parent -.-> E` edge. The routing never ran in that case.
    error_callback: DAGTaskSpec | None = None
    # Submit when the *routing* fails (the router raises, or matches no/ambiguous candidate),
    # from an `R -.-> D` edge off the rhombus itself. The parent completed fine; this is the
    # degraded path that absorbs a router failure. Keeping it distinct from `error_callback`
    # is what lets one diagram declare both: `A --> R; A -.-> E; R -.-> D`.
    degraded_callback: DAGTaskSpec | None = None


class RouterPlaceholderParams(BaseModel):
    """
    The stored ``parameters`` of a ``jobbers__rerun_router`` placeholder.

    A model rather than a bare dict because these keys are a contract across two modules
    and a storage round trip: ``TaskProcessor`` writes them when a routing fails, and the
    ``jobbers__rerun_router`` system task reads them back, possibly in a later process on
    a different deploy. As loose dict keys, renaming one was a ``KeyError`` at best and a
    silently wrong resume at worst -- a missing ``mode`` reads as ``SIMPLE`` and would
    re-run one selection where the whole fan-out needed re-driving.

    Typing the nested specs also means the round trip is validated at the boundary
    instead of being re-parsed by hand at the read site.

    ``fanout_callback`` is set only in ``PER_ITEM`` mode, where re-running means rebuilding
    the entire fan-out rather than repeating one selection.
    """

    router_spec: RouterSpec
    parent_id: ULID
    reason: RouterFailureReason
    retryable: bool
    mode: RouterMode = RouterMode.SIMPLE
    fanout_callback: DynamicFanOutCallback | None = None

    @field_serializer("parent_id", when_used="json")
    def serialize_parent_id(self, value: ULID) -> str:
        return str(value)

    @model_validator(mode="after")
    def _check_fanout_matches_mode(self) -> Self:
        if (self.mode is RouterMode.PER_ITEM) != (self.fanout_callback is not None):
            raise ValueError("fanout_callback is required for PER_ITEM mode and only for that mode")
        return self


# Pydantic discriminated union – serialises/deserialises by the ``type`` field.
DAGCallback = Annotated[
    SimpleCallback | FanInCallback | DynamicFanOutCallback | RouterCallback | ErrorCallback,
    Field(discriminator="type"),
]

# Allow self-referential DAGTaskSpec.dag_callbacks and the forward ref to RouterSpec.
DynamicFanOutCallback.model_rebuild()
DAGTaskSpec.model_rebuild()
RouterPlaceholderParams.model_rebuild()


def collect_fan_in_keys(spec: DAGTaskSpec) -> dict[str, set[ULID]]:
    """
    Walk a DAGTaskSpec tree and return a mapping of fan_in_key → set of predecessor task IDs.

    Used to pre-populate Redis fan-in tracking sets before submitting a DAG rooted at *spec*.
    """
    result: dict[str, set[ULID]] = {}
    visited: set[ULID] = set()

    def _walk(s: DAGTaskSpec) -> None:
        if s.id in visited:
            return
        visited.add(s.id)
        for cb in s.dag_callbacks:
            if isinstance(cb, ErrorCallback):
                # No success path to walk; error subtrees are not pre-populated here, the
                # same as an error_callback carried on any other callback.
                continue
            if isinstance(cb, RouterCallback):
                # Only one candidate is ever submitted, and which one is unknown
                # until the router runs, so candidate subtrees' fan-in sets are
                # initialised at routing time (TaskProcessor._handle_router)
                # rather than pre-populated here for branches that may never run.
                continue
            if isinstance(cb, DynamicFanOutCallback):
                # Arm fan-in sets are initialised at runtime by the processor, so
                # the arm source is intentionally not walked here. The collector,
                # however, may itself feed into further static fan-ins (e.g.
                # `collector --> D` in a mermaid diagram) — those need
                # pre-populating like any other static edge, so walk into it.
                _walk(cb.collector)
                continue
            if isinstance(cb, FanInCallback):
                result.setdefault(cb.fan_in_key, set()).add(s.id)
            _walk(cb.task)

    _walk(spec)
    return result


# ---------------------------------------------------------------------------
# Builder (not stored in Redis directly – used to construct Tasks)
# ---------------------------------------------------------------------------


class DAGNode:
    """
    Fluent builder for constructing a task DAG.

    Each node is assigned a `ULID` at construction time.  Nodes are linked
    via `then` (fan-out / chain) and `merge` (fan-in).  When the graph is fully
    described, call `to_task` on each root node to obtain a `Task` ready for
    submission.  Pass all root nodes to `StateManager.submit_dag` so that
    fan-in Redis sets are initialised before execution begins.
    """

    def __init__(
        self,
        name: str,
        *,
        queue: str = "default",
        version: int = 0,
        parameters: dict[str, Any] | None = None,
        task_id: ULID | None = None,
    ) -> None:
        self._id: ULID = task_id or ULID()
        self._name = name
        self._queue = queue
        self._version = version
        self._parameters: dict[str, Any] = parameters or {}
        # (successor_node, fan_in_key or None, error_node or None)
        self._successors: list[tuple[DAGNode, str | None, DAGNode | None]] = []
        # DynamicFanOutCallback entries declared via the mermaid parser (==> / --o edges).
        self._fanout_callbacks: list[DynamicFanOutCallback] = []
        # RouterCallback entries declared via the mermaid parser (--> into a rhombus node).
        self._router_callbacks: list[RouterCallback] = []
        # Error handler with no success path to ride on (see on_error / ErrorCallback).
        self._error_node: DAGNode | None = None

    @property
    def id(self) -> ULID:
        """Pre-assigned task ULID for this node."""
        return self._id

    @property
    def queue(self) -> str:
        """The queue this node's task runs on."""
        return self._queue

    # ------------------------------------------------------------------
    # Graph construction helpers
    # ------------------------------------------------------------------

    def then(
        self,
        *nodes: DAGNode,
        on_error: DAGNode | None = None,
    ) -> DAGNode:
        """
        Chain: each of *nodes* runs immediately after *this* node completes.

        Pass `on_error` to also submit an error task when *this* node fails permanently.

        Each successor is a chain-position task with exactly one parent (this
        node); annotate its function's parameters with ``FromParent(key)`` to
        pull specific values out of this node's results.

        Returns *self* for fluent chaining:

        ```python
        a.then(b).then(c)  # same as a.then(b); b.then(c)
        ```
        """
        for node in nodes:
            self._successors.append((node, None, on_error))
        return self

    @classmethod
    def merge(
        cls,
        *predecessors: DAGNode,
        into: DAGNode,
        on_error: DAGNode | None = None,
    ) -> DAGNode:
        """
        Fan-in: `into` runs only after *all* `predecessors` have completed.

        Pass `on_error` to submit an error task when any predecessor fails permanently.

        `into` always receives 2+ parents (one per predecessor), so any of its
        function's parameters annotated ``FromParent(key)`` must use
        ``many=True`` to collect values across all of them — see
        ``validate_fan_in_cardinality``, which raises ``FanInCardinalityError``
        at this call site if `into` declares a singular (``many=False``)
        ``FromParent`` param, since that annotation can never be satisfied here.

        A shared Redis set key derived from `into`'s task ID is stored on
        each predecessor's callback so the worker knows which set to decrement.
        Returns `into` for further chaining:

        ```python
        DAGNode.merge(branch_a, branch_b, into=collector).then(next_step)
        ```
        """
        validate_fan_in_cardinality(predecessors, into)
        fan_in_key = f"dag:fan-in:{into._id}"
        for pred in predecessors:
            pred._successors.append((into, fan_in_key, on_error))
        return into

    # ------------------------------------------------------------------
    # Conversion to serialisable / submittable form
    # ------------------------------------------------------------------

    def to_spec(self) -> DAGTaskSpec:
        """Recursively build a `DAGTaskSpec` with embedded callbacks."""
        return DAGTaskSpec(
            id=self._id,
            name=self._name,
            queue=self._queue,
            version=self._version,
            parameters=self._parameters,
            dag_callbacks=self._callbacks_recursive(),
        )

    def on_error(self, node: DAGNode) -> DAGNode:
        """
        Submit *node* when this node fails permanently, whatever successors it has.

        ``then()`` / ``merge()`` take ``on_error`` too, attached to that successor; this is
        for a node that has none -- a leaf -- or when the handler should not be tied to one.
        A handler attached both ways runs once: error callbacks are deduplicated by id.
        Returns *self*.
        """
        self._error_node = node
        return self

    def add_fanout_callback(self, cb: DynamicFanOutCallback) -> None:
        """Attach a declarative ``DynamicFanOutCallback`` to this node (used by the mermaid parser)."""
        self._fanout_callbacks.append(cb)

    def add_router_callback(self, cb: RouterCallback) -> None:
        """Attach a declarative ``RouterCallback`` to this node (used by the mermaid parser)."""
        self._router_callbacks.append(cb)

    def _callbacks_recursive(self) -> list[DAGCallback]:
        """Return the list of `DAGCallback` objects for this node's successors."""
        callbacks: list[DAGCallback] = []
        for successor, fan_in_key, error_node in self._successors:
            spec = successor.to_spec()
            error_spec = error_node.to_spec() if error_node is not None else None
            if fan_in_key is None:
                callbacks.append(
                    SimpleCallback(
                        task=spec,
                        error_callback=error_spec,
                    )
                )
            else:
                callbacks.append(
                    FanInCallback(
                        task=spec,
                        fan_in_key=fan_in_key,
                        error_callback=error_spec,
                    )
                )
        callbacks.extend(self._fanout_callbacks)
        callbacks.extend(self._router_callbacks)
        if self._error_node is not None:
            callbacks.append(ErrorCallback(error_callback=self._error_node.to_spec()))
        return callbacks

    def to_task(
        self,
        *,
        parent_id: ULID | None = None,
        dag_run_id: ULID | None = None,
        dag_run_name: str | None = None,
    ) -> Task:
        """Return a `Task` for this node ready for submission."""
        from jobbers.models.task import Task

        return Task(
            id=self._id,
            name=self._name,
            queue=self._queue,
            version=self._version,
            parameters=self._parameters,
            dag_callbacks=self._callbacks_recursive(),
            parent_ids=[parent_id] if parent_id is not None else [],
            dag_run_id=dag_run_id,
            dag_run_name=dag_run_name,
        )

    def fan_in_predecessors(self) -> dict[str, set[ULID]]:
        """
        Walk the full subgraph and return a mapping of fan-in key → predecessor IDs.

        Used by `StateManager.submit_dag` to pre-populate Redis sets before any task runs.
        """
        result: dict[str, set[ULID]] = {}
        visited: set[int] = set()

        def _walk(node: DAGNode) -> None:
            if id(node) in visited:
                return
            visited.add(id(node))
            for successor, fan_in_key, _error_node in node._successors:
                if fan_in_key is not None:
                    result.setdefault(fan_in_key, set()).add(node._id)
                _walk(successor)
            # A DynamicFanOutCallback's collector is a fully-resolved DAGTaskSpec
            # subtree (not a DAGNode), so any static fan-in it feeds into has to be
            # collected via collect_fan_in_keys rather than this DAGNode-based walk.
            for cb in node._fanout_callbacks:
                for key, ids in collect_fan_in_keys(cb.collector).items():
                    result.setdefault(key, set()).update(ids)
            # Router candidate subtrees are intentionally not walked: only one
            # candidate ever runs, and which one is unknown until the router
            # does. Their fan-in sets are initialised at routing time instead.

        _walk(self)
        return result


class FanInCardinalityError(ValueError):
    """Raised when a DAG wires a singular ``FromParent`` param to a fan-in edge."""


class FromParent:
    """
    Marker for pulling a value out of parent task results.

    ```python
    Annotated[int, FromParent("rows")]  # exactly one parent — scalar, or error
    Annotated[int, FromParent("rows")] = 0  # ...falling back to 0 if the key is absent
    Annotated[list[int], FromParent("rows", many=True)]  # every parent that produced "rows" — a list, always
    Annotated[int, FromParent()]  # key defaults to the param name
    ```

    ``many=False`` (the default) requires the task to have exactly one parent
    when it has *any* — a structural (DAG-shape) contract, not a data one. If
    the key is absent from that one parent's results, the parameter is simply
    left unset so the function's own Python default (if any) applies; see
    ``docs/task-definition-reference.md``.

    ``many=True`` resolves to a list — every parent that produced the key, in
    no particular order — including ``[]`` when the task has one or more
    parents but none of them produced the key.

    **Root nodes (zero parents) are not a shape violation for either mode.**
    There is nothing to pull from, so ``FromParent`` leaves the parameter
    unset entirely — the same as a missing key — rather than raising (singular
    mode) or forcing an empty list (``many=True``). This is what makes a
    ``FromParent``-annotated task usable as a root node, or called/submitted
    directly in a test without fabricating a parent: submit it with the value
    as an ordinary parameter (``DAGNode(name, parameters={"rows": 5})`` or
    ``my_task.submit(rows=5)``), or give the function its own Python default.
    Only a *wrong* parent count — 2+ parents on a singular slot — is a real
    structural bug and still raises unconditionally, regardless of what the
    parents' results contain.

    **Fragility warning:** don't stack multiple ``many=True`` params on one
    task expecting their lists to line up positionally (e.g. ``zip(count,
    name)``). Each param is filtered independently by its own key's presence,
    so the lists only correspond entry-for-entry when every parent
    contributing to one also contributes to the other — and nothing detects
    or errors when that assumption breaks; a partial mismatch just silently
    truncates via ``zip()`` and pairs the wrong parents' data. When you need
    several fields from the *same* parent kept together, fetch the raw dicts
    with ``await task.parent_results()`` instead and destructure each entry
    directly — correctness then follows from reading multiple keys off one
    dict, not from independently-resolved lists happening to stay aligned.
    """

    __slots__ = ("key", "many")

    def __init__(self, key: str | None = None, *, many: bool = False) -> None:
        self.key = key
        self.many = many

    def __repr__(self) -> str:
        return f"FromParent({self.key!r}, many={self.many!r})"


def _extract_from_parent(hint: Any) -> FromParent | None:
    """Return the FromParent marker from an Annotated hint, or None."""
    if get_origin(hint) is not Annotated:
        return None
    for meta in get_args(hint)[1:]:
        if isinstance(meta, FromParent):
            return meta
    return None


def validate_fan_in_cardinality(predecessors: tuple[DAGNode, ...], into: DAGNode) -> None:
    """
    Raise ``FanInCardinalityError`` if `into` declares a singular FromParent param.

    ``DAGNode.merge()`` always supplies 2+ parents to `into` by construction,
    so a ``FromParent(..., many=False)`` param on `into`'s function can never
    be satisfied — it always raises at execution time. Catch it here instead,
    at graph-construction time, when the task is already registered.
    """
    if len(predecessors) < 2:
        return

    from jobbers.registry import get_task_config  # deferred: registry imports this module

    task_config = get_task_config(into._name, into._version)
    if task_config is None:
        return  # not registered yet (graph built before task modules imported) — can't validate

    try:
        hints = get_type_hints(task_config.function, include_extras=True)
    except Exception:
        return

    for param_name, hint in hints.items():
        if param_name == "return":
            continue
        fp = _extract_from_parent(hint)
        if fp is not None and not fp.many:
            raise FanInCardinalityError(
                f"DAGNode.merge(): {into._name!r} has a singular FromParent param "
                f"({param_name!r}) but merge() always supplies {len(predecessors)} parents. "
                "Use FromParent(..., many=True)."
            )


@dataclass
class DynamicFanOut:
    """
    Describes runtime fan-out: a dynamic set of arms and a collector.

    Each element of *arms* may be either a single ``DAGNode`` or the root of a
    multi-step sub-chain built with ``.then()`` and ``.merge()``.  Each arm runs as
    its own instance (a scope, ``Task.scope_id``), and the collector fires once every
    instance has no pending work left -- however that work unfolds at runtime,
    including routers and nested fan-outs inside the arm. The collector's parents are
    the tasks that ended each instance, in arm order.

    Do NOT wire the collector to the arms yourself -- the processor does it.
    Embed this in a `TaskResult` to trigger fan-out processing.
    """

    arms: list[DAGNode]
    collector: DAGNode
    fan_in_ttl: int | None = None


class StoredFanOut(BaseModel):
    """
    A ``DynamicFanOut`` in a form that can be stored with its dispatcher (``Task.pending_fanout``).

    A fan-out a task function returns lives only in the worker's memory, unlike the
    declarative kind, which is part of the task's ``dag_callbacks``. When post-processing
    fails, the worker stores it here so a resume can dispatch it without re-running the
    function. Node ids survive the round trip: the collector's id is the fan-out's id,
    which is how a redo tells whether the fan-out was already dispatched.
    """

    arms: list[DAGTaskSpec]
    collector: DAGTaskSpec
    fan_in_ttl: int | None = None

    @classmethod
    def from_fanout(cls, fanout: DynamicFanOut) -> StoredFanOut:
        return cls(
            arms=[arm.to_spec() for arm in fanout.arms],
            collector=fanout.collector.to_spec(),
            fan_in_ttl=fanout.fan_in_ttl,
        )


@dataclass(frozen=True)
class FanoutInstance:
    """One arm instance of a fan-out: its scope, its position among the items, and its root task."""

    scope_id: ULID
    item_index: int
    root_task_id: ULID


@dataclass(frozen=True)
class FanoutInit:
    """
    Everything ``TaskStateProtocol.init_fanout`` records when a fan-out dispatches.

    ``fanout_id`` is the collector's id: fixed at parse time and already unique per
    outer arm instance, so the fan-out needs no identifier of its own.

    ``parent_scope_id`` is the dispatcher's own scope (``None`` at the top level of the
    run). The collector is registered as pending there, which is what keeps an
    enclosing arm open until a nested fan-out finishes. ``registrant`` is the task the
    collector counts as a successor of -- the dispatcher, or the ``jobbers__rerun_router``
    task re-driving a per-item fan-out -- so it is not mistaken for a terminal.
    """

    fanout_id: ULID
    parent_scope_id: ULID | None
    registrant: ULID
    instances: tuple[FanoutInstance, ...]


@dataclass(frozen=True)
class ScopeCloseResult:
    """
    Outcome of ``TaskStateProtocol.close_scope_task``.

    ``remaining`` is the scope's pending count after the close, or ``-1`` if the task was
    not pending in it (already closed, or never registered) -- the same idempotency
    sentinel as ``close_dag_run_task``. ``completed_fanout`` is set exactly once per
    fan-out: on the close that finished its last open instance. The caller then submits
    that fan-out's collector.
    """

    remaining: int
    completed_fanout: ULID | None = None


@dataclass
class TaskResult:
    """
    Return value for all jobber task functions.

    `results` is stored on the task record and made available to downstream
    tasks via `Task.parent_results`.

    `parent_ids` records the immediate parent task ID(s) — one for simple
    chains, many for fan-in collectors.  Use `Task.make_result` to have this
    populated automatically from the running task's context.

    Set `fanout` to trigger dynamic fan-out: the processor wires the fan-in
    automatically, initialises the Redis tracking set, and submits all children.

    **Example — plain result (auto-populated parent_ids):**

    ```python
    @register_task(name="fetch_data")
    async def fetch_data(**kwargs):
        task = get_current_task()
        data = await load()
        return task.make_result(results={"rows": len(data)})
    ```

    **Example — dynamic fan-out:**

    ```python
    @register_task(name="dispatch_records")
    async def dispatch_records(**kwargs):
        task = get_current_task()
        records = await fetch_records()
        arms = [DAGNode("process_record", parameters={"id": r}) for r in records]
        collector = DAGNode("aggregate_results")
        return task.make_result(
            results={"count": len(records)},
            fanout=DynamicFanOut(arms=arms, collector=collector),
        )
    ```
    """

    results: dict[str, Any] = field(default_factory=dict)
    fanout: DynamicFanOut | None = None
    parent_ids: list[ULID] = field(default_factory=list)


class DAGRunPagination(BaseModel):
    "Pagination details for DAG run listings."

    limit: int = Field(default=50, gt=0, le=100)
    offset: int = Field(default=0, ge=0)


class DagRunStatus(StrEnum):
    """Aggregate status of a DAG run, derived from its tasks' terminal outcomes."""

    RUNNING = "running"
    COMPLETE = "complete"
    # Every task succeeded, but somewhere a router failed and a declared '-.->' degraded
    # path was taken instead of the branch it would have chosen. Deliberately *not*
    # partial_failure: no task failed, and folding fallbacks into the failure counters
    # would stop "this run has a failed task" meaning that. Precedence is
    # failed > degraded > complete > running, so a real failure still wins.
    DEGRADED = "degraded"
    PARTIAL_FAILURE = "partial_failure"
    FAILED = "failed"
    # Cancellation was requested (StateManager.request_dag_cancellation) but at least
    # one task hasn't reached a terminal status yet.
    CANCELLING = "cancelling"
    # Cancellation was requested and every task in the run has reached a terminal status.
    CANCELLED = "cancelled"


def dag_run_in_progress(pending_statuses: Iterable[TaskStatus | None]) -> bool:
    """
    Whether a run still has work in flight, from the statuses of its *pending* tasks.

    True when any task still in the run's pending set is active (``SUBMITTED``,
    ``STARTED`` or ``SCHEDULED``). The age-based ``clean_dag_runs`` sweep keeps such a run
    however old it is: its fan-in and scope tracking have no expiry of their own, so the
    sweep is what removes them, and removing them while a task is in flight would strand
    that task's joins and collector.

    Deliberately *not* decided from the run's stored status. A ``partial_failure`` or
    ``cancelling`` run can still have branches running, and those need their tracking
    as much as a ``running`` run's do.

    Everything else left pending is waiting on an operator, not progressing, so it
    doesn't hold the run:

    - stuck tasks (``TaskStatus.stuck_statuses()``), which never close out of the run;
    - ``UNSUBMITTED`` tasks, which is what a pre-saved fan-out collector is while its
      arms run. If its arms are in flight they hold the run themselves; if they are all
      stuck, the collector would otherwise keep a failed run forever;
    - ``None``, a pending id whose task blob is gone.

    A persisted ``UNSUBMITTED`` always means "never submitted". An immediate retry sets it
    only in memory (``Task.set_status`` bumps ``retry_attempt``) and ``queue_retry_task``
    moves the task to ``SUBMITTED`` before it is saved, so a live retry never reads as idle.
    """
    active = TaskStatus.active_statuses()
    return any(status in active for status in pending_statuses)


# Outcome recorded against a run's aggregate counters when one of its tasks reaches a
# terminal status -- "completed" for TaskStatus.COMPLETED, "failed" for any status in
# TaskStatus.stuck_statuses() (FAILED/STALLED/CANCELLED/DROPPED/CONTINUATION_FAILED).
#
# "degraded" is not derived from a task status: it is passed explicitly by
# StateManager.record_terminal_task for a router placeholder whose '-.->' fallback was
# taken. The task itself is COMPLETED (the only terminal status outside
# stuck_statuses()), so nothing about its status could convey this.
DagRunOutcome = Literal["completed", "failed", "degraded"]


class DAGRunSummary(BaseModel):
    """One row of a DAG run listing: identity, name, status, submission time."""

    dag_run_id: ULID
    name: str
    status: DagRunStatus
    submitted_at: dt.datetime

    @field_serializer("dag_run_id", when_used="json")
    def serialize_dag_run_id(self, value: ULID) -> str:
        return str(value)


class DAGRunDetail(DAGRunSummary):
    """DAGRunSummary plus the full list of task IDs belonging to the run."""

    task_ids: list[ULID]

    @field_serializer("task_ids", when_used="json")
    def serialize_task_ids(self, value: list[ULID]) -> list[str]:
        return [str(v) for v in value]


# Per-task outcome bucket from a StateManager.request_dag_cancellation sweep.
DAGCancelTaskStatus = Literal["already_terminal", "cancelled", "signalled"]


class DAGCancelTaskResult(BaseModel):
    """One task's outcome from a DAG-run cancellation sweep."""

    task_id: ULID
    status: DAGCancelTaskStatus

    @field_serializer("task_id", when_used="json")
    def serialize_task_id(self, value: ULID) -> str:
        return str(value)


class DAGCancelResult(BaseModel):
    """
    Result of StateManager.request_dag_cancellation.

    ``already_terminal`` + ``cancelled_immediately`` + ``signalled_running`` always
    equals ``len(tasks)``. ``signalled_running`` tasks were not individually cancelled
    here -- a single ``publish_dag_cancellation`` broadcast was sent for the whole run
    regardless of how many tasks were STARTED, so this count does not imply that many
    pub/sub messages were published.
    """

    dag_run_id: ULID
    already_terminal: int
    cancelled_immediately: int
    signalled_running: int
    tasks: list[DAGCancelTaskResult]

    @field_serializer("dag_run_id", when_used="json")
    def serialize_dag_run_id(self, value: ULID) -> str:
        return str(value)


class DAGResumeReason(StrEnum):
    """Why a run is not currently resumable, per StateManager.can_resume_dag_run (see docs/interacting-with-dags.md)."""

    # get_dag_run returned None (never existed, or its index was pruned by clean_dag_runs).
    DAG_RUN_NOT_FOUND_OR_EXPIRED = "dag_run_not_found_or_expired"
    # The run's index survived but at least one sibling task's blob was pruned by
    # clean_terminal_tasks.
    TASK_HISTORY_INCOMPLETE = "task_history_incomplete"
    # Every task is still active or already succeeded; nothing in
    # TaskStatus.stuck_statuses() to retry.
    NO_STUCK_TASKS = "no_stuck_tasks"
    # The run opted into a fan_in_ttl and its fan-in or scope tracking outlived it
    # (without one, tracking only goes with the run, which DAG_RUN_NOT_FOUND_OR_EXPIRED covers).
    FAN_IN_TRACKING_EXPIRED = "fan_in_tracking_expired"


class DAGResumePrecheck(BaseModel):
    """Read-only result of StateManager.can_resume_dag_run — no side effects."""

    dag_run_id: ULID
    resumable: bool
    reason: DAGResumeReason | None = None
    stuck_task_ids: list[ULID] = []

    @field_serializer("dag_run_id", when_used="json")
    def serialize_dag_run_id(self, value: ULID) -> str:
        return str(value)

    @field_serializer("stuck_task_ids", when_used="json")
    def serialize_stuck_task_ids(self, value: list[ULID]) -> list[str]:
        return [str(v) for v in value]


class DAGResumeResult(BaseModel):
    """Result of StateManager.resume_dag_run: the stuck tasks that were resubmitted."""

    dag_run_id: ULID
    resumed_task_ids: list[ULID]

    @field_serializer("dag_run_id", when_used="json")
    def serialize_dag_run_id(self, value: ULID) -> str:
        return str(value)

    @field_serializer("resumed_task_ids", when_used="json")
    def serialize_resumed_task_ids(self, value: list[ULID]) -> list[str]:
        return [str(v) for v in value]


# Avoid circular import at module level – Task is only referenced inside methods.
if TYPE_CHECKING:
    from collections.abc import Iterable

    from jobbers.models.task import Task
