"""
The task and router names a parsed DAG refers to.

One walk over everything a DAG can run -- each node, router candidates, fan-out arms and
collectors -- shared by ``/submit-dag`` (which refuses a DAG naming an unregistered task
or router) and an app's sample DAGs (checked when the app is installed).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal

from jobbers.models.dag import DynamicFanOutCallback, RouterCallback

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator

    from jobbers.models.dag import DAGTaskSpec, RouterSpec


@dataclass(frozen=True)
class DagName:
    """A task or router, by name and version, that a DAG refers to."""

    kind: Literal["task", "router"]
    name: str
    version: int

    def __str__(self) -> str:
        return f"{self.name}@{self.version}"


def dag_names(roots: Iterable[Any]) -> Iterator[DagName]:
    """
    Yield every task and router reachable from *roots* (``parse_mermaid_dag``'s nodes).

    A name is yielded each time it is reached; callers that want it once deduplicate.
    """
    visited: set[int] = set()
    worklist: list[Any] = list(roots)
    while worklist:
        node = worklist.pop()
        if id(node) in visited:
            continue
        visited.add(id(node))
        yield DagName("task", node._name, node._version)
        for successor, _ in node._successors:
            worklist.append(successor)
        # Declarative fan-outs and routers hang off the builder as serialised specs
        # rather than DAGNode successors, so walk them separately.
        for fanout_cb in node._fanout_callbacks:
            if fanout_cb.arm_router is not None:
                yield from _router_names(fanout_cb.arm_router)
            elif fanout_cb.arm_root is not None:
                yield from _spec_names(fanout_cb.arm_root)
            yield from _spec_names(fanout_cb.collector)
        for router_cb in node._router_callbacks:
            yield from _router_names(router_cb.router)


def _spec_names(spec: DAGTaskSpec) -> Iterator[DagName]:
    """Names in a serialised spec subtree: router candidates and fan-out arms."""
    seen: set[str] = set()
    worklist: list[DAGTaskSpec] = [spec]
    while worklist:
        current = worklist.pop()
        if str(current.id) in seen:
            continue
        seen.add(str(current.id))
        yield DagName("task", current.name, current.version)
        for cb in current.dag_callbacks:
            if isinstance(cb, RouterCallback):
                yield from _router_names(cb.router)
            elif isinstance(cb, DynamicFanOutCallback):
                if cb.arm_router is not None:
                    yield from _router_names(cb.arm_router)
                elif cb.arm_root is not None:
                    worklist.append(cb.arm_root)
                worklist.append(cb.collector)
            else:
                worklist.append(cb.task)


def _router_names(router: RouterSpec) -> Iterator[DagName]:
    yield DagName("router", router.router, router.version)
    for candidate in router.candidates:
        yield from _spec_names(candidate)
