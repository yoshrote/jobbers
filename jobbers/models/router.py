"""
Router function models.

A **router** is a registered pure function that picks which task handles a
payload at runtime. It is declared in a mermaid DAG as a rhombus node
(``R{"route_by_tier"}``) whose outgoing ``-->`` edges are the candidate task
nodes it may select from.

- ``RouteTo`` — the value a router returns: a *selector* over those candidates.
- ``RouterConfig`` — registry entry, mirroring ``TaskConfig``'s shape.
- ``RouterMode`` — which of the two routing shapes a selection is part of.
- ``RouterFailureReason`` — why a routing failed; a metric tag and a stored field.

See ``docs/mermaid-dag-spec.md`` for the diagram syntax and
``docs/resource-management.md`` for the queue's capacity and rate controls.
"""

from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import Annotated, Any

from pydantic import BaseModel, PlainSerializer, WithJsonSchema


class RouterMode(StrEnum):
    """
    Which of the two routing shapes a selection belongs to.

    Fixed by the incoming diagram edge, not by the router function -- the same
    ``@register_router`` function can be used either way. It decides what the router is
    handed (the parent's whole ``results`` vs. one item of a list), and what a failure
    costs: ``SIMPLE`` can fall back to a declared degraded node, ``PER_ITEM`` is
    all-or-nothing and abandons the fan-out.

    Travels further than a function argument: it is a ``router_decisions`` /
    ``router_failures`` metric tag, and it is stored on a router placeholder so a resume
    knows whether to re-run one selection or re-drive a whole fan-out. A ``StrEnum`` so
    those three uses cannot drift from each other.
    """

    SIMPLE = "simple"
    """Reached by ``parent --> R``. Routes the parent's results once."""

    PER_ITEM = "per_item"
    """Reached by ``parent -->> R``. Routes each item of a fan-out separately."""


class RouterFailureReason(StrEnum):
    """
    Why a routing failed. Set per ``RouterError`` subclass; see ``jobbers/task_processor.py``.

    Both a ``router_failures`` metric tag and a field stored on the placeholder, so an
    operator can tell an unregistered-router spike during a rolling deploy from a real
    logic bug. ``UNREGISTERED`` is the only transient one.
    """

    ROUTER_ERROR = "router_error"
    """Base ``RouterError``; a subclass should normally say something more specific."""

    UNREGISTERED = "unregistered"
    RAISED = "raised"
    NO_CANDIDATE = "no_candidate"
    AMBIGUOUS = "ambiguous"
    INVALID_RETURN = "invalid_return"


# The `router_decisions` target tag for a router that declined to route. Not a task name,
# so it is bracketed to stay distinguishable from one.
ROUTER_TARGET_NONE = "<none>"

SerializableRouter = Annotated[
    Callable[..., Any],
    WithJsonSchema({"type": "string", "readOnly": True}),
    PlainSerializer(
        lambda f: f"{f.__module__}.{f.__qualname__}",
        return_type=str,
        when_used="json",
    ),
]


@dataclass(frozen=True)
class RouteTo:
    """
    Selector over a router's candidate nodes. Must match exactly one.

    Only the fields you set are used to filter; the rest are ignored. A bare
    ``str`` return from a router function is shorthand for ``RouteTo(name)``.

    ```python
    RouteTo("fulfil_order")  # by name alone
    RouteTo("fulfil_order", queue="priority")  # name + queue
    RouteTo("fulfil_order", version=2)  # name + version
    ```

    Filtering by name alone is an error when the router has several candidates
    with that name -- say which queue you mean.
    """

    task: str
    queue: str | None = None
    version: int | None = None


class RouterConfig(BaseModel):
    """Registry entry for a ``@register_router``-decorated function."""

    name: str
    version: int
    function: SerializableRouter
