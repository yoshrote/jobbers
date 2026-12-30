"""
Re-running a ``jobbers__rerun_router`` placeholder, on Redis and SQL.

A rerun can be stopped after it acted (a SIGTERM leaves it ``STALLED`` for another
resume), so running it again must not repeat its work: a simple router's choice is
created only once, and a per-item router's fan-out is not dispatched twice.
"""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

import pytest

from jobbers.models.dag import DagRunStatus
from jobbers.models.task import TaskStatus
from jobbers.registry import _router_function_map, register_router
from jobbers.task_processor import TaskProcessor
from jobbers.utils.mermaid_dag import parse_mermaid_dag
from tests._dag_harness import (
    RESULTS,
    SIMPLE_ROUTER,
    _by_name,
    _get,
    _halt_then_resume,
    _run,
    registered_tasks,
    state_manager,
)

if TYPE_CHECKING:
    from collections.abc import Iterator


@pytest.fixture(autouse=True)
def _registry():
    yield from registered_tasks()


@pytest.fixture(params=["redis", "sql"])
def sm(request, monkeypatch):
    return state_manager(request, monkeypatch)


@contextmanager
def _sigterm_after(obj: Any, method: str) -> Iterator[None]:
    """Let *obj.method* do its work, then cancel the caller, as a SIGTERM to the worker would."""
    real = getattr(obj, method)

    async def _then_cancel(*args: Any, **kwargs: Any) -> Any:
        await real(*args, **kwargs)
        raise asyncio.CancelledError

    setattr(obj, method, _then_cancel)
    try:
        yield
    finally:
        delattr(obj, method)


PER_ITEM_ROUTER = """
flowchart TD
    A["split"] ==> R{"route_each"}
    R --> L["leaf"]
    L --o C["collect"]
"""


NESTED_PER_ITEM = """
flowchart TD
    A["split"] ==> L["leaf"]
    L ==> R{"route_each"}
    R --> F["fast"]
    F --o C["collect"]
    C --o D["first"]
"""


@pytest.mark.asyncio
async def test_rerunning_a_simple_router_twice_does_not_resubmit_its_choice(sm):
    dag_run_id, placeholder_id = await _halt_then_resume(sm, SIMPLE_ROUTER, "route_it", "fast")

    # The rerun submits `fast`, then a SIGTERM stops the worker before the rerun is saved.
    with _sigterm_after(sm, "spawn"), pytest.raises(asyncio.CancelledError):
        await _run(sm, placeholder_id)
    assert (await _get(sm, placeholder_id)).status == TaskStatus.STALLED
    (fast,) = (await _by_name(sm, dag_run_id))["fast"]
    assert (await _run(sm, fast.id)).status == TaskStatus.COMPLETED

    assert await sm.resume_dag_run(dag_run_id)
    assert (await _run(sm, placeholder_id)).status == TaskStatus.COMPLETED

    assert (await _get(sm, fast.id)).status == TaskStatus.COMPLETED, "fast was submitted to run again"


@pytest.mark.asyncio
async def test_rerunning_a_per_item_router_twice_does_not_dispatch_its_fanout_again(sm):
    RESULTS["split"] = {"items": [{"i": 0}, {"i": 1}]}
    dag_run_id, placeholder_id = await _halt_then_resume(sm, PER_ITEM_ROUTER, "route_each", "leaf")

    with _sigterm_after(sm, "dispatch_fanout"), pytest.raises(asyncio.CancelledError):
        await _run(sm, placeholder_id)
    assert len((await _by_name(sm, dag_run_id))["leaf"]) == 2

    assert await sm.resume_dag_run(dag_run_id)
    rerun = await _run(sm, placeholder_id)

    # SQL: the second dag_fanouts insert raises, so the rerun fails on every resume.
    # Redis: the fan-out is recorded again over the first, and two more arms are submitted.
    assert rerun.status == TaskStatus.COMPLETED, rerun.errors
    assert len((await _by_name(sm, dag_run_id))["leaf"]) == 2, "the fan-out was dispatched twice"


@pytest.mark.asyncio
async def test_rerunning_a_nested_per_item_router_twice_keeps_its_fanout_as_its_successor(sm):
    """
    A per-item rerun stopped after dispatching, then resumed, does not make its parent a terminal.

    The second run skips the dispatch, so nothing re-marks the rerun task as having a
    successor in the outer arm: the resume must not have cleared that mark.
    """
    RESULTS["split"] = {"items": [{"i": 0}]}
    RESULTS["leaf"] = {"items": [{"j": 0}]}
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(NESTED_PER_ITEM), name="t")
    await _run(sm, a.id)
    (leaf,) = (await _by_name(sm, dag_run_id))["leaf"]
    await _run(sm, leaf.id)  # route_each is not registered yet: the fan-out is abandoned
    register_router(name="route_each", version=0)(lambda results: "fast")
    (placeholder_id,) = (await sm.resume_dag_run(dag_run_id)).resumed_task_ids

    with _sigterm_after(sm, "dispatch_fanout"), pytest.raises(asyncio.CancelledError):
        await _run(sm, placeholder_id)
    (fast,) = (await _by_name(sm, dag_run_id))["fast"]
    assert (await _run(sm, fast.id)).status == TaskStatus.COMPLETED
    (collect,) = (await _by_name(sm, dag_run_id))["collect"]
    assert (await _run(sm, collect.id)).status == TaskStatus.COMPLETED
    assert (await sm.resume_dag_run(dag_run_id)).resumed_task_ids == [placeholder_id]
    assert (await _run(sm, placeholder_id)).status == TaskStatus.COMPLETED

    (outer,) = (await _by_name(sm, dag_run_id))["first"]
    assert outer.parent_ids == [collect.id]


@pytest.mark.asyncio
async def test_a_redo_whose_router_fails_writes_no_placeholder_beside_its_choice(sm):
    """
    Another attempt already routed: a failing router in the redo leaves the submitted choice alone.

    Before, the placeholder checked no candidate ids, so a redo on a worker without the
    router registered wrote a FAILED placeholder (and DLQ entry) beside a running choice.
    """
    register_router(name="route_it", version=0)(lambda results: "fast")
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(SIMPLE_ROUTER), name="t")
    parent = await _run(sm, a.id)
    (fast,) = (await _by_name(sm, dag_run_id))["fast"]
    router_id = parent.dag_callbacks[0].router.id  # type: ignore[union-attr]

    _router_function_map.pop(("route_it", 0))  # a worker without the router redoes it
    await TaskProcessor(sm).post_process(parent)

    assert await sm.task_state.get_task(router_id) is None
    assert (await _get(sm, fast.id)).status == TaskStatus.SUBMITTED
    detail = await sm.get_dag_run(dag_run_id)
    assert detail is not None
    assert detail.status == DagRunStatus.RUNNING  # no failure recorded for the router
