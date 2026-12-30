"""
Failures before a task's function runs: parameter resolution, dependency setup, the call itself.

These used to escape ``TaskProcessor.process`` with the task left ``STARTED``: no retry, no
DLQ entry, and a run that reported ``running`` until the Cleaner stalled the task. Each now
fails the task like any exception from the function: ``FAILED``, DLQ per its policy, the
run held and resumable.

Run against real backends (``state_manager_real_ta``, ``state_manager_sql``) through
``TaskProcessor.process``, the worker's entry point.
"""

from __future__ import annotations

from typing import Annotated, Any

import pytest

from jobbers.models.dag import DAGNode, DagRunStatus, FromParent
from jobbers.models.task import TaskStatus
from jobbers.models.task_config import DeadLetterPolicy
from jobbers.registry import register_task, reset_registry
from jobbers.task_processor import TaskProcessor
from jobbers.utils.di import Depends
from jobbers.utils.mermaid_dag import parse_mermaid_dag


def _broken_dependency() -> int:
    raise RuntimeError("dependency unavailable")


@pytest.fixture(autouse=True)
def _registry():
    reset_registry()
    policy = {"max_retries": 0, "dead_letter_policy": DeadLetterPolicy.SAVE}

    @register_task(name="needs_x", version=0, **policy)
    async def needs_x(x: int) -> dict[str, Any]:  # pragma: no cover - never called
        return {}

    @register_task(name="needs_dep", version=0, **policy)
    async def needs_dep(
        dep: Annotated[int, Depends(_broken_dependency)],
    ) -> dict[str, Any]:  # pragma: no cover
        return {}

    @register_task(name="emit_nothing", version=0)
    async def emit_nothing() -> dict[str, Any]:
        return {}

    @register_task(name="single_parent", version=0, **policy)
    async def single_parent(v: Annotated[int, FromParent("v")]) -> dict[str, Any]:  # pragma: no cover
        return {}

    yield
    reset_registry()


CHAIN = """
flowchart TD
    A["emit_nothing"] --> B["single_parent"]
"""


@pytest.fixture(params=["redis", "sql"])
def sm(request):
    return request.getfixturevalue(
        "state_manager_real_ta" if request.param == "redis" else "state_manager_sql"
    )


async def _process(sm, task_id):
    task = await sm.task_state.get_task(task_id)
    assert task is not None
    await TaskProcessor(sm).process(task)
    stored = await sm.task_state.get_task(task_id)
    assert stored is not None
    return stored


async def _assert_failed_and_resumable(sm, dag_run_id, task) -> None:
    assert task.status == TaskStatus.FAILED
    assert task.errors, "the error is recorded on the task"
    assert [t.id for t in await sm.dead_queue.get_by_ids([str(task.id)])] == [task.id]
    detail = await sm.get_dag_run(dag_run_id)
    assert detail is not None
    assert detail.status in (DagRunStatus.FAILED, DagRunStatus.PARTIAL_FAILURE)
    precheck = await sm.can_resume_dag_run(dag_run_id)
    assert precheck.resumable
    assert precheck.stuck_task_ids == [task.id]


@pytest.mark.asyncio
async def test_a_call_with_the_wrong_parameters_fails_the_task(sm):
    """A TypeError from calling the function (an unexpected or missing argument)."""
    dag_run_id, (task,) = await sm.submit_dag(DAGNode("needs_x", parameters={"y": 1}), name="t")
    await _assert_failed_and_resumable(sm, dag_run_id, await _process(sm, task.id))


@pytest.mark.asyncio
async def test_a_dependency_that_raises_fails_the_task(sm):
    dag_run_id, (task,) = await sm.submit_dag(DAGNode("needs_dep"), name="t")
    await _assert_failed_and_resumable(sm, dag_run_id, await _process(sm, task.id))


@pytest.mark.asyncio
async def test_a_from_parent_key_the_parent_did_not_produce_fails_the_task(sm):
    """
    The parent's results lack the key, so the parameter is left unset and the call is missing it.

    (A singular FromParent on a join is a shape error the parser rejects at submit.)
    """
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(CHAIN), name="t")
    await _process(sm, a.id)
    detail = await sm.get_dag_run(dag_run_id)
    assert detail is not None
    (child_id,) = [tid for tid in detail.task_ids if tid != a.id]

    await _assert_failed_and_resumable(sm, dag_run_id, await _process(sm, child_id))
