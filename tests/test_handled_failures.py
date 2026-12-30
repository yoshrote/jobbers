"""
A task that handles its own failure: retried while it can be, an outcome on its last attempt.

This is the pattern ``docs/task-design-guide.md`` ("Handling failures") recommends instead of
error callbacks. Run through ``TaskProcessor.process`` on real backends.
"""

from __future__ import annotations

from typing import Annotated, Any

import pytest

from jobbers.context import get_current_task
from jobbers.models.dag import DagRunStatus, FromParent
from jobbers.models.task import TaskStatus
from jobbers.registry import register_task, reset_registry
from jobbers.task_processor import TaskProcessor
from jobbers.utils.mermaid_dag import parse_mermaid_dag

ATTEMPTS: list[bool] = []
REPORTED: list[Any] = []


@pytest.fixture(autouse=True)
def _registry():
    reset_registry()
    ATTEMPTS.clear()
    REPORTED.clear()

    @register_task(name="flaky_fetch", version=0, max_retries=2, expected_exceptions=(ConnectionError,))
    async def flaky_fetch() -> dict[str, Any]:
        task = get_current_task()
        ATTEMPTS.append(task.is_final_attempt())
        try:
            raise ConnectionError("upstream unavailable")
        except ConnectionError as exc:
            if not task.is_final_attempt():
                raise  # keep the retry policy while there are retries left
            return {"ok": False, "error": str(exc)}

    @register_task(name="report", version=0)
    async def report(ok: Annotated[bool, FromParent("ok")]) -> dict[str, Any]:
        REPORTED.append(ok)
        return {}

    yield
    reset_registry()


@pytest.fixture(params=["redis", "sql"])
def sm(request):
    return request.getfixturevalue(
        "state_manager_real_ta" if request.param == "redis" else "state_manager_sql"
    )


DIAGRAM = """
flowchart TD
    A["flaky_fetch"] --> B["report"]
"""


async def _process(sm, task_id):
    task = await sm.task_state.get_task(task_id)
    assert task is not None
    await TaskProcessor(sm).process(task)
    stored = await sm.task_state.get_task(task_id)
    assert stored is not None
    return stored


@pytest.mark.asyncio
async def test_a_task_retries_then_reports_its_failure_on_the_last_attempt(sm):
    dag_run_id, (root,) = await sm.submit_dag(*parse_mermaid_dag(DIAGRAM), name="t")

    for _ in range(2):
        retried = await _process(sm, root.id)
        assert retried.status == TaskStatus.SUBMITTED, "an earlier attempt re-raises and is retried"
    done = await _process(sm, root.id)

    assert ATTEMPTS == [False, False, True]
    assert done.status == TaskStatus.COMPLETED
    assert done.results == {"ok": False, "error": "upstream unavailable"}
    assert len(done.errors) == 2, "the retried attempts' errors are kept on the task"

    detail = await sm.get_dag_run(dag_run_id)
    assert detail is not None
    (child_id,) = [tid for tid in detail.task_ids if tid != root.id]
    await _process(sm, child_id)
    assert REPORTED == [False], "the successor runs and decides what the outcome means"
    final = await sm.get_dag_run(dag_run_id)
    assert final is not None
    assert final.status == DagRunStatus.COMPLETE
