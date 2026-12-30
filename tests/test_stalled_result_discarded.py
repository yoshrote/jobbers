"""
A task the Cleaner marks STALLED while it is still running, whose function then finishes.

The stored STALLED stands and the result is discarded. Its follow-on work must not run
either: successors built from a result the run never keeps would sit beside a stuck
task, and a resume would run the task and submit them again.

Run against real backends, because the guarantee rests on the compare-and-set in
``handle_success`` against the Cleaner's own.
"""

from __future__ import annotations

import datetime as dt
from typing import Any

import pytest
from ulid import ULID

from jobbers.cleaner import Cleaner
from jobbers.models.dag import DagRunStatus
from jobbers.models.task import TaskStatus
from jobbers.registry import register_task, reset_registry
from jobbers.task_processor import TaskProcessor
from jobbers.utils.mermaid_dag import parse_mermaid_dag

SM: list[Any] = []


@pytest.fixture(autouse=True)
def _registry():
    reset_registry()

    @register_task(name="slow", version=0)
    async def slow(**kwargs: Any) -> dict[str, Any]:
        # The Cleaner's stall write lands while the function is still running.
        (sm,) = SM
        (stored,) = [
            t for t in await sm.task_state.get_tasks_bulk([ULID.from_str(kwargs["self_id"])]) if t is not None
        ]
        stored.set_status(TaskStatus.STALLED)
        assert await Cleaner(sm)._mark_task_stale(stored, needs_dlq=False, now=dt.datetime.now(dt.UTC))
        return {"value": 1}

    @register_task(name="after", version=0)
    async def after(**kwargs: Any) -> dict[str, Any]:  # pragma: no cover - must not run
        return {}

    yield
    SM.clear()
    reset_registry()


@pytest.fixture(params=["redis", "sql"])
def sm(request):
    return request.getfixturevalue(
        "state_manager_real_ta" if request.param == "redis" else "state_manager_sql"
    )


@pytest.mark.asyncio
async def test_a_result_discarded_as_stale_runs_no_follow_on_work(sm):
    SM.append(sm)
    roots = parse_mermaid_dag('flowchart TD\n    A["slow"] --> B["after"]\n')
    dag_run_id, (a,) = await sm.submit_dag(*roots, name="t")
    stored = await sm.task_state.get_task(a.id)
    assert stored is not None
    stored.parameters = {"self_id": str(a.id)}
    await sm.task_state.save_task(stored)

    task = await sm.task_state.get_task(a.id)
    assert task is not None
    await TaskProcessor(sm).process(task)

    after = await sm.task_state.get_task(a.id)
    assert after is not None
    assert after.status == TaskStatus.STALLED
    detail = await sm.get_dag_run(dag_run_id)
    assert detail is not None
    assert detail.task_ids == [a.id], "the successor was not submitted"
    assert detail.status != DagRunStatus.COMPLETE, "the stalled task was not closed out of its run"
