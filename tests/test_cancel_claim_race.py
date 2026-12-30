"""
A cancel racing a worker's pickup of the same queued task.

Cancel reads a task, then removes its queue entry and saves it ``CANCELLED``. A worker
pops the task's id, loads it, then saves it ``STARTED``. Each side's write is a
compare-and-set from the status it read (``_cancel_if_unstarted``, ``claim_task``),
so whichever writes second notices: a task is either cancelled and never run, or
claimed and signalled like any running task. Before that, a pop between cancel's read
and its write left the task running while cancel reported it cancelled.

Run against real backends (``state_manager_real_ta``: RedisTaskState on the real Redis;
``state_manager_sql``: the SQL adapters over SQLite), because the guarantee is the
atomicity of each compare-and-set.
"""

from __future__ import annotations

from collections import Counter
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from ulid import ULID

from jobbers.models.dag import DagRunStatus
from jobbers.models.task import Task, TaskStatus
from jobbers.registry import register_task, reset_registry
from jobbers.state_manager import TaskException
from jobbers.task_processor import TaskProcessor
from jobbers.utils.mermaid_dag import parse_mermaid_dag

CALLS: Counter[str] = Counter()


@pytest.fixture(autouse=True)
def _registry():
    reset_registry()
    CALLS.clear()
    for name in ("work", "next"):

        def _make(task_name: str):
            async def _task(**kwargs: Any) -> dict[str, Any]:
                CALLS[task_name] += 1
                return {}

            return _task

        register_task(name=name, version=0)(_make(name))
    yield
    reset_registry()


@pytest.fixture(params=["redis", "sql"])
def sm(request):
    return request.getfixturevalue(
        "state_manager_real_ta" if request.param == "redis" else "state_manager_sql"
    )


async def _submitted(sm, name: str = "work") -> Task:
    task = Task(id=ULID(), name=name, version=0, queue="default")
    await sm.submit_task(task)
    return task


async def _pop(sm) -> Task | None:
    # A timeout of 0 would block forever on Redis when the queue is empty.
    return await sm.task_submit.get_next_task({"default"})


async def _stored(sm, task_id: ULID) -> Task:
    task = await sm.task_state.get_task(task_id)
    assert task is not None
    return task


def _claim_after_first_read(sm, method: str):
    """
    Patch *sm.task_state.method* so a worker pops and claims the task right after cancel's first read.

    That is the window the race lives in: cancel has seen ``SUBMITTED`` but not yet written.
    """
    real = getattr(sm.task_state, method)
    done: list[bool] = []

    async def _read_then_claim(*args: Any, **kwargs: Any) -> Any:
        result = await real(*args, **kwargs)
        if not done:
            done.append(True)
            popped = await _pop(sm)
            assert popped is not None
            popped.set_status(TaskStatus.STARTED)
            assert await sm.claim_task(popped)
        return result

    return patch.object(sm.task_state, method, _read_then_claim)


@pytest.mark.asyncio
async def test_a_cancel_after_the_pop_wins_and_the_worker_skips_the_task(sm):
    """The worker popped and loaded the task (still SUBMITTED), then the cancel landed: the task never runs."""
    task = await _submitted(sm)
    popped = await _pop(sm)
    assert popped is not None
    assert popped.status == TaskStatus.SUBMITTED

    cancelled = await sm.request_task_cancellation(task.id)
    assert cancelled is not None
    assert cancelled.status == TaskStatus.CANCELLED

    await TaskProcessor(sm).process(popped)

    assert CALLS["work"] == 0
    assert (await _stored(sm, task.id)).status == TaskStatus.CANCELLED


@pytest.mark.asyncio
async def test_a_cancel_after_the_pop_also_stops_an_unknown_task_being_dropped(sm):
    """The dropped path is a claim too: a cancelled task is not overwritten DROPPED."""
    task = await _submitted(sm)
    popped = await _pop(sm)
    assert popped is not None
    await sm.request_task_cancellation(task.id)

    reset_registry()  # the worker no longer knows the task
    await TaskProcessor(sm).process(popped)

    assert (await _stored(sm, task.id)).status == TaskStatus.CANCELLED


@pytest.mark.asyncio
async def test_a_cancel_before_the_pop_leaves_nothing_to_pop(sm):
    task = await _submitted(sm)
    await sm.request_task_cancellation(task.id)

    assert await _pop(sm) is None
    assert (await _stored(sm, task.id)).status == TaskStatus.CANCELLED


@pytest.mark.asyncio
async def test_a_worker_claiming_between_the_cancels_read_and_write_is_signalled(sm):
    """
    The worker claims the task after cancel read it SUBMITTED: cancel's write fails, and it signals instead.

    Before the compare-and-set, cancel saved CANCELLED over STARTED and reported the task
    cancelled while it ran, and sent no signal, so nothing stopped it.
    """
    task = await _submitted(sm)
    publish = AsyncMock()
    with (
        _claim_after_first_read(sm, "get_task"),
        patch.object(sm.cancellation_bus, "publish_cancellation", publish),
    ):
        result = await sm.request_task_cancellation(task.id)

    assert result is not None
    assert result.status == TaskStatus.STARTED
    publish.assert_awaited_once_with(task.id)
    assert (await _stored(sm, task.id)).status == TaskStatus.STARTED


@pytest.mark.asyncio
async def test_a_dag_cancel_reports_a_task_claimed_mid_sweep_as_signalled(sm):
    dag_run_id, (root,) = await sm.submit_dag(
        *parse_mermaid_dag('flowchart TD\n    A["work"] --> B["next"]\n'), name="t"
    )
    broadcast = AsyncMock()
    with (
        _claim_after_first_read(sm, "get_tasks_bulk"),
        patch.object(sm.cancellation_bus, "publish_dag_cancellation", broadcast),
    ):
        result = await sm.request_dag_cancellation(dag_run_id)

    assert result is not None
    assert result.cancelled_immediately == 0
    assert result.signalled_running == 1
    assert [(t.task_id, t.status) for t in result.tasks] == [(root.id, "signalled")]
    broadcast.assert_awaited_once_with(dag_run_id)
    assert (await _stored(sm, root.id)).status == TaskStatus.STARTED


@pytest.mark.asyncio
async def test_cancelling_one_queued_dag_task_is_recorded_against_its_run(sm):
    """A single-task cancel counts the task against its run, as a DAG cancel does."""
    dag_run_id, (root,) = await sm.submit_dag(
        *parse_mermaid_dag('flowchart TD\n    A["work"] --> B["next"]\n'), name="t"
    )
    await sm.request_task_cancellation(root.id)

    detail = await sm.get_dag_run(dag_run_id)
    assert detail is not None
    assert detail.status == DagRunStatus.FAILED


@pytest.mark.asyncio
async def test_cancelling_a_redo_claimed_mid_request_is_refused(sm):
    """
    A resumed redo a worker claims between the cancel's read and write is refused, as when read STARTED.

    Before, that path skipped the redo check: it stored and broadcast a cancel the
    shielded redo ignores, and reported the cancel accepted.
    """
    task = Task(id=ULID(), name="work", version=0, queue="default", continuation_pending=True)
    await sm.submit_task(task)
    publish = AsyncMock()
    with (
        _claim_after_first_read(sm, "get_task"),
        patch.object(sm.cancellation_bus, "publish_cancellation", publish),
        pytest.raises(TaskException, match="post-processing is being redone"),
    ):
        await sm.request_task_cancellation(task.id)

    publish.assert_not_awaited()
    assert (await _stored(sm, task.id)).status == TaskStatus.STARTED


@pytest.mark.asyncio
async def test_a_task_finishing_between_the_cancels_read_and_write_is_refused(sm):
    """A task claimed and completed after the cancel read it SUBMITTED is decided again, as COMPLETED: refused."""
    task = await _submitted(sm)
    real = sm.task_state.get_task
    done: list[bool] = []

    async def _read_then_finish(*args: Any, **kwargs: Any) -> Any:
        result = await real(*args, **kwargs)
        if not done:
            done.append(True)
            popped = await _pop(sm)
            assert popped is not None
            popped.set_status(TaskStatus.STARTED)
            assert await sm.claim_task(popped)
            popped.set_status(TaskStatus.COMPLETED)
            assert await sm.complete_task(popped)
        return result

    publish = AsyncMock()
    with (
        patch.object(sm.task_state, "get_task", _read_then_finish),
        patch.object(sm.cancellation_bus, "publish_cancellation", publish),
        pytest.raises(TaskException, match="'completed' and cannot be cancelled"),
    ):
        await sm.request_task_cancellation(task.id)

    publish.assert_not_awaited()
    assert (await _stored(sm, task.id)).status == TaskStatus.COMPLETED


@pytest.mark.asyncio
async def test_a_cancel_whose_task_never_settles_gives_up(sm):
    """A task that moves on under every attempt is reported, not retried forever."""
    task = await _submitted(sm)
    with (
        patch.object(sm, "_cancel_if_unstarted", AsyncMock(return_value=None)) as attempt,
        pytest.raises(TaskException, match="kept changing status"),
    ):
        await sm.request_task_cancellation(task.id)
    assert attempt.await_count > 1
    assert (await _stored(sm, task.id)).status == TaskStatus.SUBMITTED
