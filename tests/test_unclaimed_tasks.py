"""
A task a worker popped but never claimed, and the Cleaner check that puts it back.

A pop takes the task off its queue; the worker's claim (``SUBMITTED -> STARTED``) is a later
write. A worker killed in between leaves the task stored ``SUBMITTED`` in no queue, which
nothing would ever run. ``CleanerOptions(unclaimed_task_age=...)`` finds such tasks
(``get_unqueued_submitted_tasks``) and puts them back with a new ``submitted_at``.

A task popped just before the Cleaner's scan looks the same, so the put-back races a live
claim on one record. Both are guarded on the ``submitted_at`` read (``claim_task``,
``_requeue_unclaimed_tasks``): whichever saves first wins and the task runs once.

Run against real backends, because the guarantee is the atomicity of each guarded write.
"""

from __future__ import annotations

import datetime as dt
from collections import Counter
from typing import Any

import pytest
from ulid import ULID

from jobbers.cleaner import Cleaner, CleanerOptions
from jobbers.models.dag import DagRunStatus
from jobbers.models.task import Task, TaskStatus
from jobbers.registry import register_task, reset_registry
from jobbers.task_processor import TaskProcessor
from jobbers.utils.mermaid_dag import parse_mermaid_dag

CALLS: Counter[str] = Counter()
# A tiny age makes every unqueued SUBMITTED task a candidate at once (0 would switch the check off).
NOW = dt.timedelta(microseconds=1)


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


async def _pop(sm) -> Task | None:
    # A timeout of 0 would block forever on Redis when the queue is empty.
    return await sm.task_submit.get_next_task({"default"}, pop_timeout=1)


async def _stored(sm, task_id: ULID) -> Task:
    task = await sm.task_state.get_task(task_id)
    assert task is not None
    return task


async def _unclaimed(sm) -> list[ULID]:
    cutoff = dt.datetime.now(dt.UTC) + dt.timedelta(seconds=1)
    return [t.id for t in await sm.task_state.get_unqueued_submitted_tasks({"default"}, cutoff)]


async def _drain(sm) -> None:
    while (task := await _pop(sm)) is not None:
        await TaskProcessor(sm).process(task)


@pytest.mark.asyncio
async def test_a_task_popped_by_a_worker_that_died_is_put_back_and_runs_once(sm):
    task = Task(id=ULID(), name="work", version=0, queue="default")
    await sm.submit_task(task)
    assert (await _pop(sm)) is not None  # the worker dies here, before its claim
    assert await _unclaimed(sm) == [task.id]

    await Cleaner(sm).run(CleanerOptions(unclaimed_task_age=NOW))

    assert await _unclaimed(sm) == []
    await _drain(sm)
    assert (await _stored(sm, task.id)).status == TaskStatus.COMPLETED
    assert CALLS == {"work": 1}


@pytest.mark.asyncio
async def test_a_queued_task_is_left_alone(sm):
    task = Task(id=ULID(), name="work", version=0, queue="default")
    await sm.submit_task(task)
    before = (await _stored(sm, task.id)).submitted_at

    await Cleaner(sm).run(CleanerOptions(unclaimed_task_age=NOW))

    assert (await _stored(sm, task.id)).submitted_at == before
    await _drain(sm)
    assert CALLS == {"work": 1}


@pytest.mark.asyncio
async def test_a_task_younger_than_the_age_is_left_alone(sm):
    task = Task(id=ULID(), name="work", version=0, queue="default")
    await sm.submit_task(task)
    assert (await _pop(sm)) is not None

    await Cleaner(sm).run(CleanerOptions(unclaimed_task_age=dt.timedelta(hours=1)))

    assert await _unclaimed(sm) == [task.id]


@pytest.mark.asyncio
async def test_a_claim_that_lands_between_the_scan_and_the_put_back_wins(sm, monkeypatch):
    """The worker claims after the Cleaner read the task: the put-back finds it STARTED and does nothing."""
    task = Task(id=ULID(), name="work", version=0, queue="default")
    await sm.submit_task(task)
    popped = await _pop(sm)
    assert popped is not None
    find = sm.task_state.get_unqueued_submitted_tasks

    async def _then_claim(*args: Any, **kwargs: Any) -> list[Task]:
        found = await find(*args, **kwargs)
        await TaskProcessor(sm).process(popped)
        return found

    monkeypatch.setattr(sm.task_state, "get_unqueued_submitted_tasks", _then_claim)
    assert await Cleaner(sm)._requeue_unclaimed_tasks({"default"}, dt.datetime.now(dt.UTC)) == 0

    assert (await _stored(sm, task.id)).status == TaskStatus.COMPLETED
    assert await _pop(sm) is None
    assert CALLS == {"work": 1}


@pytest.mark.asyncio
async def test_a_put_back_that_lands_before_a_live_claim_wins(sm):
    """
    A task popped just before the scan is put back; the worker's claim then finds a new submission.

    Before the claim was guarded on ``submitted_at``, both applied: the task was queued again
    *and* run by the worker, so it ran twice.
    """
    task = Task(id=ULID(), name="work", version=0, queue="default")
    await sm.submit_task(task)
    popped = await _pop(sm)
    assert popped is not None

    assert await Cleaner(sm)._requeue_unclaimed_tasks({"default"}, dt.datetime.now(dt.UTC)) == 1
    await TaskProcessor(sm).process(popped)  # the live worker's claim loses

    assert CALLS == {}
    assert (await _stored(sm, task.id)).status == TaskStatus.SUBMITTED
    await _drain(sm)
    assert (await _stored(sm, task.id)).status == TaskStatus.COMPLETED
    assert CALLS == {"work": 1}


@pytest.mark.asyncio
async def test_a_lost_dag_task_no_longer_holds_its_run_forever(sm):
    dag_run_id, (root,) = await sm.submit_dag(
        *parse_mermaid_dag('flowchart TD\n    A["work"] --> B["next"]'), name="t"
    )
    assert (await _pop(sm)) is not None  # A is lost

    await Cleaner(sm).run(CleanerOptions(unclaimed_task_age=NOW))
    await _drain(sm)

    run = await sm.get_dag_run(dag_run_id)
    assert run is not None
    assert run.status == DagRunStatus.COMPLETE
    assert CALLS == {"work": 1, "next": 1}


@pytest.mark.asyncio
async def test_finished_and_cancelled_tasks_are_not_candidates(sm):
    done = Task(id=ULID(), name="work", version=0, queue="default")
    cancelled = Task(id=ULID(), name="work", version=0, queue="default")
    await sm.submit_task(done)
    await _drain(sm)
    await sm.submit_task(cancelled)
    await sm.request_task_cancellation(cancelled.id)

    assert await _unclaimed(sm) == []
