"""
The heartbeat is a lease, on Redis and SQL: the claim creates it, and leaving ``STARTED`` ends it.

So a task put back after its worker died, a retried task, or a task recreated from its
DLQ copy is queued without a heartbeat, and never looks running.
"""

from __future__ import annotations

import datetime as dt

import pytest
from ulid import ULID

from jobbers.cleaner import Cleaner, CleanerOptions
from jobbers.models.task import Task, TaskPagination, TaskStatus
from tests._dag_harness import (
    _get,
    _pop,
    _probe,
    registered_tasks,
    state_manager,
)


@pytest.fixture(autouse=True)
def _registry():
    yield from registered_tasks()


@pytest.fixture(params=["redis", "sql"])
def sm(request, monkeypatch):
    return state_manager(request, monkeypatch)


NOW = dt.timedelta(microseconds=1)


@pytest.mark.asyncio
async def test_a_task_put_back_after_its_worker_died_keeps_no_heartbeat(sm):
    """
    As the heartbeat lease now settles it: a worker that dies before its claim commits leaves no heartbeat.

    The claim creates the lease in its own transaction, so a task popped and never
    claimed holds none: it never shows as running, and a cancel before a worker claims
    it leaves the queue reporting no running work.
    """
    task = Task(id=ULID(), name="second", version=0, queue="default")
    await sm.submit_task(task)
    assert await _pop(sm) is not None  # ... and the worker dies here, before its claim

    assert (await _get(sm, task.id)).heartbeat_at is None
    await Cleaner(sm).run(CleanerOptions(unclaimed_task_age=NOW))

    stored = await _get(sm, task.id)
    assert stored.status == TaskStatus.SUBMITTED
    assert stored.heartbeat_at is None
    await sm.request_task_cancellation(task.id)
    assert "running" not in await sm.queue_work_remaining("default")


@pytest.mark.asyncio
async def test_a_retried_task_lists_without_its_last_attempts_heartbeat(sm):
    """
    An immediate retry is back in its queue carrying its last attempt's beat.

    The retry ends the lease; the listing, like ``get_task``, shows no heartbeat. (Plain
    Redis lists only queued tasks, so a queued task is what every backend can show.)
    """
    task = _probe()
    await sm.submit_task(task)
    popped = await sm.get_next_task(["default"])
    assert popped is not None
    popped.set_status(TaskStatus.STARTED)
    assert await sm.claim_task(popped)
    assert popped.heartbeat_at is not None
    popped.set_status(TaskStatus.UNSUBMITTED)
    assert await sm.queue_retry_task(popped)

    (listed,) = await sm.task_state.get_all_tasks(TaskPagination(queue="default"))

    assert listed.id == task.id
    assert listed.status == TaskStatus.SUBMITTED
    assert listed.heartbeat_at is None


@pytest.mark.asyncio
async def test_resubmitting_a_dlq_entry_whose_record_is_gone_creates_no_heartbeat(sm):
    """The DLQ keeps the failed attempt's last beat; the recreated task is queued, not running."""
    entry = _probe()
    entry.set_status(TaskStatus.FAILED)
    entry.heartbeat_at = dt.datetime.now(dt.UTC) - dt.timedelta(minutes=1)
    await sm.dead_queue.add_to_dlq(entry, dt.datetime.now(dt.UTC))

    assert [t.id for t in await sm.resubmit_dead_tasks([entry.model_copy(deep=True)])] == [entry.id]

    stored = await sm.task_state.get_task(entry.id)
    assert stored is not None
    assert stored.status == TaskStatus.SUBMITTED
    assert stored.heartbeat_at is None
    assert await sm.task_state.get_active_tasks({"default"}) == []
    assert "running" not in await sm.queue_work_remaining("default")
