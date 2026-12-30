"""
Creating a task never overwrites one, on Redis and SQL.

A submit, a schedule or a spawn writes a task only while its record is absent: resubmitting
a finished task's id leaves it alone, a slow first attempt does not resubmit a successor a
redo already ran, and a SQL creator acting on a stale "absent" read hits the duplicate key
instead of overwriting. The API accepts only the fields a client may set, and refuses
``jobbers__`` tasks.
"""

from __future__ import annotations

import datetime as dt
from typing import Any

import pytest
from httpx import ASGITransport, AsyncClient
from ulid import ULID

from jobbers.cleaner import Cleaner, CleanerOptions
from jobbers.models.task import Task, TaskStatus
from jobbers.task_processor import TaskProcessor
from jobbers.task_routes import app
from jobbers.utils.mermaid_dag import parse_mermaid_dag
from tests._dag_harness import (
    CALLS,
    ONE,
    SPAWN,
    _claim,
    _get,
    _named,
    _pop,
    _probe,
    _run,
    registered_tasks,
    state_manager,
)


@pytest.fixture(autouse=True)
def _registry():
    yield from registered_tasks()


@pytest.fixture(params=["redis", "sql"])
def sm(request, monkeypatch):
    return state_manager(request, monkeypatch)


NOW_IS_LATER = dt.timedelta(microseconds=1)


# ── a submit or a schedule leaves an existing task alone ──────────────────────────────


@pytest.mark.asyncio
async def test_resubmitting_a_finished_tasks_id_leaves_it_alone(sm):
    """The stored COMPLETED task is not rewritten SUBMITTED, so nothing runs it again."""
    task = Task(id=ULID(), name="second")
    await sm.submit_task(task)
    assert (await _run(sm, task.id)).status == TaskStatus.COMPLETED

    stored = await sm.submit_task(Task(id=task.id, name="second"))

    assert (await _get(sm, task.id)).status == TaskStatus.COMPLETED
    assert stored is not None
    assert stored.status == TaskStatus.COMPLETED
    await Cleaner(sm).run(CleanerOptions(unclaimed_task_age=NOW_IS_LATER))
    assert (await _get(sm, task.id)).status == TaskStatus.COMPLETED
    assert CALLS == {"second": 1}


@pytest.mark.asyncio
async def test_scheduling_a_finished_tasks_id_leaves_it_alone(sm):
    """POST /schedule-task's path does not overwrite an existing task either."""
    task = Task(id=ULID(), name="second")
    await sm.submit_task(task)
    assert (await _run(sm, task.id)).status == TaskStatus.COMPLETED

    later = dt.datetime.now(dt.UTC) + dt.timedelta(hours=1)
    stored = await sm.schedule_new_task(Task(id=task.id, name="second"), later)

    assert stored.status == TaskStatus.COMPLETED
    assert (await _get(sm, task.id)).status == TaskStatus.COMPLETED


# ── the API accepts only what a client may set ────────────────────────────────────────


@pytest.mark.asyncio
async def test_the_submit_api_ignores_internal_fields(sm):
    """A client cannot set continuation_pending (or any other internal field)."""
    await sm.ensure_default_queue()
    task_id = ULID()
    body = {
        "id": str(task_id),
        "name": "second",
        "status": "completed",
        "continuation_pending": True,
        "scope_id": str(ULID()),
        "dag_run_id": str(ULID()),
        "results": {"forged": True},
    }
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post("/submit-task", json=body)

    assert response.status_code == 200
    stored = await _get(sm, task_id)
    assert stored.status == TaskStatus.SUBMITTED
    assert stored.continuation_pending is False
    assert stored.scope_id is None
    assert stored.dag_run_id is None
    assert stored.results == {}


@pytest.mark.asyncio
async def test_the_submit_api_rejects_system_tasks(sm):
    """jobbers__ tasks are the framework's; a client cannot submit one."""
    await sm.ensure_default_queue()
    body = {"id": str(ULID()), "name": "jobbers__rerun_router", "version": 0}
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        submitted = await client.post("/submit-task", json=body)
        scheduled = await client.post(
            "/schedule-task",
            json={"task": body, "run_at": (dt.datetime.now(dt.UTC) + dt.timedelta(hours=1)).isoformat()},
        )

    assert submitted.status_code == 400
    assert scheduled.status_code == 400


# ── a spawn never rewrites a task that exists ─────────────────────────────────────────


@pytest.mark.asyncio
async def test_a_slow_first_attempt_does_not_resubmit_a_running_successor(sm):
    """
    A's first attempt reaches its successor submit after a redo already did.

    The Cleaner marked A's still-live, slow first attempt a frozen continuation, a resume
    redid its post-processing, and B was submitted and claimed. The first attempt's
    submit then must not put B back to SUBMITTED, or B runs twice.
    """
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ONE), name="t")
    await TaskProcessor(sm).process(await _pop(sm))
    (b,) = await _named(sm, dag_run_id, "second")
    await _claim(sm, await _pop(sm))

    await TaskProcessor(sm).post_process(await _get(sm, a.id))

    assert (await _get(sm, b.id)).status == TaskStatus.STARTED
    assert await sm.task_submit.get_next_task(["default"], pop_timeout=0) is None


@pytest.mark.asyncio
async def test_a_late_collector_submit_does_not_resubmit_a_running_collector(sm):
    """The first attempt's last close submits the collector after a redo ran it."""
    dag_run_id, _ = await sm.submit_dag(*parse_mermaid_dag(SPAWN), name="t")
    for _ in range(3):  # the spawner, then its two arms
        await TaskProcessor(sm).process(await _pop(sm))
    collector = await _pop(sm)
    assert collector.name == "collect"
    await _claim(sm, collector)

    await TaskProcessor(sm)._submit_collector(dag_run_id, collector.id)

    assert (await _get(sm, collector.id)).status == TaskStatus.STARTED
    assert await sm.task_submit.get_next_task(["default"], pop_timeout=0) is None


@pytest.mark.asyncio
async def test_a_spawn_acting_on_a_stale_absent_read_does_not_overwrite(state_manager_sql, monkeypatch):
    """
    Another creator wrote the task (and a worker started it) after this spawn read it absent.

    The write must not overwrite it: SQL's create is an insert, so the duplicate key sends
    the spawn back to read again, and the stored task is left alone.
    """
    sm = state_manager_sql
    task = _probe()
    await sm.spawn([task.model_copy(deep=True)], register=False)
    popped = await sm.get_next_task(["default"])
    assert popped is not None
    popped.set_status(TaskStatus.STARTED)
    assert await sm.claim_task(popped)

    real = sm.task_state._read_many_in_batch
    stale = True

    async def _read_before_the_other_creator(pipe: Any, task_ids: Any, *, lock: bool) -> dict:
        nonlocal stale
        found = await real(pipe, task_ids, lock=lock)
        if stale and task.id in found:
            stale = False
            found[task.id] = None  # the row was not there yet when this spawn read it
        return found

    monkeypatch.setattr(sm.task_state, "_read_many_in_batch", _read_before_the_other_creator)
    created = await sm.spawn([task.model_copy(deep=True)], register=False)

    assert not stale  # the stale read was used once
    assert created == []
    stored = await sm.task_state.get_task(task.id)
    assert stored is not None
    assert stored.status == TaskStatus.STARTED
    assert await sm.get_next_task(["default"], pop_timeout=0) is None


@pytest.mark.asyncio
async def test_a_create_acting_on_a_stale_absent_read_does_not_overwrite(state_manager_sql, monkeypatch):
    """
    Another creator wrote the task, and a worker started it, after this create read it absent.

    Before, SQL's create was an upsert, so on Postgres (where an absent row cannot be
    locked) the second of two DLQ resubmits reset a STARTED task to SUBMITTED and queued
    it again. Now the create is an insert, the duplicate key refuses it, and the stored
    task is left alone.
    """
    sm = state_manager_sql
    task = _probe()
    task.set_status(TaskStatus.SUBMITTED)  # as the DLQ resubmit of an orphan entry does
    assert await sm.create_task(task.model_copy(deep=True), uow=sm._unit_of_work().requeue(task))
    popped = await sm.get_next_task(["default"])
    assert popped is not None
    popped.set_status(TaskStatus.STARTED)
    assert await sm.claim_task(popped)

    real = sm.task_state.read_for_watch
    stale = True

    async def _read_before_the_other_creator(pipe: Any, task_id: ULID) -> Any:
        nonlocal stale
        found = await real(pipe, task_id)
        if stale and found is not None:
            stale = False
            return None  # the row was not there yet when this create read it
        return found

    monkeypatch.setattr(sm.task_state, "read_for_watch", _read_before_the_other_creator)
    again = task.model_copy(deep=True)
    created = await sm.create_task(again, uow=sm._unit_of_work().requeue(again))

    assert not stale  # the stale read was used
    assert not created
    stored = await sm.task_state.get_task(task.id)
    assert stored is not None
    assert stored.status == TaskStatus.STARTED
    assert await sm.get_next_task(["default"], pop_timeout=0) is None


@pytest.mark.asyncio
async def test_a_create_with_a_requeue_of_the_same_task_applies(sm):
    """The create's insert and the requeue's later save of the same row go in one transaction."""
    task = _probe()
    task.set_status(TaskStatus.SUBMITTED)  # as the DLQ resubmit of an orphan entry does
    assert await sm.create_task(task, uow=sm._unit_of_work().requeue(task))

    assert (await _get(sm, task.id)).status == TaskStatus.SUBMITTED
    popped = await sm.get_next_task(["default"], pop_timeout=0)
    assert popped is not None
    assert popped.id == task.id
