"""
Reproductions for the sixth review's findings, on Redis and SQL.

One root cause: a write that depends on a fact (the run is not cancelling, the run exists,
the record is absent) checked in a different step from the write itself.

- **Work put back into a cancelling run.** A worker's retry (immediate or scheduled), its
  shutdown ``RESUBMIT``, the scheduler's dispatch and the Cleaner's put-back all wrote
  the task back into its queue or the scheduler with a compare-and-set that never
  looked at the run's cancel flag. A cancel that listed the task before the write landed
  could not stop it, so it ran in the cancelled run. Every such write now reads the flag
  under its own guard and records the task ``CANCELLED`` instead.
- **A create that overwrote (SQL).** ``spawn`` decides a task is fresh from a read, and
  SQL's write was an upsert: a creator whose read was stale updated the record another
  creator had written. The write now inserts, and a duplicate key reruns the plan.
- **A cancel flag for a deleted run (Redis).** ``request_dag_cancellation`` checked that
  the run existed, then set its flag in a second call; a sweep in between left a flag
  nothing removes. The mark now writes only for an indexed run and reports which.

(The fourth, run membership written after the commit with a separate queue, is in
``tests/test_separate_queue.py``, with that file's saga fixtures.)
"""

from __future__ import annotations

import datetime as dt
from typing import Any

import pytest
from ulid import ULID

from jobbers.models.dag import DAGNode
from jobbers.models.task import Task, TaskStatus


@pytest.fixture(params=["redis", "sql"])
def sm(request, state_manager_real_ta, state_manager_sql):
    return state_manager_real_ta if request.param == "redis" else state_manager_sql


def _probe(**kw: Any) -> Task:
    return Task(id=ULID(), name="probe", version=0, queue="default", **kw)


async def _started_in_a_run(sm) -> Task:
    """Return a DAG task a worker has claimed and is running."""
    await sm.submit_dag(DAGNode("probe"), name="t")
    popped = await sm.get_next_task(["default"], pop_timeout=1)
    assert popped is not None
    popped.set_status(TaskStatus.STARTED)
    assert await sm.claim_task(popped)
    return popped


async def _retry_now(sm, task: Task) -> bool:
    task.set_status(TaskStatus.UNSUBMITTED)
    return await sm.queue_retry_task(task)


async def _retry_later(sm, task: Task) -> bool:
    task.set_status(TaskStatus.SCHEDULED)
    return await sm.schedule_retry_task(task, dt.datetime.now(dt.UTC) + dt.timedelta(minutes=5))


async def _shutdown_resubmit(sm, task: Task) -> bool:
    task.set_status(TaskStatus.SUBMITTED)
    return await sm.requeue_if_started(task)


async def _assert_cancelled_and_idle(sm, task_id: ULID) -> None:
    stored = await sm.task_state.get_task(task_id)
    assert stored is not None
    assert stored.status == TaskStatus.CANCELLED
    assert stored.heartbeat_at is None
    remaining = await sm.queue_work_remaining("default")
    assert "scheduled" not in remaining
    assert "running" not in remaining
    popped = await sm.get_next_task(["default"], pop_timeout=0)
    if popped is not None:  # a separate queue's leftover entry: the claim drops it
        popped.set_status(TaskStatus.STARTED)
        assert not await sm.claim_task(popped)


# ── work put back into a cancelling run ──────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "write", [_retry_now, _retry_later, _shutdown_resubmit], ids=["retry", "scheduled-retry", "resubmit"]
)
async def test_a_task_put_back_after_its_run_was_marked_cancelling_is_cancelled(sm, write):
    """
    The worker read "not cancelling" before the cancel marked the run; its write lands after.

    The cancel saw the task running and its broadcast skipped it (the worker had shielded
    it once its function raised), so the write itself must see the flag.
    """
    task = await _started_in_a_run(sm)
    assert task.dag_run_id is not None
    await sm.task_state.mark_dag_run_cancelling(task.dag_run_id)  # ... after the worker looked

    assert await write(sm, task)

    assert task.status == TaskStatus.CANCELLED
    await _assert_cancelled_and_idle(sm, task.id)
    detail = await sm.get_dag_run(task.dag_run_id)
    assert detail is not None
    assert detail.status.value == "cancelled"


@pytest.mark.asyncio
async def test_a_scheduled_retry_due_in_a_cancelling_run_is_cancelled_not_dispatched(sm):
    """The scheduler's dispatch is a write back into the queue too."""
    task = await _started_in_a_run(sm)
    assert task.dag_run_id is not None
    assert await _retry_later(sm, task)
    await sm.task_state.mark_dag_run_cancelling(task.dag_run_id)

    stored = await sm.task_state.get_task(task.id)
    assert stored is not None
    result = await sm.dispatch_scheduled_task(stored)

    assert result.status == TaskStatus.CANCELLED
    await _assert_cancelled_and_idle(sm, task.id)


@pytest.mark.asyncio
async def test_resume_still_puts_back_what_a_cancel_stopped(sm):
    """A resume lifts the cancel first: the guard stops new work, not the operator's resume."""
    task = await _started_in_a_run(sm)
    assert task.dag_run_id is not None
    await sm.task_state.mark_dag_run_cancelling(task.dag_run_id)
    assert await _retry_now(sm, task)
    assert task.status == TaskStatus.CANCELLED

    await sm.resume_dag_run(task.dag_run_id)

    stored = await sm.task_state.get_task(task.id)
    assert stored is not None
    assert stored.status == TaskStatus.SUBMITTED


@pytest.mark.asyncio
async def test_a_retry_outside_a_cancel_is_unchanged(sm):
    task = await _started_in_a_run(sm)

    assert await _retry_now(sm, task)

    stored = await sm.task_state.get_task(task.id)
    assert stored is not None
    assert stored.status == TaskStatus.SUBMITTED


# ── a create that overwrote (SQL) ─────────────────────────────────────────────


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
    popped = await sm.get_next_task(["default"], pop_timeout=1)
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


# ── a cancel flag for a deleted run ───────────────────────────────────────────


@pytest.mark.asyncio
async def test_marking_a_run_that_no_longer_exists_writes_nothing(sm):
    """The sweep deleted the run between the cancel's look and its mark: no flag is left."""
    gone = ULID()

    assert await sm.task_state.mark_dag_run_cancelling(gone) is False
    assert await sm.task_state.is_dag_run_cancelling(gone) is False


@pytest.mark.asyncio
async def test_marking_an_existing_run_reports_it(sm):
    dag_run_id, _ = await sm.submit_dag(DAGNode("probe"), name="t")

    assert await sm.task_state.mark_dag_run_cancelling(dag_run_id) is True
    assert await sm.task_state.mark_dag_run_cancelling(dag_run_id) is True  # idempotent
    assert await sm.task_state.is_dag_run_cancelling(dag_run_id) is True


@pytest.mark.asyncio
async def test_cancelling_a_run_swept_mid_request_reports_it_missing(sm, monkeypatch):
    """The existence check and the mark are one step now: a run gone by the mark is not found."""
    dag_run_id, _ = await sm.submit_dag(DAGNode("probe"), name="t")
    real = sm.task_state.mark_dag_run_cancelling

    async def _swept_first(run_id: ULID) -> bool:
        await sm.task_state.clean_dag_runs(
            dt.datetime.now(dt.UTC) + dt.timedelta(days=1), dt.timedelta(0), include_in_progress=True
        )
        return await real(run_id)

    monkeypatch.setattr(sm.task_state, "mark_dag_run_cancelling", _swept_first)

    assert await sm.request_dag_cancellation(dag_run_id) is None
    assert await sm.task_state.is_dag_run_cancelling(dag_run_id) is False
