"""
Contract tests for the stored cancel request and the recorded saga writes, on every task state.

A cancel request is part of the heartbeat lease: written only while the task holds one, and
removed with it. A saga write is recorded in the task state's transaction and cleared by
token, so a clear never removes a newer write recorded for the same task.
"""

from __future__ import annotations

import datetime as dt

import pytest
from ulid import ULID

from jobbers.models.saga import PendingSagaWrite, SagaWrite
from jobbers.models.task import Task, TaskStatus

LATER = dt.timedelta(seconds=1)


def _running(dag_run_id: ULID | None = None) -> Task:
    return Task(
        id=ULID(),
        name="my_task",
        version=1,
        queue="default",
        status=TaskStatus.STARTED,
        submitted_at=dt.datetime.now(dt.UTC),
        dag_run_id=dag_run_id,
    )


async def _commit(state, stage) -> None:
    pipe = state.pipeline(transaction=True)
    stage(pipe)
    await pipe.execute()


async def _claim(state, task: Task) -> None:
    """Create the task's heartbeat lease, as a claim does."""
    task.heartbeat_at = dt.datetime.now(dt.UTC)
    await _commit(state, lambda pipe: state.stage_set_heartbeat(pipe, task))


# ── cancel requests ──────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_a_cancel_request_needs_a_heartbeat_lease(task_adapter):
    state, _ = task_adapter
    task = _running()
    await state.save_task(task)

    assert await state.request_task_cancel(task) is False
    assert await state.get_cancel_requests([task.id], []) == (set(), set())


@pytest.mark.asyncio
async def test_a_cancel_request_is_read_back_for_its_task_only(task_adapter):
    state, _ = task_adapter
    task, other = _running(), _running()
    for t in (task, other):
        await state.save_task(t)
        await _claim(state, t)

    assert await state.request_task_cancel(task) is True

    assert await state.get_cancel_requests([task.id, other.id], []) == ({task.id}, set())


@pytest.mark.asyncio
async def test_a_cancel_request_ends_with_its_lease(task_adapter):
    """The write that takes the task out of STARTED removes the lease, and the request with it."""
    state, _ = task_adapter
    task = _running()
    await state.save_task(task)
    await _claim(state, task)
    await state.request_task_cancel(task)

    await _commit(state, lambda pipe: state.stage_remove_heartbeat(pipe, task))

    assert await state.get_cancel_requests([task.id], []) == (set(), set())


@pytest.mark.asyncio
async def test_a_new_lease_inherits_no_cancel_request(task_adapter):
    state, _ = task_adapter
    task = _running()
    await state.save_task(task)
    await _claim(state, task)
    await state.request_task_cancel(task)

    await _claim(state, task)  # a later attempt's claim

    assert await state.get_cancel_requests([task.id], []) == (set(), set())


@pytest.mark.asyncio
async def test_a_record_save_neither_writes_nor_clears_a_cancel_request(task_adapter):
    state, _ = task_adapter
    task = _running()
    await state.save_task(task)
    await _claim(state, task)
    await state.request_task_cancel(task)

    task.results = {"progress": 1}
    await state.save_task(task)

    assert await state.get_cancel_requests([task.id], []) == ({task.id}, set())


@pytest.mark.asyncio
async def test_cancelling_runs_are_reported(task_adapter):
    state, submit = task_adapter
    cancelling, running = ULID(), ULID()
    for run in (cancelling, running):
        task = _running(run)
        task.status = TaskStatus.SUBMITTED
        await submit.submit_task(task)
    await state.mark_dag_run_cancelling(cancelling)

    assert await state.get_cancel_requests([], [cancelling, running, ULID()]) == (set(), {cancelling})


@pytest.mark.asyncio
async def test_no_ids_reads_nothing(task_adapter):
    state, _ = task_adapter
    assert await state.get_cancel_requests([], []) == (set(), set())


# ── saga writes ──────────────────────────────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", list(SagaWrite))
async def test_a_saga_write_is_recorded_and_read_back(task_adapter, kind):
    state, _ = task_adapter
    write = PendingSagaWrite.new(kind, ULID(), dt.datetime(2030, 1, 1, tzinfo=dt.UTC))

    await _commit(state, lambda pipe: state.stage_record_saga_write(pipe, write))

    assert await state.get_saga_writes(kind, write.recorded_at + LATER) == [write]
    other = next(k for k in SagaWrite if k != kind)
    assert await state.get_saga_writes(other, write.recorded_at + LATER) == []


@pytest.mark.asyncio
async def test_only_writes_recorded_before_the_cutoff_are_listed(task_adapter):
    state, _ = task_adapter
    write = PendingSagaWrite.new(SagaWrite.SCHEDULER_ADD, ULID(), dt.datetime.now(dt.UTC))
    await _commit(state, lambda pipe: state.stage_record_saga_write(pipe, write))

    assert await state.get_saga_writes(SagaWrite.SCHEDULER_ADD, write.recorded_at) == []


@pytest.mark.asyncio
async def test_saga_writes_are_listed_oldest_first_up_to_the_limit(task_adapter):
    state, _ = task_adapter
    base = dt.datetime.now(dt.UTC) - dt.timedelta(hours=1)
    writes = [
        PendingSagaWrite(SagaWrite.DLQ_ADD, ULID(), str(ULID()), base + dt.timedelta(seconds=i), base)
        for i in (2, 0, 1)
    ]
    for w in writes:
        await _commit(state, lambda pipe, w=w: state.stage_record_saga_write(pipe, w))

    listed = await state.get_saga_writes(SagaWrite.DLQ_ADD, dt.datetime.now(dt.UTC), limit=2)

    assert listed == sorted(writes, key=lambda w: w.recorded_at)[:2]


@pytest.mark.asyncio
async def test_a_later_write_replaces_the_earlier_one_and_survives_its_clear(task_adapter):
    """One record per (kind, task): the clear of the replaced write is a no-op."""
    state, _ = task_adapter
    task_id = ULID()
    first = PendingSagaWrite.new(SagaWrite.SCHEDULER_ADD, task_id, dt.datetime(2030, 1, 1, tzinfo=dt.UTC))
    second = PendingSagaWrite.new(SagaWrite.SCHEDULER_ADD, task_id, dt.datetime(2031, 1, 1, tzinfo=dt.UTC))
    for w in (first, second):
        await _commit(state, lambda pipe, w=w: state.stage_record_saga_write(pipe, w))
    cutoff = second.recorded_at + LATER

    await state.clear_saga_write(first)
    assert await state.get_saga_writes(SagaWrite.SCHEDULER_ADD, cutoff) == [second]

    await state.clear_saga_write(second)
    assert await state.get_saga_writes(SagaWrite.SCHEDULER_ADD, cutoff) == []


@pytest.mark.asyncio
async def test_a_saga_write_staged_in_a_failed_transaction_is_not_recorded(task_adapter):
    """The record commits with the change it follows, or not at all."""
    state, _ = task_adapter
    write = PendingSagaWrite.new(SagaWrite.DLQ_ADD, ULID(), dt.datetime.now(dt.UTC))
    existing = _running()
    existing.status = TaskStatus.SUBMITTED
    await state.save_task(existing)

    def _plan(found, cancelling):
        async def _stage(pipe):
            state.stage_record_saga_write(pipe, write)
            raise RuntimeError("the plan fails after staging")

        return _stage

    with pytest.raises(RuntimeError):
        await state.transact_on_records([existing.id], _plan)

    assert await state.get_saga_writes(SagaWrite.DLQ_ADD, write.recorded_at + LATER) == []
