"""
Implementation-specific tests for SQLTaskState.

Tests the atomic pipeline path (stage_* methods via SQLTransactionBatch) and
the ``clean()`` method, verified through the public saga API rather than raw DB
queries.  ``TaskSubmitProtocol`` coverage is provided by the contract tests in
test_task_submit_common.py; SQLTaskSubmit-specific behaviour (submit_task,
get_next_task) is exercised here only as test setup for state operations.
"""

import datetime as dt
from unittest.mock import patch

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from ulid import ULID

from jobbers.adapters.sql import SQLTaskState, SQLTaskSubmit
from jobbers.migrations.schema import task_queue
from jobbers.models.task import Task, TaskPagination
from jobbers.models.task_status import TaskStatus

FROZEN_TIME = dt.datetime(2024, 1, 1, tzinfo=dt.UTC)
ULID1 = ULID.from_str("01JQC31AJP7TSA9X8AEP64XG01")
ULID2 = ULID.from_str("01JQC31AJP7TSA9X8AEP64XG02")
ULID3 = ULID.from_str("01JQC31AJP7TSA9X8AEP64XG03")


def make_task(
    task_id: ULID = ULID1,
    name: str = "my_task",
    queue: str = "default",
    status: TaskStatus = TaskStatus.SUBMITTED,
    submitted_at: dt.datetime = FROZEN_TIME,
) -> Task:
    task = Task(id=task_id, name=name, queue=queue, status=status)
    task.submitted_at = submitted_at
    return task


# ── stage_submit_task ─────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_stage_submit_task_persists_and_retrieves(session_factory):
    """stage_submit_task inside a SQLTransactionBatch persists the task."""
    state = SQLTaskState(session_factory)
    task = make_task()
    pipe = state.pipeline(transaction=True)
    state.stage_submit_task(pipe, task)
    await pipe.execute()
    saved = await state.get_task(ULID1)
    assert saved is not None
    assert saved.id == ULID1
    assert saved.name == "my_task"


@pytest.mark.asyncio
async def test_stage_submit_task_appears_in_queue(session_factory):
    """A task staged via stage_submit_task is returned by get_all_tasks."""
    state = SQLTaskState(session_factory)
    task = make_task()
    pipe = state.pipeline(transaction=True)
    state.stage_submit_task(pipe, task)
    await pipe.execute()
    results = await state.get_all_tasks(TaskPagination(queue="default"))
    assert any(t.id == ULID1 for t in results)


# ── stage_requeue ─────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_stage_requeue_persists_and_retrieves(session_factory):
    """stage_requeue inside a SQLTransactionBatch persists the task."""
    state = SQLTaskState(session_factory)
    task = make_task()
    pipe = state.pipeline(transaction=True)
    state.stage_requeue(pipe, task)
    await pipe.execute()
    saved = await state.get_task(ULID1)
    assert saved is not None
    assert saved.id == ULID1


# ── stage_remove_from_queue ───────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_stage_remove_from_queue_removes_from_queue(session_factory):
    """stage_remove_from_queue removes the task from task_queue; tasks record is preserved."""
    state = SQLTaskState(session_factory)
    submit = SQLTaskSubmit(session_factory)
    task = make_task()
    await submit.submit_task(task)
    pipe = state.pipeline(transaction=True)
    state.stage_remove_from_queue(pipe, task)
    await pipe.execute()
    assert await state.task_exists(ULID1)
    assert await submit.get_next_task(queues={"default"}, pop_timeout=1) is None


# ── stage_save ────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_stage_save_upserts(session_factory):
    """stage_save called twice with an updated name reflects the latest version."""
    state = SQLTaskState(session_factory)
    task = make_task()
    pipe = state.pipeline(transaction=True)
    state.stage_save(pipe, task)
    await pipe.execute()
    task.name = "updated_name"
    pipe = state.pipeline(transaction=True)
    state.stage_save(pipe, task)
    await pipe.execute()
    saved = await state.get_task(ULID1)
    assert saved is not None
    assert saved.name == "updated_name"


# ── stage_init_fan_in ─────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_stage_init_fan_in_creates_members(session_factory):
    """stage_init_fan_in via SQLTransactionBatch → get_fan_in_members returns the set."""
    state = SQLTaskState(session_factory)
    dag_run_id = ULID()
    fan_in_key = "fan-in:sql-test"
    predecessor_ids = {ULID1, ULID2, ULID3}
    pipe = state.pipeline(transaction=True)
    state.stage_init_fan_in(pipe, dag_run_id, fan_in_key, predecessor_ids)
    await pipe.execute()
    assert set(await state.get_fan_in_members(dag_run_id, fan_in_key)) == predecessor_ids


# ── close_dag_run_task ────────────────────────────────────────────────────────
#
# Decreasing-count/idempotency protocol behaviour is covered once, against all
# three backends, by test_task_state_common.py's test_close_dag_run_task_*
# tests. The test below only pins the SQL-specific locking implementation
# detail (which table the serializing FOR UPDATE targets) that those common
# tests can't see and don't need to.


@pytest.mark.asyncio
async def test_close_dag_run_task_locks_dag_runs_anchor_not_every_pending_row(session_factory):
    """
    close_dag_run_task's serializing lock targets the run's single dag_runs row.

    Regression test: an earlier version of this lock selected FOR UPDATE over every
    dag_run_pending row in the run (unfiltered by task_id), which serializes every
    concurrent sibling completion in the run instead of just the read-then-write for
    one task -- a severe throughput cost for large fan-outs on Postgres. Locking the
    run's one dag_runs row gives the same serialization guarantee without a lock
    that grows with the run's size. This can't be observed behaviourally under
    SQLite's single-connection test fixture, so it's pinned by inspecting the
    compiled lock statement instead.
    """
    state = SQLTaskState(session_factory)
    submit = SQLTaskSubmit(session_factory)
    dag_run_id = ULID()
    task = make_task(ULID1, submitted_at=FROZEN_TIME)
    task.dag_run_id = dag_run_id
    await submit.submit_task(task)

    original_execute = AsyncSession.execute
    captured_statements: list[str] = []

    async def _capturing_execute(self, statement, *args, **kwargs):
        captured_statements.append(str(statement))
        return await original_execute(self, statement, *args, **kwargs)

    with patch.object(AsyncSession, "execute", _capturing_execute):
        await state.close_dag_run_task(dag_run_id, ULID1)

    lock_statement = captured_statements[0]
    assert "FROM dag_runs" in lock_statement
    assert "dag_run_pending" not in lock_statement


@pytest.mark.asyncio
async def test_fan_in_complete_locks_fan_in_anchor_not_task_fan_in(session_factory):
    """
    fan_in_complete's serializing lock targets the fan-in group's fan_in_anchors row.

    Regression test for the missing lock this test pins: without it, two predecessors
    completing concurrently under Postgres READ COMMITTED could each run their COUNT
    before the other's UPDATE commits, so both see a stale remaining > 0 and the
    collector never fires. Mirrors close_dag_run_task's dag_runs anchor lock. Can't be
    observed behaviourally under SQLite's single-connection test fixture, so it's
    pinned by inspecting the compiled lock statement instead.
    """
    state = SQLTaskState(session_factory)
    dag_run_id = ULID()
    fan_in_key = "fan-in-key-1"
    await state.init_fan_in(dag_run_id, fan_in_key, {ULID1, ULID2})

    original_execute = AsyncSession.execute
    captured_statements: list[str] = []

    async def _capturing_execute(self, statement, *args, **kwargs):
        captured_statements.append(str(statement))
        return await original_execute(self, statement, *args, **kwargs)

    with patch.object(AsyncSession, "execute", _capturing_execute):
        await state.fan_in_complete(dag_run_id, fan_in_key, ULID1)

    lock_statement = captured_statements[0]
    assert "FROM fan_in_anchors" in lock_statement
    assert "task_fan_in" not in lock_statement


# ── transaction atomicity ─────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_multiple_stages_commit_atomically(session_factory):
    """All ops staged in one pipeline are committed together."""
    state = SQLTaskState(session_factory)
    t1 = make_task(ULID1, name="task_a")
    t2 = make_task(ULID2, name="task_b")
    pipe = state.pipeline(transaction=True)
    state.stage_submit_task(pipe, t1)
    state.stage_submit_task(pipe, t2)
    await pipe.execute()
    ids = {t.id for t in await state.get_all_tasks(TaskPagination(queue="default"))}
    assert ULID1 in ids
    assert ULID2 in ids


@pytest.mark.asyncio
async def test_submit_task_rolls_back_task_queue_write_if_dag_run_registration_fails(session_factory):
    """
    submit_task's task_queue write and DAG-run registration commit atomically.

    Regression test: _register_dag_run used to run in its own separate transaction after
    the task+queue write already committed. A crash/failure during DAG-run registration
    left a running, queued task with no corresponding dag_runs row, corrupting DAG
    completion bookkeeping. Folding registration into the same transaction means a failure
    here rolls back the task_queue write too, instead of leaving that inconsistency.
    """
    submit = SQLTaskSubmit(session_factory)
    dag_run_id = ULID()
    task = make_task(ULID1, submitted_at=FROZEN_TIME)
    task.dag_run_id = dag_run_id

    original_execute = AsyncSession.execute

    async def _failing_execute(self, statement, *args, **kwargs):
        if "INSERT INTO dag_runs" in str(statement):
            raise RuntimeError("boom")
        return await original_execute(self, statement, *args, **kwargs)

    with patch.object(AsyncSession, "execute", _failing_execute), pytest.raises(RuntimeError, match="boom"):
        await submit.submit_task(task)

    async with session_factory() as session:
        result = await session.execute(select(task_queue).where(task_queue.c.task_id == str(ULID1)))
        assert result.first() is None


class _Killed(BaseException):
    """Stands in for a cancelled worker task: not an Exception, so no except-Exception runs."""


def _capture_pipes(state, monkeypatch) -> list:
    pipes: list = []
    real = state.pipeline

    def _pipeline(*args, **kwargs):
        pipes.append(real(*args, **kwargs))
        return pipes[-1]

    monkeypatch.setattr(state, "pipeline", _pipeline)
    return pipes


@pytest.mark.asyncio
async def test_a_failed_read_closes_the_batch_its_caller_opened(session_factory, monkeypatch):
    """
    atomic_save_if_status closes the batch its read opened when that read raises.

    The read runs outside SQLTransactionBatch.execute()'s own try/finally, so the caller that
    opened the batch closes it on every exit, or a pooled connection leaks.
    """
    state = SQLTaskState(session_factory)
    task = make_task(ULID1, submitted_at=FROZEN_TIME)
    await state.save_task(task)
    pipes = _capture_pipes(state, monkeypatch)
    original_execute = AsyncSession.execute

    async def _failing_execute(self, statement, *args, **kwargs):
        if "FROM tasks" in str(statement):
            raise RuntimeError("boom")
        return await original_execute(self, statement, *args, **kwargs)

    with patch.object(AsyncSession, "execute", _failing_execute), pytest.raises(RuntimeError, match="boom"):
        await state.atomic_save_if_status(task, task.status, lambda pipe: None)

    assert pipes[0]._session is None


@pytest.mark.asyncio
async def test_a_kill_between_the_reads_and_the_commit_closes_the_batch(session_factory, monkeypatch):
    """
    transact_on_records closes the batch when a BaseException lands after its reads.

    A cancelled worker task raises CancelledError, which no ``except Exception`` catches;
    left open, the session would hold its connection, and on SQLite a read transaction,
    until garbage collection. The crash-point sweep found it as a later session's BEGIN
    colliding with the leaked one.
    """
    state = SQLTaskState(session_factory)
    await state.save_task(make_task(ULID1, submitted_at=FROZEN_TIME))
    pipes = _capture_pipes(state, monkeypatch)

    def _plan(stored, cancelling):
        raise _Killed

    with pytest.raises(_Killed):
        await state.transact_on_records([ULID1], _plan)

    assert pipes[0]._session is None
