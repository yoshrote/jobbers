"""
Reproductions for the fifth review's findings, on Redis and SQL where the backend allows.

- **Lock order (SQL).** ``transact_on_records`` locked the run's ``dag_runs`` row before
  the task rows, while every status change locks its task row first and ``dag_runs``
  after (outcome, close): two such transactions on Postgres deadlock. SQLite has no row
  locks, so the test records the order the locking reads are issued in.
- **A DLQ copy's heartbeat (SQL).** The insert half of the SQL upsert wrote the record's
  ``heartbeat_at``, so resubmitting a DLQ entry whose task record is gone created a
  ``SUBMITTED`` task that looked running.
- **The cancelling check outside the guard.** ``spawn`` read the run's cancelling flag
  before its transaction, and ``request_dag_cancellation`` listed the run's tasks before
  marking it: a task spawned in between was queued into a cancelled run and ran.
- **A stale heartbeat in Redis listings.** The Redis record carried ``heartbeat_at``, and
  ``get_all_tasks`` decoded it as stored, so a finished task showed its last beat.
"""

from __future__ import annotations

import datetime as dt
from typing import Any

import pytest
from sqlalchemy import event
from ulid import ULID

from jobbers.adapters.sql.task_state import SQLTaskState
from jobbers.models.dag import DAGNode
from jobbers.models.task import Task, TaskPagination, TaskStatus


@pytest.fixture(params=["redis", "sql"])
def sm(request, state_manager_real_ta, state_manager_sql):
    return state_manager_real_ta if request.param == "redis" else state_manager_sql


def _probe(**kw: Any) -> Task:
    return Task(id=ULID(), name="probe", version=0, queue="default", **kw)


# ── lock order ────────────────────────────────────────────────────────────────


def _record_locks(state: SQLTaskState, monkeypatch) -> list[str]:
    """Record the table of every ``SELECT ... FOR UPDATE`` the adapter issues, in order."""
    monkeypatch.setattr(SQLTaskState, "_use_for_update", property(lambda self: True))
    locks: list[str] = []
    engine = state._sf.kw["bind"].sync_engine

    def _before(conn, cursor, statement, parameters, context, executemany) -> None:
        stmt = getattr(context, "compiled", None)
        select = getattr(stmt, "statement", None) if stmt is not None else None
        if getattr(select, "_for_update_arg", None) is not None:
            locks.append(next(iter(select.get_final_froms())).name)

    event.listen(engine, "before_cursor_execute", _before)
    return locks


@pytest.mark.asyncio
async def test_a_guarded_spawn_locks_task_rows_before_the_run_row(state_manager_sql, monkeypatch):
    """
    One lock order everywhere: task rows, then ``dag_runs``.

    A status change (``transition``) locks its task row and then ``dag_runs`` for the
    outcome; ``spawn`` must take them in the same order, or the two deadlock on Postgres.
    """
    sm = state_manager_sql
    dag_run_id, _ = await sm.submit_dag(DAGNode("probe"), name="t")
    successor = _probe(dag_run_id=dag_run_id)
    existing = _probe(dag_run_id=dag_run_id)
    await sm.task_state.save_task(existing.model_copy(update={"status": TaskStatus.COMPLETED}))
    locks = _record_locks(sm.task_state, monkeypatch)

    await sm.spawn([successor, existing], register=False)

    assert "dag_runs" in locks
    first_run_lock = locks.index("dag_runs")
    assert "tasks" in locks[:first_run_lock], locks
    assert "tasks" not in locks[first_run_lock:], locks


@pytest.mark.asyncio
async def test_a_status_change_locks_its_task_row_before_the_run_row(state_manager_sql, monkeypatch):
    """The order ``spawn`` must agree with: a DAG task failing locks ``tasks``, then ``dag_runs``."""
    sm = state_manager_sql
    root = DAGNode("probe")
    await sm.submit_dag(root, name="t")
    popped = await sm.get_next_task(["default"], pop_timeout=1)
    assert popped is not None
    popped.set_status(TaskStatus.STARTED)
    assert await sm.claim_task(popped)
    locks = _record_locks(sm.task_state, monkeypatch)

    popped.set_status(TaskStatus.FAILED)
    assert await sm.fail_task(popped)

    assert locks[:1] == ["tasks"], locks
    assert "dag_runs" in locks


# ── a DLQ copy's heartbeat ────────────────────────────────────────────────────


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


# ── the cancelling check ──────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_a_cancel_marked_before_a_spawn_commits_cancels_the_spawned_task(sm, monkeypatch):
    """
    The run is marked cancelling after ``spawn`` would have looked and before it commits.

    Its decision must be made from the flag read under the transaction's guard: the task
    is recorded ``CANCELLED`` and never queued.
    """
    dag_run_id, _ = await sm.submit_dag(DAGNode("probe"), name="t")
    successor = _probe(dag_run_id=dag_run_id)
    real = sm.task_state.transact_on_records

    async def _cancel_lands_first(*args: Any, **kwargs: Any) -> bool:
        await sm.task_state.mark_dag_run_cancelling(dag_run_id)
        return await real(*args, **kwargs)

    monkeypatch.setattr(sm.task_state, "transact_on_records", _cancel_lands_first)
    await sm.spawn([successor])
    monkeypatch.undo()

    stored = await sm.task_state.get_task(successor.id)
    assert stored is not None
    assert stored.status == TaskStatus.CANCELLED
    queued = [await sm.get_next_task(["default"], pop_timeout=0) for _ in range(2)]
    assert successor.id not in {t.id for t in queued if t is not None}


@pytest.mark.asyncio
async def test_a_cancel_between_the_guarded_read_and_the_commit_retries_the_spawn(
    state_manager_real_ta,
):
    """
    Redis: the mark lands after the plan read the flag, while the writes are being staged.

    The flag must be watched, so the commit fails and the rerun of the plan sees it.
    """
    sm = state_manager_real_ta
    dag_run_id, _ = await sm.submit_dag(DAGNode("probe"), name="t")
    successor = _probe(dag_run_id=dag_run_id)
    marked = False

    async def _cancel_lands_while_staging(pipe: Any) -> None:
        nonlocal marked
        if not marked:
            marked = True
            await sm.task_state.mark_dag_run_cancelling(dag_run_id)  # another connection

    await sm.spawn([successor], extra=_cancel_lands_while_staging)

    assert marked
    stored = await sm.task_state.get_task(successor.id)
    assert stored is not None
    assert stored.status == TaskStatus.CANCELLED


@pytest.mark.asyncio
async def test_a_task_spawned_while_the_cancel_lists_the_run_is_cancelled(sm, monkeypatch):
    """
    A spawn commits after the cancel read the run's tasks and before it marked the run.

    The cancel must list the run's tasks after marking it, so the spawned task (queued
    while the run was not yet cancelling) is among those it cancels.
    """
    dag_run_id, _ = await sm.submit_dag(DAGNode("probe"), name="t")
    late = _probe(dag_run_id=dag_run_id)
    real = sm.task_state.mark_dag_run_cancelling

    async def _spawn_lands_first(run_id: ULID) -> bool:
        await sm.spawn([late.model_copy(deep=True)])
        return await real(run_id)

    monkeypatch.setattr(sm.task_state, "mark_dag_run_cancelling", _spawn_lands_first)
    result = await sm.request_dag_cancellation(dag_run_id)
    monkeypatch.undo()

    assert result is not None
    stored = await sm.task_state.get_task(late.id)
    assert stored is not None
    assert stored.status == TaskStatus.CANCELLED
    assert late.id in {r.task_id for r in result.tasks if r.status == "cancelled"}


@pytest.mark.asyncio
async def test_cancelling_a_missing_run_writes_no_flag(sm):
    """Marking comes before listing now, but only for a run that exists."""
    missing = ULID()

    assert await sm.request_dag_cancellation(missing) is None
    assert await sm.task_state.is_dag_run_cancelling(missing) is False


# ── heartbeats in listings ────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_a_retried_task_lists_without_its_last_attempts_heartbeat(sm):
    """
    An immediate retry is back in its queue carrying its last attempt's beat.

    The retry ends the lease; the listing, like ``get_task``, shows no heartbeat. (Plain
    Redis lists only queued tasks, so a queued task is what every backend can show.)
    """
    task = _probe()
    await sm.submit_task(task)
    popped = await sm.get_next_task(["default"], pop_timeout=1)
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
