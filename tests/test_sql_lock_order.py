"""
One SQL lock order everywhere: task rows, then the run's ``dag_runs`` row.

A status change locks its task row and then ``dag_runs`` for the outcome; ``spawn`` must
take them in the same order, or the two deadlock on Postgres. SQLite has no row locks,
so the tests record the order the locking reads are issued in.
"""

from __future__ import annotations

import datetime as dt

import pytest
from sqlalchemy import event

from jobbers.adapters.sql.task_state import SQLTaskState
from jobbers.models.dag import DAGNode
from jobbers.models.task import TaskStatus
from tests._dag_harness import (
    _probe,
    registered_tasks,
)


@pytest.fixture(autouse=True)
def _registry():
    yield from registered_tasks()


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
    popped = await sm.get_next_task(["default"])
    assert popped is not None
    popped.set_status(TaskStatus.STARTED)
    assert await sm.claim_task(popped)
    locks = _record_locks(sm.task_state, monkeypatch)

    popped.set_status(TaskStatus.FAILED)
    assert await sm.fail_task(popped)

    assert locks[:1] == ["tasks"], locks
    assert "dag_runs" in locks


@pytest.mark.asyncio
async def test_the_run_sweep_locks_its_task_rows(state_manager_sql, monkeypatch):
    """The sweep locks the aged runs' task rows before it reads their statuses, so a resume cannot slip between."""
    sm = state_manager_sql
    dag_run_id, _ = await sm.submit_dag(DAGNode("probe"), name="t")
    locks = _record_locks(sm.task_state, monkeypatch)

    await sm.task_state.clean_dag_runs(dt.datetime.now(dt.UTC) + dt.timedelta(days=1), dt.timedelta(hours=1))

    assert locks[:1] == ["tasks"], locks
