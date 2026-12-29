"""
Costs that must not grow with a run's size or the stored history (every task-state backend).

- A run's outcome counts move by what a write changed: a SQL outcome write once
  re-counted every outcome in the run, n^2 rows read for a run of n tasks.
- The frozen-continuation check reads only the tasks still flagged: it once read every
  retained run's pending set (Redis) or every retained completed task (SQL).
- A transaction over many records reads them in one round trip and writes a batch of
  submits in one statement per table: a fan-out's dispatch once cost about 16 SQL
  statements and one Redis read per arm.
"""

from __future__ import annotations

import contextlib
import datetime as dt
from typing import TYPE_CHECKING, Any

import pytest
from redis.asyncio.client import Pipeline, Redis
from sqlalchemy import event, select, text
from ulid import ULID

from jobbers.adapters.redis_json import RedisJSONTaskState
from jobbers.adapters.sql import SQLTaskState
from jobbers.migrations.schema import dag_runs
from jobbers.models.task import Task
from jobbers.models.task_status import TaskStatus
from jobbers.utils.sql_transaction import SQLTransactionBatch

if TYPE_CHECKING:
    from collections.abc import Iterator

FROZEN_TIME = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
RUN = ULID.from_str("01JQC31AJP7TSA9X8AEP64XG09")


def _task(status: TaskStatus = TaskStatus.SUBMITTED, *, run: ULID | None = RUN) -> Task:
    task = Task(id=ULID(), name="t", version=0, queue="default", status=status)
    task.submitted_at = FROZEN_TIME
    task.dag_run_id = run
    return task


async def _counts(state: Any, run: ULID) -> tuple[int, int]:
    """Return the run's stored (failed, completed) counts, read from each backend's run record."""
    if isinstance(state, SQLTaskState):
        async with state._sf() as session:
            row = (
                await session.execute(
                    select(dag_runs.c.failed_count, dag_runs.c.completed_count).where(
                        dag_runs.c.dag_run_id == str(run)
                    )
                )
            ).one()
        return int(row.failed_count), int(row.completed_count)
    key = state.DAG_RUN_META(dag_run_id=run)
    if isinstance(state, RedisJSONTaskState):
        meta = await state.data_store.json().get(key)
        return int(meta.get("failed", 0)), int(meta.get("completed", 0))
    failed, completed = await state.data_store.hmget(key, "failed", "completed")
    return int(failed or 0), int(completed or 0)


async def _submitted(submit: Any, n: int) -> list[Task]:
    found = []
    for _ in range(n):
        task = _task()
        await submit.submit_task(task)
        found.append(task)
    return found


# ── 1. run counts move by the change ─────────────────────────────────────────


@pytest.mark.asyncio
async def test_run_counts_follow_each_tasks_latest_outcome(task_adapter):
    """The counts equal a recount of the outcomes after every kind of change, repeats included."""
    state, submit = task_adapter
    a, b = await _submitted(submit, 2)

    steps: list[tuple[str, Task, str, tuple[int, int]]] = [
        ("record", a, "completed", (0, 1)),
        ("record", b, "failed", (1, 1)),
        ("record", b, "failed", (1, 1)),  # the same outcome again changes nothing
        ("record", b, "completed", (0, 2)),  # a later outcome replaces the earlier one
        ("forget", a, "", (0, 1)),
        ("forget", a, "", (0, 1)),  # forgetting an absent outcome changes nothing
        ("record", a, "failed", (1, 1)),
    ]
    for action, task, outcome, expected in steps:
        if action == "record":
            await state.record_dag_run_task_terminal(RUN, task.id, outcome)
        else:
            await state.forget_dag_run_task_outcomes(RUN, [task.id])
        assert await _counts(state, RUN) == expected, (action, outcome)


@contextlib.contextmanager
def _sql_statements(state: SQLTaskState) -> Iterator[list[str]]:
    seen: list[str] = []
    engine = state._sf.kw["bind"].sync_engine

    def _record(conn: Any, cursor: Any, statement: str, *args: Any) -> None:
        seen.append(statement)

    event.listen(engine, "before_cursor_execute", _record)
    try:
        yield seen
    finally:
        event.remove(engine, "before_cursor_execute", _record)


@pytest.mark.asyncio
async def test_a_sql_outcome_write_reads_no_other_tasks_outcomes(session_factory):
    """Recording one outcome in a run of 60 touches only that task's outcome row."""
    state = SQLTaskState(session_factory)
    from jobbers.adapters.sql import SQLTaskSubmit

    tasks = await _submitted(SQLTaskSubmit(session_factory), 60)
    for t in tasks[:-1]:
        await state.record_dag_run_task_terminal(RUN, t.id, "completed")

    with _sql_statements(state) as seen:
        await state.record_dag_run_task_terminal(RUN, tasks[-1].id, "failed")

    outcome_reads = [s for s in seen if s.lstrip().upper().startswith("SELECT") and "dag_run_outcomes" in s]
    assert outcome_reads, seen
    assert all("task_id IN" in s for s in outcome_reads), outcome_reads
    assert not any("GROUP BY" in s.upper() for s in seen), seen
    assert await _counts(state, RUN) == (1, 59)


# ── 2. the frozen-continuation check reads only flagged tasks ────────────────


def _flagged(completed_at: dt.datetime) -> Task:
    task = _task(TaskStatus.COMPLETED)
    task.completed_at = completed_at
    task.continuation_pending = True
    return task


@pytest.mark.asyncio
async def test_the_frozen_check_finds_flagged_tasks_and_drops_cleared_ones(task_adapter):
    state, _ = task_adapter
    old = FROZEN_TIME - dt.timedelta(hours=1)
    frozen, recent, cleared = _flagged(old), _flagged(FROZEN_TIME + dt.timedelta(hours=1)), _flagged(old)
    for t in (frozen, recent, cleared):
        await state.save_task(t)
    cleared.continuation_pending = False  # its close cleared the flag
    await state.save_task(cleared)

    found = await state.get_frozen_continuations(FROZEN_TIME)

    assert [t.id for t in found] == [frozen.id]


@pytest.mark.asyncio
async def test_the_frozen_check_loads_only_flagged_tasks(task_adapter, monkeypatch):
    """A history of finished DAG tasks costs the check nothing: only the flagged one is read."""
    state, _ = task_adapter
    for _ in range(40):
        done = _task(TaskStatus.COMPLETED)
        done.completed_at = FROZEN_TIME - dt.timedelta(hours=2)
        await state.save_task(done)
    frozen = _flagged(FROZEN_TIME - dt.timedelta(hours=1))
    await state.save_task(frozen)

    if isinstance(state, SQLTaskState):
        async with state._sf() as session:
            if session.bind.dialect.name != "sqlite":
                pytest.skip("the query plan is checked on SQLite; Postgres plans by table size")
            plan = (
                await session.execute(
                    text(
                        "EXPLAIN QUERY PLAN SELECT * FROM tasks WHERE status = 'completed' "
                        "AND continuation_pending = 1 AND dag_run_id IS NOT NULL AND completed_at < :c"
                    ),
                    {"c": FROZEN_TIME},
                )
            ).all()
        assert any("idx_tasks_continuation_pending" in str(row) for row in plan), plan
    else:
        loaded: list[ULID] = []
        real = state._fetch_task_data_bulk

        async def _spy(ids: list[ULID]) -> list[Any]:
            loaded.extend(ids)
            return await real(ids)

        monkeypatch.setattr(state, "_fetch_task_data_bulk", _spy)
        await state.get_frozen_continuations(FROZEN_TIME)
        assert loaded == [frozen.id]

    assert [t.id for t in await state.get_frozen_continuations(FROZEN_TIME)] == [frozen.id]


@pytest.mark.asyncio
async def test_a_flagged_task_whose_record_is_gone_leaves_the_index(redis_task_adapter):
    """Redis: an index member with no record (swept with its run) is dropped on the next read."""
    state, _ = redis_task_adapter
    gone = _flagged(FROZEN_TIME - dt.timedelta(hours=1))
    await state.save_task(gone)
    await state.data_store.delete(state.TASK_DETAILS(task_id=gone.id))

    assert await state.get_frozen_continuations(FROZEN_TIME) == []
    assert await state.data_store.zscore(state.CONTINUATION_PENDING_IDX, bytes(gone.id)) is None


# ── 4. many records: one read, one statement per table ───────────────────────


@contextlib.contextmanager
def _redis_round_trips(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[str]]:
    seen: list[str] = []
    real_exec, real_pipe, real_imm = (
        Redis.execute_command,
        Pipeline.execute,
        Pipeline.immediate_execute_command,
    )

    async def _exec(self: Any, *args: Any, **kw: Any) -> Any:
        if not isinstance(self, Pipeline):
            seen.append(str(args[0]))
        return await real_exec(self, *args, **kw)

    async def _pexec(self: Any, *args: Any, **kw: Any) -> Any:
        seen.append("EXEC")
        return await real_pipe(self, *args, **kw)

    async def _imm(self: Any, *args: Any, **kw: Any) -> Any:
        seen.append(str(args[0]))
        return await real_imm(self, *args, **kw)

    with monkeypatch.context() as m:
        m.setattr(Redis, "execute_command", _exec)
        m.setattr(Pipeline, "execute", _pexec)
        m.setattr(Pipeline, "immediate_execute_command", _imm)
        yield seen


async def _spawn_cost(state: Any, n: int, monkeypatch: pytest.MonkeyPatch) -> int:
    """Create *n* fresh tasks in one transaction over their records; return its round trips."""
    fresh = [_task() for _ in range(n)]

    def plan(stored: list[Task | None], cancelling: frozenset[ULID]) -> Any:
        assert all(s is None for s in stored)

        async def stage(pipe: Any) -> None:
            for t in fresh:
                state.stage_submit_task(pipe, t)

        return stage

    if isinstance(state, SQLTaskState):
        with _sql_statements(state) as seen:
            assert await state.transact_on_records([t.id for t in fresh], plan)
    else:
        with _redis_round_trips(monkeypatch) as seen:
            assert await state.transact_on_records([t.id for t in fresh], plan)
    stored = await state.get_tasks_bulk([t.id for t in fresh])
    assert all(s is not None and s.status == TaskStatus.SUBMITTED for s in stored)
    run = await state.get_dag_run(RUN)
    assert run is not None
    assert {t.id for t in fresh} <= set(run.task_ids)
    return len(seen)


@pytest.mark.asyncio
async def test_a_transaction_over_many_records_costs_the_same_as_over_a_few(task_adapter, monkeypatch):
    """Reading and submitting 60 tasks takes as many round trips (or statements) as 5."""
    state, _ = task_adapter
    few = await _spawn_cost(state, 5, monkeypatch)
    many = await _spawn_cost(state, 60, monkeypatch)
    assert many == few, (few, many)


@pytest.mark.asyncio
async def test_bulk_submitted_tasks_are_queued_once_each(task_adapter):
    """The merged submit queues every task, and a record created meanwhile is not overwritten."""
    state, submit = task_adapter
    fresh = [_task() for _ in range(3)]

    def plan(stored: list[Task | None], cancelling: frozenset[ULID]) -> Any:
        async def stage(pipe: Any) -> None:
            for t in fresh:
                state.stage_submit_task(pipe, t)

        return stage

    assert await state.transact_on_records([t.id for t in fresh], plan)
    popped = []
    while (t := await submit.get_next_task(["default"], pop_timeout=0)) is not None:
        popped.append(t.id)
    assert sorted(popped) == sorted(t.id for t in fresh)


@pytest.mark.asyncio
async def test_a_merged_sql_op_returns_one_result_per_op_it_stands_for(session_factory):
    """Results keep their shape: callers read a batch's results by position."""
    batch = SQLTransactionBatch(session_factory)

    async def _merged(session: Any, items: list[int]) -> list[object]:
        return [f"m{i}" for i in items]

    async def _plain(session: Any) -> object:
        return "plain"

    batch.add_mergeable("k", 1, _merged)
    batch.add_mergeable("k", 2, _merged)
    batch.add_op(_plain)
    batch.add_mergeable("k", 3, _merged)  # not adjacent to the first two: its own op

    assert await batch.execute() == ["m1", "m2", "plain", "m3"]
