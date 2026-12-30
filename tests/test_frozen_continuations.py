"""
Frozen continuations: a DAG task whose function completed but whose post-processing never finished.

A worker saves a DAG task COMPLETED with ``continuation_pending`` set, runs its
post-processing, then closes it out of its run, clearing the flag in the same
transaction. A worker killed in between (SIGKILL, out of memory, a lost machine, a SIGTERM
it could not finish through) leaves the flag set. The Cleaner's
``clean(frozen_continuation_age=...)`` marks such a task CONTINUATION_FAILED, which makes
the run resumable, and a resume redoes only the post-processing.

Every test runs on RedisTaskState on the real Redis and on the SQL adapters over SQLite,
through the worker's own entry point.
"""

from __future__ import annotations

import asyncio
import datetime as dt
from typing import TYPE_CHECKING, Any

import pytest

from jobbers import db
from jobbers.cleaner import Cleaner, CleanerOptions
from jobbers.models.dag import DAGNode, DagRunStatus, DynamicFanOut, TaskResult
from jobbers.models.task import Task, TaskStatus
from jobbers.models.task_config import DeadLetterPolicy
from jobbers.registry import register_task, reset_registry
from jobbers.task_processor import TaskProcessor
from jobbers.utils.mermaid_dag import parse_mermaid_dag

if TYPE_CHECKING:
    from ulid import ULID

CALLS: dict[str, int] = {}
ONE = 'flowchart TD\n    A["first"] --> B["second"]\n'
SPAWN = 'flowchart TD\n    S["spawn"]\n'
# Old enough for any task in these tests, and far longer than any post-processing they run.
NOW_IS_LATER = dt.timedelta(microseconds=1)


@pytest.fixture(autouse=True)
def _registry():
    reset_registry()
    CALLS.clear()

    def _make(task_name: str):
        async def _task(**kwargs: Any) -> dict[str, Any]:
            CALLS[task_name] = CALLS.get(task_name, 0) + 1
            return {}

        return _task

    for name in ("first", "second", "leaf", "collect"):
        register_task(name=name, version=0, dead_letter_policy=DeadLetterPolicy.SAVE)(_make(name))

    @register_task(name="spawn", version=0)
    async def spawn(**kwargs: Any) -> TaskResult:
        CALLS["spawn"] = CALLS.get("spawn", 0) + 1
        arms = [DAGNode("leaf", parameters={"i": i}) for i in range(2)]
        return TaskResult(results={}, fanout=DynamicFanOut(arms=arms, collector=DAGNode("collect")))

    yield
    reset_registry()


@pytest.fixture(params=["redis", "sql"])
def sm(request, monkeypatch):
    state_manager = request.getfixturevalue(
        "state_manager_real_ta" if request.param == "redis" else "state_manager_sql"
    )
    monkeypatch.setattr(db, "get_state_manager", lambda: state_manager)
    monkeypatch.setattr("jobbers.task_processor.CONTINUATION_ATTEMPTS", 1)
    return state_manager


async def _get(sm, task_id: ULID) -> Task:
    task = await sm.task_state.get_task(task_id)
    assert task is not None
    return task


async def _run(sm, task_id: ULID) -> Task:
    """Pick the stored task up as a worker does after popping it, and process it."""
    await TaskProcessor(sm).process(await _get(sm, task_id))
    return await _get(sm, task_id)


async def _by_name(sm, dag_run_id: ULID) -> dict[str, list[Task]]:
    detail = await sm.task_state.get_dag_run(dag_run_id)
    assert detail is not None
    grouped: dict[str, list[Task]] = {}
    for task in await sm.task_state.get_tasks_bulk(detail.task_ids):
        if task is not None and task.status != TaskStatus.UNSUBMITTED:
            grouped.setdefault(task.name, []).append(task)
    return grouped


async def _status(sm, dag_run_id: ULID) -> DagRunStatus:
    detail = await sm.get_dag_run(dag_run_id)
    assert detail is not None
    return detail.status


async def _killed_during(sm, method: str, task_id: ULID) -> None:
    """Run the task with its worker killed the moment post-processing calls *method*."""

    async def _killed(*args: Any, **kwargs: Any) -> Any:
        raise asyncio.CancelledError

    setattr(sm, method, _killed)
    try:
        with pytest.raises(asyncio.CancelledError):
            await _run(sm, task_id)
    finally:
        delattr(sm, method)


@pytest.mark.asyncio
async def test_a_killed_worker_leaves_a_task_the_cleaner_marks_and_a_resume_finishes(sm):
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ONE), name="t")
    await _killed_during(sm, "submit_in_scope", a.id)

    frozen = await _get(sm, a.id)
    assert frozen.status == TaskStatus.COMPLETED
    assert frozen.continuation_pending
    assert not (await sm.can_resume_dag_run(dag_run_id)).resumable  # nothing is stuck yet

    await Cleaner(sm).run(
        CleanerOptions(frozen_continuation_age=dt.timedelta(hours=1))
    )  # too recent: left alone
    assert (await _get(sm, a.id)).status == TaskStatus.COMPLETED

    await Cleaner(sm).run(CleanerOptions(frozen_continuation_age=NOW_IS_LATER))
    marked = await _get(sm, a.id)
    assert marked.status == TaskStatus.CONTINUATION_FAILED
    assert "never closed out of its run" in marked.errors[-1]
    assert await _status(sm, dag_run_id) == DagRunStatus.FAILED
    assert [t.id for t in await sm.dead_queue.get_by_ids([str(a.id)])] == [a.id]  # policy SAVE

    assert (await sm.resume_dag_run(dag_run_id)).resumed_task_ids == [a.id]
    assert await sm.dead_queue.get_by_ids([str(a.id)]) == []
    done = await _run(sm, a.id)
    assert done.status == TaskStatus.COMPLETED
    assert not done.continuation_pending
    (b,) = (await _by_name(sm, dag_run_id))["second"]
    assert (await _run(sm, b.id)).status == TaskStatus.COMPLETED
    assert await _status(sm, dag_run_id) == DagRunStatus.COMPLETE
    assert CALLS == {"first": 1, "second": 1}


@pytest.mark.asyncio
async def test_a_returned_fanout_survives_a_killed_worker(sm):
    """The fan-out a function returns is saved with the COMPLETED write, so the redo can dispatch it."""
    dag_run_id, (s,) = await sm.submit_dag(*parse_mermaid_dag(SPAWN), name="t")
    await _killed_during(sm, "dispatch_fanout", s.id)
    assert (await _get(sm, s.id)).pending_fanout is not None
    assert "leaf" not in await _by_name(sm, dag_run_id)

    await Cleaner(sm).run(CleanerOptions(frozen_continuation_age=NOW_IS_LATER))
    assert (await sm.resume_dag_run(dag_run_id)).resumed_task_ids == [s.id]
    done = await _run(sm, s.id)
    assert done.status == TaskStatus.COMPLETED
    assert done.pending_fanout is None

    leaves = (await _by_name(sm, dag_run_id))["leaf"]
    assert len(leaves) == 2
    for leaf in leaves:
        await _run(sm, leaf.id)
    (collect,) = (await _by_name(sm, dag_run_id))["collect"]
    await _run(sm, collect.id)
    assert await _status(sm, dag_run_id) == DagRunStatus.COMPLETE
    assert CALLS == {"spawn": 1, "leaf": 2, "collect": 1}


@pytest.mark.asyncio
async def test_a_slow_worker_whose_close_is_refused_leaves_the_task_for_a_resume(sm):
    """The Cleaner marks the task while its worker is still post-processing; the worker's close is refused."""
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ONE), name="t")
    real = sm.submit_in_scope

    async def _cleaner_runs_first(*args: Any, **kwargs: Any) -> Any:
        await Cleaner(sm).run(CleanerOptions(frozen_continuation_age=NOW_IS_LATER))
        return await real(*args, **kwargs)

    sm.submit_in_scope = _cleaner_runs_first
    try:
        await _run(sm, a.id)
    finally:
        del sm.submit_in_scope

    assert (await _get(sm, a.id)).status == TaskStatus.CONTINUATION_FAILED  # the Cleaner's verdict stands
    (b,) = (await _by_name(sm, dag_run_id))["second"]  # the slow worker did finish its work
    await _run(sm, b.id)
    assert await _status(sm, dag_run_id) == DagRunStatus.PARTIAL_FAILURE  # A is still stuck in the run

    assert (await sm.resume_dag_run(dag_run_id)).resumed_task_ids == [a.id]
    assert (await _run(sm, a.id)).status == TaskStatus.COMPLETED
    assert len((await _by_name(sm, dag_run_id))["second"]) == 1  # the redo did not submit B again
    assert await _status(sm, dag_run_id) == DagRunStatus.COMPLETE
    assert CALLS == {"first": 1, "second": 1}


@pytest.mark.asyncio
async def test_a_worker_that_closes_before_the_cleaners_write_wins(sm, monkeypatch):
    """The Cleaner found the task frozen, but its worker closed it before the Cleaner's write landed."""
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ONE), name="t")
    snapshot: list[Task] = []
    real = sm.submit_in_scope

    async def _cleaner_scans(*args: Any, **kwargs: Any) -> Any:
        snapshot.extend(await sm.task_state.get_frozen_continuations(dt.datetime.now(dt.UTC) + NOW_IS_LATER))
        return await real(*args, **kwargs)

    sm.submit_in_scope = _cleaner_scans
    try:
        await _run(sm, a.id)  # the worker finishes and closes A
    finally:
        del sm.submit_in_scope
    assert [t.id for t in snapshot] == [a.id]

    async def _stale_scan(completed_before: dt.datetime) -> list[Task]:
        return snapshot

    monkeypatch.setattr(sm.task_state, "get_frozen_continuations", _stale_scan)
    await Cleaner(sm).run(CleanerOptions(frozen_continuation_age=NOW_IS_LATER))

    closed = await _get(sm, a.id)
    assert closed.status == TaskStatus.COMPLETED
    assert not closed.continuation_pending
    (b,) = (await _by_name(sm, dag_run_id))["second"]
    await _run(sm, b.id)
    assert await _status(sm, dag_run_id) == DagRunStatus.COMPLETE


@pytest.mark.asyncio
async def test_a_task_that_finished_normally_is_never_marked(sm):
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ONE), name="t")
    await _run(sm, a.id)
    assert not (await _get(sm, a.id)).continuation_pending

    await Cleaner(sm).run(CleanerOptions(frozen_continuation_age=NOW_IS_LATER))

    assert (await _get(sm, a.id)).status == TaskStatus.COMPLETED
    assert await _status(sm, dag_run_id) == DagRunStatus.RUNNING  # B is still queued
