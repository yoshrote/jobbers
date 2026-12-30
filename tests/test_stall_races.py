"""
The Cleaner's stall against a worker's late write, on Redis and SQL.

When the Cleaner marks a running task ``STALLED`` first, the worker's own outcome (a
success, failure, cancel, retry or redo) loses its compare-and-set: it is not recorded,
not counted against the run again, and does no follow-on work. The stall itself is
guarded on the heartbeat the Cleaner judged stale, so a worker that beats in between
keeps its task.
"""

from __future__ import annotations

import datetime as dt
from typing import TYPE_CHECKING, Any

import pytest
from ulid import ULID

from jobbers.cleaner import Cleaner
from jobbers.models.dag import DagRunStatus
from jobbers.models.task import Task, TaskStatus
from jobbers.state_manager import StateManager
from jobbers.task_processor import TaskProcessor
from jobbers.utils.mermaid_dag import parse_mermaid_dag
from tests._dag_harness import (
    CALLS,
    FIRST_CALL,
    HEARTBEAT,
    ONE,
    _claim,
    _cleaner_stalls,
    _get,
    _pop,
    _resume_and_finish,
    _run,
    registered_tasks,
    state_manager,
)

if TYPE_CHECKING:
    from jobbers.state_manager import StateManager


@pytest.fixture(autouse=True)
def _registry():
    yield from registered_tasks()


@pytest.fixture(params=["redis", "sql"])
def sm(request, monkeypatch):
    return state_manager(request, monkeypatch)


async def _start_with_a_stale_heartbeat(sm: StateManager) -> None:
    """Claim the queued task, then age its heartbeat past its interval."""
    started = await _claim(sm, await _pop(sm))
    started.heartbeat_at = dt.datetime.now(dt.UTC) - dt.timedelta(seconds=1)
    await sm.task_state.update_task_heartbeat(started)


# ── a worker outcome that loses to the Cleaner's STALLED is not recorded ──────────────


@pytest.mark.asyncio
async def test_a_failure_after_the_cleaner_stalled_the_task_is_not_counted_twice(sm):
    FIRST_CALL["first"] = "stall_then_raise"
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ONE), name="t")

    assert (await _run(sm, a.id)).status == TaskStatus.STALLED  # the Cleaner's verdict stands

    assert await _resume_and_finish(sm, dag_run_id, a.id) == DagRunStatus.COMPLETE


@pytest.mark.asyncio
async def test_a_cancel_after_the_cleaner_stalled_the_task_is_not_counted_twice(sm):
    FIRST_CALL["first"] = "stall_then_cancel"
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ONE), name="t")

    await TaskProcessor(sm).run(await _get(sm, a.id))
    assert (await _get(sm, a.id)).status == TaskStatus.STALLED

    assert await _resume_and_finish(sm, dag_run_id, a.id) == DagRunStatus.COMPLETE


@pytest.mark.asyncio
async def test_a_retry_after_the_cleaner_stalled_the_task_does_not_overwrite_stalled(sm):
    FIRST_CALL["retrying"] = "stall_then_expected"
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag('flowchart TD\n    A["retrying"]\n'), name="t")

    assert (await _run(sm, a.id)).status == TaskStatus.STALLED


# ── a redo that loses to the Cleaner's STALLED is not recorded ────────────────────────


@pytest.mark.asyncio
async def test_a_redo_failing_after_the_cleaner_stalled_it_is_not_counted_twice(sm):
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ONE), name="t")
    real = sm.submit_in_scope
    calls = {"n": 0}

    async def _flaky(tasks: list[Task], *args: Any, **kwargs: Any) -> Any:
        calls["n"] += 1
        if calls["n"] == 1:
            raise ConnectionError("store unavailable")  # first attempt: CONTINUATION_FAILED
        if calls["n"] == 2:
            await _cleaner_stalls(sm, a.id)  # the redo runs past its heartbeat interval...
            raise ConnectionError("store unavailable")  # ...and then fails too
        return await real(tasks, *args, **kwargs)

    sm.submit_in_scope = _flaky
    try:
        assert (await _run(sm, a.id)).status == TaskStatus.CONTINUATION_FAILED
        assert (await sm.resume_dag_run(dag_run_id)).resumed_task_ids == [a.id]
        assert (await _run(sm, a.id)).status == TaskStatus.STALLED
    finally:
        del sm.submit_in_scope

    assert await _resume_and_finish(sm, dag_run_id, a.id) == DagRunStatus.COMPLETE
    assert CALLS["first"] == 1


# ── a cron root task the Cleaner stalled keeps STALLED ────────────────────────────────


@pytest.mark.asyncio
async def test_a_cron_task_finishing_after_the_cleaner_stalled_it_is_discarded(sm):
    cron_id = ULID()
    task = Task(id=ULID(), name="first", queue="default", status=TaskStatus.STARTED, cron_id=cron_id)
    await sm.task_state.save_task(task)
    stalled = task.model_copy(deep=True)
    stalled.set_status(TaskStatus.STALLED)
    assert await Cleaner(sm)._mark_task_stale(stalled, needs_dlq=False, now=dt.datetime.now(dt.UTC))

    kept = await TaskProcessor(sm).handle_success(task)

    assert kept is False
    assert (await _get(sm, task.id)).status == TaskStatus.STALLED


# ── the stall is guarded on the heartbeat it judged stale ─────────────────────────────


@pytest.mark.asyncio
async def test_a_heartbeat_between_the_cleaners_read_and_write_keeps_the_task(sm, monkeypatch):
    """The stall write is guarded on the heartbeat the Cleaner judged stale."""
    task = Task(id=ULID(), name="first", version=0, queue="default", max_heartbeat_interval=HEARTBEAT)
    await sm.submit_task(task)
    await _start_with_a_stale_heartbeat(sm)

    cleaner = Cleaner(sm)
    original = cleaner._mark_task_stale

    async def _beat_first(stale: Task, needs_dlq: bool, now: dt.datetime) -> bool:
        live = await _get(sm, stale.id)
        live.heartbeat_at = dt.datetime.now(dt.UTC)
        live.heartbeat_at = dt.datetime.now(dt.UTC)
        await sm.task_state.update_task_heartbeat(live)  # the worker heartbeats after the Cleaner's read
        return await original(stale, needs_dlq, now)

    monkeypatch.setattr(cleaner, "_mark_task_stale", _beat_first)

    marked = await cleaner._mark_stalled_tasks(
        {"default"}, dt.timedelta(milliseconds=100), dt.datetime.now(dt.UTC)
    )

    assert marked == 0
    assert (await _get(sm, task.id)).status == TaskStatus.STARTED


@pytest.mark.asyncio
async def test_a_stale_heartbeat_is_still_marked_stalled(sm):
    """The guard does not stop the stall check: an unchanged stale heartbeat is marked."""
    task = Task(id=ULID(), name="first", version=0, queue="default", max_heartbeat_interval=HEARTBEAT)
    await sm.submit_task(task)
    await _start_with_a_stale_heartbeat(sm)

    marked = await Cleaner(sm)._mark_stalled_tasks(
        {"default"}, dt.timedelta(milliseconds=100), dt.datetime.now(dt.UTC)
    )

    assert marked == 1
    assert (await _get(sm, task.id)).status == TaskStatus.STALLED
