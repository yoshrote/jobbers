"""
The Cleaner's DAG run sweep, on Redis and SQL.

Aging out a run deletes every member task's record, a fan-out's unreleased collector
included, and the developer in-progress sweep also removes the scheduler entries of the
tasks it deletes.
"""

from __future__ import annotations

import datetime as dt
from typing import Any

import pytest

from jobbers.adapters.sql.task_state import SQLTaskState
from jobbers.cleaner import Cleaner, CleanerOptions
from jobbers.models.task import TaskStatus
from jobbers.registry import register_task
from jobbers.utils.mermaid_dag import parse_mermaid_dag
from tests._dag_harness import (
    FANOUT,
    FIRST_CALL,
    ONE,
    RESULTS,
    _by_name,
    _get,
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


async def _raise_value_error(**kwargs: Any) -> None:
    raise ValueError("try again later")


@pytest.mark.asyncio
async def test_aging_out_a_run_deletes_its_unreleased_collector(sm):
    RESULTS["split"] = {"items": [{"i": 0}]}
    FIRST_CALL["leaf"] = "fail"
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(FANOUT), name="t")
    await _run(sm, a.id)
    (leaf,) = (await _by_name(sm, dag_run_id))["leaf"]
    assert (await _run(sm, leaf.id)).status == TaskStatus.FAILED
    collector_id = (await _get(sm, a.id)).dag_callbacks[0].collector.id  # type: ignore[union-attr]
    assert (await _get(sm, collector_id)).status == TaskStatus.UNSUBMITTED

    # Never resumed: the run ages out.
    await sm.task_state.clean_dag_runs(dt.datetime.now(dt.UTC) + dt.timedelta(days=1), dt.timedelta(hours=1))

    assert await sm.task_state.get_dag_run(dag_run_id) is None
    assert await sm.task_state.get_task(leaf.id) is None
    assert await sm.task_state.get_task(collector_id) is None, "the collector's record leaked"


@pytest.mark.asyncio
async def test_the_in_progress_sweep_removes_a_deleted_scheduled_tasks_scheduler_entry(sm):
    register_task(
        name="delayed_retry",
        version=0,
        max_retries=2,
        retry_delay=3600,
        expected_exceptions=(ValueError,),
    )(_raise_value_error)
    diagram = 'flowchart TD\n    A["delayed_retry"] --> B["second"]\n'
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(diagram), name="t")
    assert (await _run(sm, a.id)).status == TaskStatus.SCHEDULED
    assert "default" in await sm.task_scheduler.scheduled_queues()

    await Cleaner(sm).run(
        CleanerOptions(completed_task_age=dt.timedelta(microseconds=1), sweep_in_progress_dag_runs=True)
    )

    assert await sm.task_state.get_dag_run(dag_run_id) is None
    assert await sm.task_state.get_task(a.id) is None
    assert "default" not in await sm.task_scheduler.scheduled_queues(), (
        "the scheduler entry outlived its task"
    )


@pytest.mark.asyncio
async def test_a_resume_landing_after_the_sweeps_read_keeps_the_run(sm, monkeypatch):
    """
    The sweep decides again under its guard: a run resumed after it was judged stale is kept.

    Before, the Redis sweep deleted from a read taken outside any WATCH, and the SQL one
    read statuses without locking them, so the resume's requeued tasks were deleted with
    the run while the resume reported them resumed.
    """
    FIRST_CALL["first"] = "fail"
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ONE), name="t")
    assert (await _run(sm, a.id)).status == TaskStatus.FAILED
    later = dt.datetime.now(dt.UTC) + dt.timedelta(days=1)
    resumed: list[Any] = []

    if isinstance(sm.task_state, SQLTaskState):
        # One transaction reads and deletes; the resume is serialised before it here,
        # and the row locks (test_sql_lock_order) keep Postgres from interleaving them.
        resumed.extend((await sm.resume_dag_run(dag_run_id)).resumed_task_ids)
    else:
        real = sm.task_state.read_many_for_watch

        async def _resume_after_the_read(pipe: Any, task_ids: Any) -> Any:
            read = await real(pipe, task_ids)
            if not resumed:
                resumed.extend((await sm.resume_dag_run(dag_run_id)).resumed_task_ids)
            return read

        monkeypatch.setattr(sm.task_state, "read_many_for_watch", _resume_after_the_read)

    await sm.task_state.clean_dag_runs(later, dt.timedelta(hours=1))

    assert resumed == [a.id]
    assert await sm.task_state.get_dag_run(dag_run_id) is not None
    assert (await _get(sm, a.id)).status == TaskStatus.SUBMITTED
    popped = await sm.task_submit.get_next_task(["default"])
    assert popped is not None
    assert popped.id == a.id
