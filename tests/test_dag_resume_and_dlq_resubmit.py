"""
Retrying stuck DAG tasks, by a resume or a DLQ resubmit, on Redis and SQL.

Both go through one retry path: a compare-and-set from the stuck status the retry read,
with the requeue and the DLQ removal in the same transaction. So two retries racing on
one task (a double resume, a resume beside a DLQ resubmit) requeue it once, a fixed task
lets its run complete, and a DLQ entry is kept or resubmitted by what its stored record
says.
"""

from __future__ import annotations

import datetime as dt

import pytest
from ulid import ULID

from jobbers.adapters.redis import (
    RedisDeadQueue,
)
from jobbers.models.dag import DagRunStatus
from jobbers.models.task import Task, TaskStatus
from jobbers.utils.mermaid_dag import parse_mermaid_dag
from tests._dag_harness import (
    FAIL_FIRST,
    FIRST_CALL,
    ONE,
    SIMPLE_ROUTER,
    _by_name,
    _get,
    _halt_then_resume,
    _resume_and_finish,
    _run,
    _status,
    registered_tasks,
    state_manager,
)


@pytest.fixture(autouse=True)
def _registry():
    yield from registered_tasks()


@pytest.fixture(params=["redis", "sql"])
def sm(request, monkeypatch):
    return state_manager(request, monkeypatch)


async def _failed_dag_task(sm) -> tuple[ULID, Task]:
    FAIL_FIRST.add("first")
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ONE), name="t")
    assert (await _run(sm, a.id)).status == TaskStatus.FAILED
    return dag_run_id, await _get(sm, a.id)


def _needs_a_dlq_that_keeps_copies(sm) -> None:
    """Skip on the plain-Redis DLQ, which indexes task ids and reads the records: no entry outlives its record."""
    if isinstance(sm.dead_queue, RedisDeadQueue):
        pytest.skip("RedisDeadQueue stores references, so a DLQ entry cannot outlive its task record")


# ── a resume or a DLQ resubmit retries a stuck task once ──────────────────────────────


@pytest.mark.asyncio
async def test_a_second_resume_racing_the_first_does_not_requeue_a_claimed_task(sm):
    """
    Both resumes read the task FAILED; the first requeues it and a worker claims it.

    The second must then find it no longer FAILED and leave it alone. Before the fix it
    saved SUBMITTED over the worker's STARTED and queued it again, so a second worker's
    claim succeeded and the function ran twice.
    """
    dag_run_id, stale = await _failed_dag_task(sm)
    assert (await sm.resume_dag_run(dag_run_id)).resumed_task_ids == [stale.id]
    claimed = await _get(sm, stale.id)
    claimed.set_status(TaskStatus.STARTED)
    assert await sm.claim_task(claimed)

    retried = await sm._retry_stuck_dag_tasks(dag_run_id, [stale], note="second resume")

    assert retried == []
    assert (await _get(sm, stale.id)).status == TaskStatus.STARTED


@pytest.mark.asyncio
async def test_a_dlq_resubmit_racing_a_resume_does_not_requeue_a_claimed_task(sm):
    dag_run_id, stale = await _failed_dag_task(sm)
    entries = await sm.dead_queue.get_by_ids([str(stale.id)])
    assert entries
    assert (await sm.resume_dag_run(dag_run_id)).resumed_task_ids == [stale.id]
    claimed = await _get(sm, stale.id)
    claimed.set_status(TaskStatus.STARTED)
    assert await sm.claim_task(claimed)

    # The resubmit read the stored task before the resume wrote: it saw it FAILED.
    retried = await sm._retry_stuck_dag_tasks(
        dag_run_id, [stale], note="resubmitted from the dead letter queue"
    )

    assert retried == []
    assert (await _get(sm, stale.id)).status == TaskStatus.STARTED


@pytest.mark.asyncio
async def test_a_dag_run_completes_after_its_failed_task_is_resumed(sm):
    """The compare-and-set retry path still finishes a run."""
    dag_run_id, failed = await _failed_dag_task(sm)
    assert (await sm.resume_dag_run(dag_run_id)).resumed_task_ids == [failed.id]
    assert (await _run(sm, failed.id)).status == TaskStatus.COMPLETED
    detail = await sm.task_state.get_dag_run(dag_run_id)
    assert detail is not None
    for task in await sm.task_state.get_tasks_bulk(detail.task_ids):
        if task is not None and task.name == "second":
            await _run(sm, task.id)
    run = await sm.get_dag_run(dag_run_id)
    assert run is not None
    assert run.status == DagRunStatus.COMPLETE


@pytest.mark.asyncio
async def test_a_dag_task_fixed_through_the_dlq_lets_its_run_complete(sm):
    FIRST_CALL["first"] = "fail"
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ONE), name="t")
    assert (await _run(sm, a.id)).status == TaskStatus.FAILED

    await sm.resubmit_dead_tasks(await sm.dead_queue.get_by_ids([str(a.id)]))
    assert (await _run(sm, a.id)).status == TaskStatus.COMPLETED
    (b,) = (await _by_name(sm, dag_run_id))["second"]
    await _run(sm, b.id)

    assert await _status(sm, dag_run_id) == DagRunStatus.COMPLETE


@pytest.mark.asyncio
async def test_a_dlq_resubmit_after_a_resume_does_not_run_the_task_again(sm):
    FIRST_CALL["first"] = "fail"
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ONE), name="t")
    await _run(sm, a.id)
    assert await _resume_and_finish(sm, dag_run_id, a.id) == DagRunStatus.COMPLETE

    stale = await sm.dead_queue.get_by_ids([str(a.id)])
    if stale:
        try:
            await sm.resubmit_dead_tasks(stale)
        except Exception:  # refusing is one acceptable fix
            pass

    assert (await _get(sm, a.id)).status == TaskStatus.COMPLETED, "the completed task was queued to run again"


@pytest.mark.asyncio
async def test_a_resumed_placeholder_leaves_the_dlq(sm):
    _, placeholder_id = await _halt_then_resume(sm, SIMPLE_ROUTER, "route_it", "fast")
    assert (await _run(sm, placeholder_id)).status == TaskStatus.COMPLETED

    assert await sm.dead_queue.get_by_ids([str(placeholder_id)]) == []


# ── a DLQ entry is decided by its stored record ───────────────────────────────────────


@pytest.mark.asyncio
async def test_a_dlq_entry_for_a_dag_task_whose_run_is_gone_is_kept(sm):
    _needs_a_dlq_that_keeps_copies(sm)
    _dag_run_id, failed = await _failed_dag_task(sm)
    await sm.task_state.delete_tasks_if(
        [failed.id], lambda t: True
    )  # the run aged out under a shorter --completed-task-age

    entries = await sm.dead_queue.get_by_ids([str(failed.id)])
    assert entries
    assert await sm.resubmit_dead_tasks(entries) == []
    assert await sm.dead_queue.get_by_ids([str(failed.id)]), "the only record of the failure was deleted"


@pytest.mark.asyncio
async def test_a_standalone_dlq_entry_whose_record_is_gone_is_still_resubmitted(sm):
    _needs_a_dlq_that_keeps_copies(sm)
    task = Task(id=ULID(), name="first", queue="default", status=TaskStatus.FAILED)
    task.submitted_at = dt.datetime.now(dt.UTC)
    await sm.dead_queue.add_to_dlq(task, dt.datetime.now(dt.UTC))

    resubmitted = await sm.resubmit_dead_tasks(await sm.dead_queue.get_by_ids([str(task.id)]))

    assert [t.id for t in resubmitted] == [task.id]
    assert (await _get(sm, task.id)).status == TaskStatus.SUBMITTED
    assert not await sm.dead_queue.get_by_ids([str(task.id)])


@pytest.mark.asyncio
async def test_a_resubmit_landing_after_the_terminal_sweeps_read_keeps_the_task(sm, monkeypatch):
    """
    The terminal-task sweep judges each task again under its guard: one requeued after its read is kept.

    Before, the Redis sweep read each old task and deleted it in a separate MULTI with no
    WATCH, so a DLQ resubmit landing in between lost the record while its queue entry
    stayed, and a worker popped an id with nothing behind it. (SQL's sweep is a single
    conditional DELETE, so it is the control here.)
    """
    FIRST_CALL["first"] = "fail"
    task = Task(id=ULID(), name="first", version=0, queue="default")
    await sm.submit_task(task)
    assert (await _run(sm, task.id)).status == TaskStatus.FAILED
    later = dt.datetime.now(dt.UTC) + dt.timedelta(days=1)
    resubmitted: list[Task] = []

    async def _resubmit() -> None:
        resubmitted.extend(await sm.resubmit_dead_tasks(await sm.dead_queue.get_by_ids([str(task.id)])))

    if hasattr(sm.task_state, "_fetch_task_data_bulk"):
        real = sm.task_state._fetch_task_data_bulk

        fired: list[bool] = []

        async def _resubmit_after_the_read(task_ids: list[ULID]) -> list[object]:
            read = await real(task_ids)
            if not fired:  # the first read is the sweep's; the resubmit's own reads pass through
                fired.append(True)
                await _resubmit()
            return read

        monkeypatch.setattr(sm.task_state, "_fetch_task_data_bulk", _resubmit_after_the_read)
    else:
        await _resubmit()

    await sm.task_state.clean_terminal_tasks(later, dt.timedelta(hours=1))

    assert [t.id for t in resubmitted] == [task.id]
    assert (await _get(sm, task.id)).status == TaskStatus.SUBMITTED
    popped = await sm.task_submit.get_next_task(["default"])
    assert popped is not None
    assert popped.id == task.id
