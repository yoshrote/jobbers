"""
Cancelling a DAG run, on Redis and SQL: it stops what starts next, not what already finished.

- A task that completes while its run is being cancelled stays ``COMPLETED`` and runs its
  post-processing in full (its joins, its arm's close); what it spawns is recorded
  ``CANCELLED``. A cancel never interrupts post-processing.
- Every write that puts work back into a run (a retry, a scheduled retry, a ``RESUBMIT``
  shutdown, the scheduler's dispatch) reads the run's cancel flag under its own guard, so
  a cancel that listed the task first still stops it. A resume lifts the cancel first.
- ``spawn`` reads the flag under its guard too, and the cancel marks the run before it
  lists its tasks, so a task spawned at any point around a cancel is either listed or
  recorded ``CANCELLED``.
- The mark is written only for a run that exists, in the same step as the check.
- A fan-out's collector saved at dispatch is not a task of the run until it is
  submitted, so a cancelled run with a dispatched fan-out still settles to ``cancelled``.
"""

from __future__ import annotations

import asyncio
import datetime as dt
from typing import Any

import pytest
from ulid import ULID

from jobbers.context import get_current_task
from jobbers.models.dag import DAGNode, DagRunStatus
from jobbers.models.task import Task, TaskStatus
from jobbers.registry import register_task
from jobbers.task_processor import TaskProcessor
from jobbers.utils.mermaid_dag import parse_mermaid_dag
from tests._dag_harness import (
    CALLS,
    CANCEL_DURING,
    FANOUT,
    ONE,
    RESULTS,
    SPAWN,
    _get,
    _named,
    _probe,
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


async def _run_submitted(sm, dag_run_id: ULID) -> None:
    """Process every task of the run stored SUBMITTED, as workers would, until none is left."""
    while True:
        detail = await sm.task_state.get_dag_run(dag_run_id)
        assert detail is not None
        queued = [
            t
            for t in await sm.task_state.get_tasks_bulk(detail.task_ids)
            if t and t.status == TaskStatus.SUBMITTED
        ]
        if not queued:
            return
        for task in queued:
            await TaskProcessor(sm).process(task)


async def _started_in_a_run(sm) -> Task:
    """Return a DAG task a worker has claimed and is running."""
    await sm.submit_dag(DAGNode("probe"), name="t")
    popped = await sm.get_next_task(["default"])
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


# ── a task that completes during the cancel stays COMPLETED ───────────────────────────


@pytest.mark.asyncio
async def test_a_task_completing_as_its_run_is_cancelled_stays_completed_and_its_successor_waits(sm):
    """
    The cancel lands while A runs; A finishes anyway.

    A is COMPLETED (the cancel did not win that race), and B, which A would have started,
    is recorded CANCELLED rather than queued. Before the fix B was silently never created,
    so the run had nothing a resume could see. A resume now runs B, and A is not run again.
    """
    CANCEL_DURING.add("first")
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ONE), name="t")
    assert (await _run(sm, a.id)).status == TaskStatus.COMPLETED

    (b,) = await _named(sm, dag_run_id, "second")
    assert b.status == TaskStatus.CANCELLED
    assert (await sm.can_resume_dag_run(dag_run_id)).resumable

    assert (await sm.resume_dag_run(dag_run_id)).resumed_task_ids == [b.id]
    await _run_submitted(sm, dag_run_id)
    run = await sm.get_dag_run(dag_run_id)
    assert run is not None
    assert run.status == DagRunStatus.COMPLETE
    assert CALLS == {"first": 1, "second": 1}


@pytest.mark.asyncio
async def test_an_arm_completing_as_its_run_is_cancelled_still_closes_its_arm(sm):
    """
    The run is cancelled while arm L1 runs; L1 finishes, L2 is cancelled.

    L1 must still close its arm. Before the fix it skipped the close, so after a resume ran
    L2 the fan-out never finished and the collector was never submitted.
    """
    RESULTS["split"] = {"items": [{"i": 0}, {"i": 1}]}
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(FANOUT), name="t")
    await _run(sm, a.id)
    first_leaf, second_leaf = await _named(sm, dag_run_id, "leaf")
    CANCEL_DURING.add("leaf")
    assert (await _run(sm, first_leaf.id)).status == TaskStatus.COMPLETED
    assert (await _get(sm, second_leaf.id)).status == TaskStatus.CANCELLED

    assert (await sm.resume_dag_run(dag_run_id)).resumed_task_ids == [second_leaf.id]
    await _run_submitted(sm, dag_run_id)
    (collector,) = await _named(sm, dag_run_id, "collect")
    assert collector.status == TaskStatus.COMPLETED
    assert set(collector.parent_ids) == {first_leaf.id, second_leaf.id}
    run = await sm.get_dag_run(dag_run_id)
    assert run is not None
    assert run.status == DagRunStatus.COMPLETE


@pytest.mark.asyncio
async def test_the_last_arm_completing_as_its_run_is_cancelled_leaves_its_collector_cancelled(sm):
    """When the arm that completes during the cancel is the last one, its collector is recorded CANCELLED."""
    RESULTS["split"] = {"items": [{"i": 0}, {"i": 1}]}
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(FANOUT), name="t")
    await _run(sm, a.id)
    first_leaf, second_leaf = await _named(sm, dag_run_id, "leaf")
    assert (await _run(sm, first_leaf.id)).status == TaskStatus.COMPLETED
    CANCEL_DURING.add("leaf")
    assert (await _run(sm, second_leaf.id)).status == TaskStatus.COMPLETED

    (collector,) = await _named(sm, dag_run_id, "collect")
    assert collector.status == TaskStatus.CANCELLED
    assert (await sm.resume_dag_run(dag_run_id)).resumed_task_ids == [collector.id]
    await _run_submitted(sm, dag_run_id)
    assert (await _get(sm, collector.id)).status == TaskStatus.COMPLETED
    run = await sm.get_dag_run(dag_run_id)
    assert run is not None
    assert run.status == DagRunStatus.COMPLETE
    assert CALLS["leaf"] == 2


@pytest.mark.asyncio
async def test_a_fanout_dispatched_as_its_run_is_cancelled_records_its_arms_cancelled(sm):
    RESULTS["split"] = {"items": [{"i": 0}, {"i": 1}]}
    CANCEL_DURING.add("split")
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(FANOUT), name="t")
    assert (await _run(sm, a.id)).status == TaskStatus.COMPLETED

    leaves = await _named(sm, dag_run_id, "leaf")
    assert [t.status for t in leaves] == [TaskStatus.CANCELLED, TaskStatus.CANCELLED]
    assert sorted((await sm.resume_dag_run(dag_run_id)).resumed_task_ids) == sorted(t.id for t in leaves)
    await _run_submitted(sm, dag_run_id)
    run = await sm.get_dag_run(dag_run_id)
    assert run is not None
    assert run.status == DagRunStatus.COMPLETE
    assert CALLS == {"split": 1, "leaf": 2, "collect": 1}


@pytest.mark.asyncio
async def test_a_dag_cancel_leaves_a_collector_that_is_not_due_alone(sm):
    """
    A collector saved at dispatch is not queued, so the cancel has nothing to stop.

    Marking it CANCELLED makes it stuck, and a resume then queues it at once, beside the
    arms it should wait for. Redis does not list the pre-saved collector in the run, so
    only SQL had the problem.
    """
    RESULTS["split"] = {"items": [{"i": 0}, {"i": 1}]}
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(FANOUT), name="t")
    await _run(sm, a.id)
    await sm.request_dag_cancellation(dag_run_id)

    detail = await sm.task_state.get_dag_run(dag_run_id)
    assert detail is not None
    stored = {t.name: t.status for t in await sm.task_state.get_tasks_bulk(detail.task_ids) if t}
    assert stored.get("collect", TaskStatus.UNSUBMITTED) == TaskStatus.UNSUBMITTED
    resumed = (await sm.resume_dag_run(dag_run_id)).resumed_task_ids
    leaves = await _named(sm, dag_run_id, "leaf")
    assert sorted(resumed) == sorted(t.id for t in leaves)


# ── a cancel does not interrupt post-processing ───────────────────────────────────────


@pytest.mark.asyncio
async def test_a_dag_cancel_does_not_interrupt_a_completed_tasks_post_processing(sm, monkeypatch):
    """The task stays COMPLETED and closed, and the successor it spawns is cancelled."""
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ONE), name="t")
    original = sm.submit_in_scope

    async def _cancel_first(*args: Any, **kwargs: Any) -> Any:
        # The cancel lands while A's post-processing runs. Another task of the run is
        # STARTED somewhere, so the cancel is broadcast to every worker holding the run.
        await sm.request_dag_cancellation(dag_run_id)
        sm.cancels.signal_cancel_dag(dag_run_id)
        await asyncio.sleep(0.05)
        return await original(*args, **kwargs)

    monkeypatch.setattr(sm, "submit_in_scope", _cancel_first)
    await TaskProcessor(sm).run(await _get(sm, a.id))

    stored = await _get(sm, a.id)
    assert stored.status == TaskStatus.COMPLETED
    assert stored.continuation_pending is False  # closed out of its run
    (b,) = await _named(sm, dag_run_id, "second")
    assert b.status == TaskStatus.CANCELLED  # spawned into a cancelling run
    detail = await sm.get_dag_run(dag_run_id)
    assert detail is not None
    assert detail.status == DagRunStatus.CANCELLED


# ── a run's tasks are the tasks registered in it ──────────────────────────────────────


@pytest.mark.asyncio
async def test_a_cancelled_run_with_a_dispatched_fanout_settles_to_cancelled(sm):
    """The fan-out's pre-saved collector is not a task of the run until it is submitted."""
    dag_run_id, (s,) = await sm.submit_dag(*parse_mermaid_dag(SPAWN), name="t")
    await _run(sm, s.id)  # dispatches two arms, still queued; the collector waits

    await sm.request_dag_cancellation(dag_run_id)

    detail = await sm.get_dag_run(dag_run_id)
    assert detail is not None
    assert detail.status == DagRunStatus.CANCELLED


# ── a task spawned around the cancel is listed or cancelled ───────────────────────────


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


# ── the cancel mark is written only for a run that exists ─────────────────────────────


@pytest.mark.asyncio
async def test_cancelling_a_missing_run_writes_no_flag(sm):
    """Marking comes before listing now, but only for a run that exists."""
    missing = ULID()

    assert await sm.request_dag_cancellation(missing) is None
    assert await sm.task_state.is_dag_run_cancelling(missing) is False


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


# ── no work goes back into a cancelling run ───────────────────────────────────────────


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


# ── a user cancel that loses the race to the task's own outcome ─────────────────────

LATE = 'flowchart TD\n    A["late"] --> B["second"]\n'


def _register_late(sm) -> None:
    """Register ``late``, whose cancel is signalled in the same step as it returns: too late to stop it."""

    @register_task(name="late", version=0)
    async def late(**kwargs: Any) -> dict[str, Any]:
        sm.cancels.signal_cancel(get_current_task().id)
        return {}  # no await after the signal: the monitor first runs with the task shielded


@pytest.mark.asyncio
async def test_a_user_cancel_losing_to_the_tasks_completion_cancels_its_run(sm):
    """
    The task stays COMPLETED and finishes its post-processing; its run is cancelled instead.

    Before, a losing cancel marked the attempt's outcome lost (so post-processing was
    skipped, leaving the task pending in its run) and cancelled the task partway through
    it; its write also shared the task object the attempt was saving COMPLETED.
    """
    _register_late(sm)
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(LATE), name="t")

    await TaskProcessor(sm).run(await _get(sm, a.id))

    stored = await _get(sm, a.id)
    assert stored.status == TaskStatus.COMPLETED
    assert stored.continuation_pending is False  # post-processing finished and closed it
    (b,) = await _named(sm, dag_run_id, "second")
    assert b.status == TaskStatus.CANCELLED  # nothing further in the run starts
    assert CALLS.get("second", 0) == 0
    detail = await sm.get_dag_run(dag_run_id)
    assert detail is not None
    assert detail.status == DagRunStatus.CANCELLED


@pytest.mark.asyncio
async def test_a_user_cancel_in_the_functions_last_await_stops_it(sm):
    """
    A cancel the monitor sees while the function is still awaiting stops the task, however late in it.

    The monitor stops the attempt in the same step it checks the shield, and the attempt
    writes the cancel itself, so the task's own outcome can no longer win that race.
    """

    @register_task(name="late", version=0)
    async def late(**kwargs: Any) -> dict[str, Any]:
        sm.cancels.signal_cancel(get_current_task().id)
        await asyncio.sleep(0)  # the monitor runs here, with the function not yet returned
        return {}  # pragma: no cover

    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(LATE), name="t")
    await TaskProcessor(sm).run(await _get(sm, a.id))

    assert (await _get(sm, a.id)).status == TaskStatus.CANCELLED
    assert await _named(sm, dag_run_id, "second") == []
    assert not await sm.is_dag_run_cancelling(dag_run_id)


@pytest.mark.asyncio
async def test_a_user_cancel_during_post_processing_cancels_the_run(sm, monkeypatch):
    """A cancel that reaches the worker after the function returned (shielded) cancels the run too."""
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ONE), name="t")
    original = sm.submit_in_scope

    async def _cancel_first(*args: Any, **kwargs: Any) -> Any:
        sm.cancels.signal_cancel(a.id)  # the task's own cancel, broadcast while it post-processes
        for _ in range(100):
            if await sm.is_dag_run_cancelling(dag_run_id):
                break
            await asyncio.sleep(0.01)
        return await original(*args, **kwargs)

    monkeypatch.setattr(sm, "submit_in_scope", _cancel_first)
    await TaskProcessor(sm).run(await _get(sm, a.id))

    stored = await _get(sm, a.id)
    assert stored.status == TaskStatus.COMPLETED
    assert stored.continuation_pending is False
    (b,) = await _named(sm, dag_run_id, "second")
    assert b.status == TaskStatus.CANCELLED


@pytest.mark.asyncio
async def test_a_user_cancel_losing_the_race_outside_a_dag_is_ignored(sm, monkeypatch):
    """A standalone task that completed first stays COMPLETED, and nothing else is cancelled."""
    _register_late(sm)
    task = Task(id=ULID(), name="late", version=0, queue="default")
    await sm.submit_task(task)
    processor = TaskProcessor(sm)

    async def _no_run_cancel(dag_run_id: ULID) -> None:
        raise AssertionError("a task outside a DAG has no run to cancel")

    monkeypatch.setattr(sm, "request_dag_cancellation", _no_run_cancel)
    await processor.run(await _get(sm, task.id))

    assert (await _get(sm, task.id)).status == TaskStatus.COMPLETED


@pytest.mark.asyncio
async def test_a_user_cancel_that_wins_cancels_only_its_task(sm):
    """Unchanged: a cancel saved while the function runs stops that task, and the run is not cancelled."""

    @register_task(name="late", version=0)
    async def late(**kwargs: Any) -> dict[str, Any]:
        sm.cancels.signal_cancel(get_current_task().id)
        await asyncio.sleep(10)  # still running when the cancel is written
        return {}  # pragma: no cover

    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(LATE), name="t")
    await TaskProcessor(sm).run(await _get(sm, a.id))

    assert (await _get(sm, a.id)).status == TaskStatus.CANCELLED
    assert await _named(sm, dag_run_id, "second") == []
    assert not await sm.is_dag_run_cancelling(dag_run_id)
