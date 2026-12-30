"""
Reproductions of the second code review's findings (R1-R8), as regression tests.

Each drives the review's failure scenario against real backends (``state_manager_real_ta``:
RedisTaskState on the real Redis; ``state_manager_sql``: the SQL adapters over SQLite) and
asserts what should hold. See .claude/plans/state-transition-refactor.md for the fix each
one belongs to.
"""

from __future__ import annotations

import asyncio
import datetime as dt
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

import pytest
from ulid import ULID

from jobbers import db
from jobbers.cleaner import Cleaner, CleanerOptions
from jobbers.context import get_current_task
from jobbers.models.dag import DagRunStatus
from jobbers.models.task import Task, TaskStatus
from jobbers.models.task_config import DeadLetterPolicy
from jobbers.registry import register_task, reset_registry
from jobbers.task_processor import TaskProcessor
from jobbers.utils.mermaid_dag import parse_mermaid_dag

if TYPE_CHECKING:
    from collections.abc import Iterator

CALLS: dict[str, int] = {}
FAIL_FIRST: set[str] = set()
# Task names whose next call requests its own DAG run's cancellation, then finishes anyway.
CANCEL_DURING: set[str] = set()
RESULTS: dict[str, dict[str, Any]] = {}

ONE = 'flowchart TD\n    A["first"] --> B["second"]\n'


@pytest.fixture(autouse=True)
def _registry():
    reset_registry()
    CALLS.clear()
    FAIL_FIRST.clear()
    RESULTS.clear()
    CANCEL_DURING.clear()

    def _make(name: str):
        async def _task(**kwargs: Any) -> dict[str, Any]:
            CALLS[name] = CALLS.get(name, 0) + 1
            if name in FAIL_FIRST:
                FAIL_FIRST.discard(name)
                raise RuntimeError("boom")
            if name in CANCEL_DURING:
                CANCEL_DURING.discard(name)
                me = get_current_task()
                assert me.dag_run_id is not None
                await db.get_state_manager().request_dag_cancellation(me.dag_run_id)
            return dict(RESULTS.get(name, {}))

        return _task

    for name in ("first", "second", "split", "leaf", "mid", "collect"):
        register_task(name=name, version=0, dead_letter_policy=DeadLetterPolicy.SAVE)(_make(name))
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
    await TaskProcessor(sm).process(await _get(sm, task_id))
    return await _get(sm, task_id)


async def _failed_dag_task(sm) -> tuple[ULID, Task]:
    FAIL_FIRST.add("first")
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ONE), name="t")
    assert (await _run(sm, a.id)).status == TaskStatus.FAILED
    return dag_run_id, await _get(sm, a.id)


# ── R4: two retries racing on one stuck task requeue it once ─────────────────────────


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


# ── R5: a DAG task's DLQ entry is not deleted when its record is gone ────────────────


def _needs_a_dlq_that_keeps_copies(sm) -> None:
    """Skip on the plain-Redis DLQ, which indexes task ids and reads the records: no entry outlives its record."""
    from jobbers.adapters.redis import RedisDeadQueue

    if isinstance(sm.dead_queue, RedisDeadQueue):
        pytest.skip("RedisDeadQueue stores references, so a DLQ entry cannot outlive its task record")


@pytest.mark.asyncio
async def test_a_dlq_entry_for_a_dag_task_whose_run_is_gone_is_kept(sm):
    _needs_a_dlq_that_keeps_copies(sm)
    _dag_run_id, failed = await _failed_dag_task(sm)
    await sm.task_state.delete_task(failed)  # the run aged out under a shorter --completed-task-age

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


# ── R6: a cron root task the Cleaner stalled keeps STALLED ───────────────────────────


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


@pytest.mark.asyncio
async def test_a_dag_run_completes_after_its_failed_task_is_resumed(sm):
    """The compare-and-set retry path still finishes a run (regression guard for R4's fix)."""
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


# ── R1, R7: a continuation redo runs the same attempt lifecycle as a first attempt ─────


@contextmanager
def _fail_once(obj: Any, method: str, exc: BaseException) -> Iterator[None]:
    """Make the next call of *obj.method* raise *exc*; later calls go through."""
    real = getattr(obj, method)
    fired = False

    async def _once(*args: Any, **kwargs: Any) -> Any:
        nonlocal fired
        if not fired:
            fired = True
            raise exc
        return await real(*args, **kwargs)

    setattr(obj, method, _once)
    try:
        yield
    finally:
        delattr(obj, method)


async def _continuation_failed(sm) -> tuple[ULID, ULID]:
    """Run A --> B with A's successor submission failing: A ends CONTINUATION_FAILED; resume it."""
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ONE), name="t")
    with _fail_once(sm, "submit_in_scope", ConnectionError("store down")):
        assert (await _run(sm, a.id)).status == TaskStatus.CONTINUATION_FAILED
    assert (await sm.resume_dag_run(dag_run_id)).resumed_task_ids == [a.id]
    return dag_run_id, a.id


async def _names(sm, dag_run_id: ULID) -> list[str]:
    detail = await sm.task_state.get_dag_run(dag_run_id)
    assert detail is not None
    return sorted(
        t.name
        for t in await sm.task_state.get_tasks_bulk(detail.task_ids)
        if t is not None and t.status != TaskStatus.UNSUBMITTED
    )


@pytest.mark.asyncio
async def test_a_shutdown_during_a_redo_leaves_the_task_stuck_not_started(sm):
    """
    The worker is told to stop while redoing a continuation.

    Before the fix the redo had no shutdown handling: the task stayed STARTED and its
    heartbeat was removed, so the Cleaner never stalled it and the run could not be
    resumed. Now the task's on_shutdown policy applies (STOP: STALLED), and a resume
    redoes the continuation again without calling the function.
    """
    dag_run_id, a_id = await _continuation_failed(sm)
    with _fail_once(sm, "submit_in_scope", asyncio.CancelledError()), pytest.raises(asyncio.CancelledError):
        await _run(sm, a_id)

    stored = await _get(sm, a_id)
    assert stored.status == TaskStatus.STALLED
    assert stored.continuation_pending
    assert (await sm.can_resume_dag_run(dag_run_id)).resumable

    assert (await sm.resume_dag_run(dag_run_id)).resumed_task_ids == [a_id]
    assert (await _run(sm, a_id)).status == TaskStatus.COMPLETED
    assert CALLS["first"] == 1
    assert await _names(sm, dag_run_id) == ["first", "second"]


@pytest.mark.asyncio
async def test_a_shutdown_during_a_redo_without_the_task_code_fails_the_continuation(sm):
    dag_run_id, a_id = await _continuation_failed(sm)
    reset_registry()  # the task type was removed; a redo does not need it
    with _fail_once(sm, "submit_in_scope", asyncio.CancelledError()), pytest.raises(asyncio.CancelledError):
        await _run(sm, a_id)

    assert (await _get(sm, a_id)).status == TaskStatus.CONTINUATION_FAILED
    assert (await sm.can_resume_dag_run(dag_run_id)).resumable


@pytest.mark.asyncio
async def test_a_redo_counts_against_its_queues_concurrency(sm):
    _dag_run_id, a_id = await _continuation_failed(sm)
    seen: list[int] = []
    real = sm.submit_in_scope

    async def _watch(*args: Any, **kwargs: Any) -> Any:
        seen.append(sm.active_tasks_per_queue.get("default", 0))
        return await real(*args, **kwargs)

    sm.submit_in_scope = _watch
    try:
        assert (await _run(sm, a_id)).status == TaskStatus.COMPLETED
    finally:
        del sm.submit_in_scope
    assert seen == [1], "the redo ran without counting against max_concurrent"


NESTED = """
flowchart TD
    A["split"] ==> L["leaf"]
    L ==> X["mid"]
    X --o C1["second"]
    C1 --o C["collect"]
"""


async def _tasks_named(sm, dag_run_id: ULID, name: str) -> list[Task]:
    detail = await sm.task_state.get_dag_run(dag_run_id)
    assert detail is not None
    return [
        t for t in await sm.task_state.get_tasks_bulk(detail.task_ids) if t is not None and t.name == name
    ]


@pytest.mark.asyncio
async def test_a_stalled_redo_in_an_arm_keeps_the_registrant_mark_on_resume(sm):
    """
    An arm task whose continuation is pending keeps its scope mark across every resume.

    L dispatches a nested fan-out (which registers its collector in L's arm and marks L),
    then fails closing out of its arm: CONTINUATION_FAILED. Its redo is shut down before
    the close (STALLED, continuation still pending). A resume must keep L's mark: the redo
    skips the dispatch, which is done, so nothing marks L again, and an unmarked L would
    close as one of the outer arm's terminals, a second parent of the outer collector
    beside the nested fan-out's collector.
    """
    RESULTS["split"] = {"items": [{"i": 0}]}
    RESULTS["leaf"] = {"items": [{"j": 0}]}
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(NESTED), name="t")
    await _run(sm, a.id)
    (leaf,) = await _tasks_named(sm, dag_run_id, "leaf")

    with _fail_once(sm, "close_scope_task", ConnectionError("store down")):
        assert (await _run(sm, leaf.id)).status == TaskStatus.CONTINUATION_FAILED
    assert await sm.resume_dag_run(dag_run_id)
    with _fail_once(sm, "close_scope_task", asyncio.CancelledError()), pytest.raises(asyncio.CancelledError):
        await _run(sm, leaf.id)
    assert (await _get(sm, leaf.id)).status == TaskStatus.STALLED

    assert await sm.resume_dag_run(dag_run_id)
    assert (await _run(sm, leaf.id)).status == TaskStatus.COMPLETED
    (mid,) = await _tasks_named(sm, dag_run_id, "mid")
    await _run(sm, mid.id)
    (inner_collector,) = await _tasks_named(sm, dag_run_id, "second")
    await _run(sm, inner_collector.id)
    (collector,) = await _tasks_named(sm, dag_run_id, "collect")
    assert collector.status == TaskStatus.SUBMITTED
    assert collector.parent_ids == [inner_collector.id], "the leaf was counted as a terminal of its arm too"


# ── R8: the developer sweep removes the scheduler entries of the tasks it deletes ─────


@pytest.mark.asyncio
async def test_the_in_progress_sweep_removes_a_deleted_scheduled_tasks_scheduler_entry(sm):
    register_task(
        name="retrying",
        version=0,
        max_retries=2,
        retry_delay=3600,
        expected_exceptions=(ValueError,),
    )(_raise_value_error)
    diagram = 'flowchart TD\n    A["retrying"] --> B["second"]\n'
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


async def _raise_value_error(**kwargs: Any) -> None:
    raise ValueError("try again later")


# ── R2: a task that completes while its run is being cancelled stays COMPLETED ─────────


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

    (b,) = await _tasks_named(sm, dag_run_id, "second")
    assert b.status == TaskStatus.CANCELLED
    assert (await sm.can_resume_dag_run(dag_run_id)).resumable

    assert (await sm.resume_dag_run(dag_run_id)).resumed_task_ids == [b.id]
    await _run_submitted(sm, dag_run_id)
    run = await sm.get_dag_run(dag_run_id)
    assert run is not None
    assert run.status == DagRunStatus.COMPLETE
    assert CALLS == {"first": 1, "second": 1}


FANOUT = """
flowchart TD
    A["split"] ==> L["leaf"]
    L --o C["collect"]
"""


@pytest.mark.asyncio
async def test_an_arm_completing_as_its_run_is_cancelled_still_closes_its_arm(sm):
    """
    The review's scenario: the run is cancelled while arm L1 runs; L1 finishes, L2 is cancelled.

    L1 must still close its arm. Before the fix it skipped the close, so after a resume ran
    L2 the fan-out never finished and the collector was never submitted.
    """
    RESULTS["split"] = {"items": [{"i": 0}, {"i": 1}]}
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(FANOUT), name="t")
    await _run(sm, a.id)
    first_leaf, second_leaf = await _tasks_named(sm, dag_run_id, "leaf")
    CANCEL_DURING.add("leaf")
    assert (await _run(sm, first_leaf.id)).status == TaskStatus.COMPLETED
    assert (await _get(sm, second_leaf.id)).status == TaskStatus.CANCELLED

    assert (await sm.resume_dag_run(dag_run_id)).resumed_task_ids == [second_leaf.id]
    await _run_submitted(sm, dag_run_id)
    (collector,) = await _tasks_named(sm, dag_run_id, "collect")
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
    first_leaf, second_leaf = await _tasks_named(sm, dag_run_id, "leaf")
    assert (await _run(sm, first_leaf.id)).status == TaskStatus.COMPLETED
    CANCEL_DURING.add("leaf")
    assert (await _run(sm, second_leaf.id)).status == TaskStatus.COMPLETED

    (collector,) = await _tasks_named(sm, dag_run_id, "collect")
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

    leaves = await _tasks_named(sm, dag_run_id, "leaf")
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
    leaves = await _tasks_named(sm, dag_run_id, "leaf")
    assert sorted(resumed) == sorted(t.id for t in leaves)
