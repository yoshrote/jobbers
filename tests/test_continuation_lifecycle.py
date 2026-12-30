"""
A completed task's post-processing, and the continuation redo that finishes it, on Redis and SQL.

A redo runs the same attempt lifecycle as a first attempt: it counts against its queue's
concurrency, keeps its heartbeat while it runs, and a shutdown during it leaves the task
stuck and resumable rather than ``STARTED``. A SIGTERM during post-processing leaves the
run resumable, and an arm task whose continuation is pending keeps its scope mark across
resumes.
"""

from __future__ import annotations

import asyncio
import datetime as dt
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

import pytest

from jobbers.cleaner import Cleaner, CleanerOptions
from jobbers.models.dag import DagRunStatus
from jobbers.models.task import TaskStatus
from jobbers.registry import reset_registry
from jobbers.task_processor import TaskProcessor
from jobbers.utils.mermaid_dag import parse_mermaid_dag
from tests._dag_harness import (
    CALLS,
    HEARTBEAT,
    ONE,
    RESULTS,
    _by_name,
    _get,
    _named,
    _resume_and_finish,
    _run,
    registered_tasks,
    state_manager,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

    from ulid import ULID


@pytest.fixture(autouse=True)
def _registry():
    yield from registered_tasks()


@pytest.fixture(params=["redis", "sql"])
def sm(request, monkeypatch):
    return state_manager(request, monkeypatch)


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


NESTED = """
flowchart TD
    A["split"] ==> L["leaf"]
    L ==> X["mid"]
    X --o C1["second"]
    C1 --o C["collect"]
"""


# ── a SIGTERM during post-processing leaves the run resumable ─────────────────────────


@pytest.mark.asyncio
async def test_a_sigterm_during_post_processing_leaves_the_run_resumable(sm):
    """
    The worker is told to stop while submitting a completed task's successor.

    The function's work is done and saved COMPLETED, but its successor was never
    submitted. The run must not be left claiming to be running with nothing able to
    finish it: the Cleaner's frozen-continuation check marks the task stuck
    (CONTINUATION_FAILED), and a resume submits the successor without calling the
    function. See tests/test_frozen_continuations.py for the rest of that check.
    """
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ONE), name="t")

    async def _sigterm(*args: Any, **kwargs: Any) -> Any:
        raise asyncio.CancelledError  # the SIGTERM lands while the successor is being submitted

    sm.submit_in_scope = _sigterm
    try:
        with pytest.raises(asyncio.CancelledError):
            await _run(sm, a.id)
    finally:
        del sm.submit_in_scope

    assert "second" not in await _by_name(sm, dag_run_id)  # the follow-on work was lost
    await Cleaner(sm).run(CleanerOptions(frozen_continuation_age=dt.timedelta(microseconds=1)))
    stored = await _get(sm, a.id)
    assert stored.status in TaskStatus.stuck_statuses(), f"stored {stored.status}: nothing can resume it"
    assert (await sm.can_resume_dag_run(dag_run_id)).resumable

    assert await _resume_and_finish(sm, dag_run_id, a.id) == DagRunStatus.COMPLETE
    assert CALLS["first"] == 1


# ── a redo runs the same attempt lifecycle as a first attempt ─────────────────────────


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


@pytest.mark.asyncio
async def test_a_slow_continuation_redo_keeps_its_heartbeat(sm, monkeypatch):
    """A redo outlasting the task's heartbeat interval is not marked STALLED."""
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ONE), name="t")
    original = sm.submit_in_scope

    async def _fail(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("store unavailable")

    monkeypatch.setattr(sm, "submit_in_scope", _fail)
    assert (await _run(sm, a.id)).status == TaskStatus.CONTINUATION_FAILED
    await sm.resume_dag_run(dag_run_id)

    async def _slow(*args: Any, **kwargs: Any) -> Any:
        await asyncio.sleep(HEARTBEAT.total_seconds() * 3)
        return await original(*args, **kwargs)

    monkeypatch.setattr(sm, "submit_in_scope", _slow)
    redo = asyncio.create_task(TaskProcessor(sm).run(await _get(sm, a.id)))
    await asyncio.sleep(HEARTBEAT.total_seconds() * 2)
    marked = await Cleaner(sm)._mark_stalled_tasks(
        {"default"}, dt.timedelta(milliseconds=50), dt.datetime.now(dt.UTC)
    )
    await redo

    assert marked == 0
    stored = await _get(sm, a.id)
    assert stored.status == TaskStatus.COMPLETED
    assert stored.continuation_pending is False
    (b,) = await _named(sm, dag_run_id, "second")
    assert b.status == TaskStatus.SUBMITTED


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
    (leaf,) = await _named(sm, dag_run_id, "leaf")

    with _fail_once(sm, "close_scope_task", ConnectionError("store down")):
        assert (await _run(sm, leaf.id)).status == TaskStatus.CONTINUATION_FAILED
    assert await sm.resume_dag_run(dag_run_id)
    with _fail_once(sm, "close_scope_task", asyncio.CancelledError()), pytest.raises(asyncio.CancelledError):
        await _run(sm, leaf.id)
    assert (await _get(sm, leaf.id)).status == TaskStatus.STALLED

    assert await sm.resume_dag_run(dag_run_id)
    assert (await _run(sm, leaf.id)).status == TaskStatus.COMPLETED
    (mid,) = await _named(sm, dag_run_id, "mid")
    await _run(sm, mid.id)
    (inner_collector,) = await _named(sm, dag_run_id, "second")
    await _run(sm, inner_collector.id)
    (collector,) = await _named(sm, dag_run_id, "collect")
    assert collector.status == TaskStatus.SUBMITTED
    assert collector.parent_ids == [inner_collector.id], "the leaf was counted as a terminal of its arm too"


@pytest.mark.asyncio
async def test_a_dag_cancel_during_a_redos_claim_does_not_cancel_the_redo(sm):
    """
    A DAG cancel (broadcast or poll) lands while the redo is being claimed.

    Before, the redo was shielded only after its claim, so the cancel fired the handle
    run() had registered and the monitor cancelled the redo that had just started. A redo
    is all post-processing, which a cancel never interrupts: it finishes COMPLETED.
    """
    dag_run_id, a_id = await _continuation_failed(sm)
    processor = TaskProcessor(sm)
    real = processor._claim

    async def _claim_with_a_cancel(task: Any) -> bool:
        sm.cancels.signal_cancel_dag(dag_run_id)
        return await real(task)

    processor._claim = _claim_with_a_cancel  # type: ignore[method-assign]
    await processor.run(await _get(sm, a_id))

    assert (await _get(sm, a_id)).status == TaskStatus.COMPLETED
    assert CALLS["first"] == 1
    assert await _names(sm, dag_run_id) == ["first", "second"]
