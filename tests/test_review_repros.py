"""
Reproductions of the code-review findings on ``decision-nodes`` (findings 1-6).

Each test drives the failure scenario the review describes through the worker's own entry
point (``TaskProcessor.process``/``run``) against real backends (``state_manager_real_ta``:
RedisTaskState over FakeRedis; ``state_manager_sql``: the SQL adapters over SQLite), and
asserts the behaviour that should hold. Findings 1-6 and 8 are fixed; their tests stay
as regression tests. See "Review follow-up" in ``.claude/plans/decision-nodes-review-fixes.md``.
Finding 7 is not fixed yet: its test is marked ``xfail(strict=True)``, so the suite stays
green and a fix shows up as an unexpected pass.
"""

from __future__ import annotations

import asyncio
import datetime as dt
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

import pytest
from sqlalchemy import inspect, text
from sqlalchemy.ext.asyncio import create_async_engine
from ulid import ULID

from jobbers import db
from jobbers.adapters.redis import (
    RedisCancellationBus,
    RedisCronDAGScheduler,
    RedisDeadQueue,
    RedisRoutingNotifications,
    RedisTaskScheduler,
    RedisTaskState,
    RedisTaskSubmit,
)
from jobbers.adapters.sql import SQLDeadQueue, SQLTaskState, SQLTaskSubmit
from jobbers.context import get_current_task
from jobbers.migrations.runner import run_migrations
from jobbers.models.dag import DagRunStatus
from jobbers.models.queue_config import QueueConfig
from jobbers.models.task import Task, TaskStatus
from jobbers.models.task_config import DeadLetterPolicy
from jobbers.registry import get_task_config, register_router, register_task, reset_registry
from jobbers.state_manager import StateManager
from jobbers.task_processor import TaskProcessor
from jobbers.utils.mermaid_dag import parse_mermaid_dag

if TYPE_CHECKING:
    from collections.abc import Iterator

CALLS: dict[str, int] = {}
RESULTS: dict[str, dict[str, Any]] = {}
SM: list[Any] = []
# What each misbehaving task does on its first call; later calls succeed.
FIRST_CALL: dict[str, str] = {}


def _xfail(finding: int, why: str) -> pytest.MarkDecorator:
    return pytest.mark.xfail(strict=True, reason=f"review finding {finding}: {why}")


async def _cleaner_stalls(sm, task_id: ULID) -> None:
    """Do what ``StateManager.clean`` does to a task whose heartbeat lapsed: STALLED, then record it."""
    (stored,) = await sm.task_state.get_tasks_bulk([task_id])
    assert stored is not None
    stored.set_status(TaskStatus.STALLED)
    assert await sm._mark_task_stale(stored, needs_dlq=False, now=dt.datetime.now(dt.UTC))
    if stored.dag_run_id is not None:
        await sm.record_dag_run_task_terminal(stored)


@pytest.fixture(autouse=True)
def _registry():
    reset_registry()
    CALLS.clear()
    RESULTS.clear()
    FIRST_CALL.clear()

    def _make(task_name: str):
        async def _task(**kwargs: Any) -> dict[str, Any]:
            CALLS[task_name] = CALLS.get(task_name, 0) + 1
            behaviour = FIRST_CALL.pop(task_name, None)
            if behaviour is not None:
                (sm,) = SM
                me = get_current_task()
                if behaviour == "fail":
                    raise RuntimeError("boom")
                await _cleaner_stalls(sm, me.id)  # the heartbeat lapsed mid-run
                if behaviour == "stall_then_raise":
                    raise RuntimeError("boom after the stall")
                if behaviour == "stall_then_expected":
                    raise ValueError("expected, after the stall")
                if behaviour == "stall_then_cancel":
                    sm.signal_cancel(me.id)
                    await asyncio.sleep(10)
            return dict(RESULTS.get(task_name, {}))

        return _task

    for name in ("first", "second", "fast", "leaf", "collect", "split"):
        register_task(name=name, version=0, dead_letter_policy=DeadLetterPolicy.SAVE)(_make(name))
    register_task(
        name="retrying",
        version=0,
        max_retries=2,
        expected_exceptions=(ValueError,),
        dead_letter_policy=DeadLetterPolicy.SAVE,
    )(_make("retrying"))
    yield
    SM.clear()
    reset_registry()


@pytest.fixture(params=["redis", "sql"])
def sm(request, monkeypatch):
    state_manager = request.getfixturevalue(
        "state_manager_real_ta" if request.param == "redis" else "state_manager_sql"
    )
    SM.append(state_manager)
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


@contextmanager
def _sigterm_after(obj: Any, method: str) -> Iterator[None]:
    """Let *obj.method* do its work, then cancel the caller, as a SIGTERM to the worker would."""
    real = getattr(obj, method)

    async def _then_cancel(*args: Any, **kwargs: Any) -> Any:
        await real(*args, **kwargs)
        raise asyncio.CancelledError

    setattr(obj, method, _then_cancel)
    try:
        yield
    finally:
        delattr(obj, method)


# ── finding 1: re-running jobbers__rerun_router must not duplicate its work ──────────


SIMPLE_ROUTER = """
flowchart TD
    A["first"] --> R{"route_it"}
    R --> F["fast"]
"""

PER_ITEM_ROUTER = """
flowchart TD
    A["split"] ==> R{"route_each"}
    R --> L["leaf"]
    L --o C["collect"]
"""


async def _halt_then_resume(sm, diagram: str, router: str, choice: str) -> tuple[ULID, ULID]:
    """Run the root with its router unregistered (it halts), register the router, resume."""
    dag_run_id, (root,) = await sm.submit_dag(*parse_mermaid_dag(diagram), name="t")
    await _run(sm, root.id)
    register_router(name=router, version=0)(lambda results: choice)
    (placeholder_id,) = (await sm.resume_dag_run(dag_run_id)).resumed_task_ids
    return dag_run_id, placeholder_id


@pytest.mark.asyncio
async def test_rerunning_a_simple_router_twice_does_not_resubmit_its_choice(sm):
    dag_run_id, placeholder_id = await _halt_then_resume(sm, SIMPLE_ROUTER, "route_it", "fast")

    # The rerun submits `fast`, then a SIGTERM stops the worker before the rerun is saved.
    with _sigterm_after(sm, "submit_in_scope"), pytest.raises(asyncio.CancelledError):
        await _run(sm, placeholder_id)
    assert (await _get(sm, placeholder_id)).status == TaskStatus.STALLED
    (fast,) = (await _by_name(sm, dag_run_id))["fast"]
    assert (await _run(sm, fast.id)).status == TaskStatus.COMPLETED

    assert await sm.resume_dag_run(dag_run_id)
    assert (await _run(sm, placeholder_id)).status == TaskStatus.COMPLETED

    assert (await _get(sm, fast.id)).status == TaskStatus.COMPLETED, "fast was submitted to run again"


@pytest.mark.asyncio
async def test_rerunning_a_per_item_router_twice_does_not_dispatch_its_fanout_again(sm):
    RESULTS["split"] = {"items": [{"i": 0}, {"i": 1}]}
    dag_run_id, placeholder_id = await _halt_then_resume(sm, PER_ITEM_ROUTER, "route_each", "leaf")

    with _sigterm_after(sm, "dispatch_fanout"), pytest.raises(asyncio.CancelledError):
        await _run(sm, placeholder_id)
    assert len((await _by_name(sm, dag_run_id))["leaf"]) == 2

    assert await sm.resume_dag_run(dag_run_id)
    rerun = await _run(sm, placeholder_id)

    # SQL: the second dag_fanouts insert raises, so the rerun fails on every resume.
    # Redis: the fan-out is recorded again over the first, and two more arms are submitted.
    assert rerun.status == TaskStatus.COMPLETED, rerun.errors
    assert len((await _by_name(sm, dag_run_id))["leaf"]) == 2, "the fan-out was dispatched twice"


NESTED_PER_ITEM = """
flowchart TD
    A["split"] ==> L["leaf"]
    L ==> R{"route_each"}
    R --> F["fast"]
    F --o C["collect"]
    C --o D["first"]
"""


@pytest.mark.asyncio
async def test_rerunning_a_nested_per_item_router_twice_keeps_its_fanout_as_its_successor(sm):
    """
    A per-item rerun stopped after dispatching, then resumed, does not make its parent a terminal.

    The second run skips the dispatch, so nothing re-marks the rerun task as having a
    successor in the outer arm: the resume must not have cleared that mark.
    """
    RESULTS["split"] = {"items": [{"i": 0}]}
    RESULTS["leaf"] = {"items": [{"j": 0}]}
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(NESTED_PER_ITEM), name="t")
    await _run(sm, a.id)
    (leaf,) = (await _by_name(sm, dag_run_id))["leaf"]
    await _run(sm, leaf.id)  # route_each is not registered yet: the fan-out is abandoned
    register_router(name="route_each", version=0)(lambda results: "fast")
    (placeholder_id,) = (await sm.resume_dag_run(dag_run_id)).resumed_task_ids

    with _sigterm_after(sm, "dispatch_fanout"), pytest.raises(asyncio.CancelledError):
        await _run(sm, placeholder_id)
    (fast,) = (await _by_name(sm, dag_run_id))["fast"]
    assert (await _run(sm, fast.id)).status == TaskStatus.COMPLETED
    (collect,) = (await _by_name(sm, dag_run_id))["collect"]
    assert (await _run(sm, collect.id)).status == TaskStatus.COMPLETED
    assert (await sm.resume_dag_run(dag_run_id)).resumed_task_ids == [placeholder_id]
    assert (await _run(sm, placeholder_id)).status == TaskStatus.COMPLETED

    (outer,) = (await _by_name(sm, dag_run_id))["first"]
    assert outer.parent_ids == [collect.id]


@pytest.mark.asyncio
async def test_a_resumed_placeholder_leaves_the_dlq(sm):
    _, placeholder_id = await _halt_then_resume(sm, SIMPLE_ROUTER, "route_it", "fast")
    assert (await _run(sm, placeholder_id)).status == TaskStatus.COMPLETED

    assert await sm.dead_queue.get_by_ids([str(placeholder_id)]) == []


# ── finding 2: a worker outcome that loses to the Cleaner's STALLED is not recorded ──


ONE = 'flowchart TD\n    A["first"] --> B["second"]\n'


async def _resume_and_finish(sm, dag_run_id: ULID, task_id: ULID) -> DagRunStatus:
    """Resume the run, let the stuck task succeed, run its successor; return the run's status."""
    assert (await sm.resume_dag_run(dag_run_id)).resumed_task_ids == [task_id]
    assert (await _run(sm, task_id)).status == TaskStatus.COMPLETED
    for second in (await _by_name(sm, dag_run_id)).get("second", []):
        await _run(sm, second.id)
    return await _status(sm, dag_run_id)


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


# ── finding 3: a redo that loses to the Cleaner's STALLED is not recorded ───────────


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


# ── finding 4: aging out a run deletes an unreleased collector's record ───────────────


FANOUT = """
flowchart TD
    A["split"] ==> L["leaf"]
    L --o C["collect"]
"""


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


# ── finding 5: an existing SQL database is upgraded in place ─────────────────────────


@pytest.mark.asyncio
async def test_migrating_an_existing_database_adds_new_columns(tmp_path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'jobbers.db'}")
    try:
        await run_migrations(engine)
        async with engine.begin() as conn:  # the database as the previous release left it
            for table, column in (("tasks", "scope_id"), ("queues", "priority"), ("queues", "paused")):
                await conn.execute(text(f"ALTER TABLE {table} DROP COLUMN {column}"))

        await run_migrations(engine)  # the upgrade

        async with engine.connect() as conn:
            columns = await conn.run_sync(
                lambda c: {t: {col["name"] for col in inspect(c).get_columns(t)} for t in ("tasks", "queues")}
            )
        assert "scope_id" in columns["tasks"]
        assert {"priority", "paused"} <= columns["queues"]
    finally:
        await engine.dispose()


# ── finding 6: a DLQ resubmit of a DAG task lets its run complete ───────────────────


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


# ── finding 7: a SIGTERM during a completed task's follow-on work loses that work ──────


@_xfail(7, "the CancelledError escapes post_process; the task stays COMPLETED, never closed, never stuck")
@pytest.mark.asyncio
async def test_a_sigterm_during_post_processing_leaves_the_run_resumable(sm):
    """
    The worker is told to stop while submitting a completed task's successor.

    The function's work is done and saved COMPLETED, but its successor was never
    submitted. Whatever the worker does on the way out, the run must not be left
    claiming to be running with nothing able to finish it: the task should be stuck
    (resumable), and a resume should submit the successor without calling the function.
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
    stored = await _get(sm, a.id)
    assert stored.status in TaskStatus.stuck_statuses(), f"stored {stored.status}: nothing can resume it"
    assert (await sm.can_resume_dag_run(dag_run_id)).resumable

    assert await _resume_and_finish(sm, dag_run_id, a.id) == DagRunStatus.COMPLETE
    assert CALLS["first"] == 1


# ── finding 8: atomic mode only joins stores that share a datastore ─────────────────────


@pytest.fixture(params=["sql-state+redis-dlq", "redis-state+sql-dlq"])
def mixed_sm(request, redis, dummy_routing_backend, session_factory):
    """
    Build a StateManager whose task state and DLQ are on different backends, as env vars allow.

    E.g. ``TASK_BACKEND=sql`` with the default ``DLQ_BACKEND=redis``. Both adapters
    implement their Atomic sub-protocol, but they do not share a datastore, so the DLQ
    must not be staged into the task state's transaction.
    """
    if request.param == "sql-state+redis-dlq":
        task_state: Any = SQLTaskState(session_factory)
        task_submit: Any = SQLTaskSubmit(session_factory)
        dead_queue: Any = RedisDeadQueue(redis, task_state)
    else:
        task_state = RedisTaskState(redis)
        task_submit = RedisTaskSubmit(redis, task_state)
        dead_queue = SQLDeadQueue(session_factory)
    state_manager = StateManager(
        dummy_routing_backend,
        task_state=task_state,
        task_submit=task_submit,
        dead_queue=dead_queue,
        task_scheduler=RedisTaskScheduler(redis, task_state, dummy_routing_backend.get_all_queues),
        cron_dag_scheduler=RedisCronDAGScheduler(redis),
        cancellation_bus=RedisCancellationBus(redis),
        routing_notifications=RedisRoutingNotifications(redis),
    )
    assert state_manager._atomic_dlq is None  # different datastores: no shared transaction
    return state_manager


@pytest.mark.asyncio
async def test_failing_a_task_with_task_state_and_dlq_on_different_backends(mixed_sm):
    task = Task(id=ULID(), name="first", version=0, queue="default", status=TaskStatus.STARTED)
    task.attach_config(_registered("first"))
    await mixed_sm.task_state.save_task(task.model_copy())
    task.set_status(TaskStatus.FAILED)

    assert await mixed_sm.fail_task(task)

    assert (await mixed_sm.task_state.get_task(task.id)).status == TaskStatus.FAILED
    assert [t.id for t in await mixed_sm.dead_queue.get_by_ids([str(task.id)])] == [task.id]


@pytest.mark.asyncio
async def test_a_failed_task_can_be_resubmitted_from_a_dlq_on_another_backend(mixed_sm):
    task = Task(id=ULID(), name="first", version=0, queue="default", status=TaskStatus.FAILED)
    task.attach_config(_registered("first"))
    await mixed_sm.task_state.save_task(task)
    await mixed_sm.dead_queue.add_to_dlq(task, dt.datetime.now(dt.UTC))

    (resubmitted,) = await mixed_sm.resubmit_dead_tasks([task])

    assert resubmitted.status == TaskStatus.SUBMITTED
    assert await mixed_sm.dead_queue.get_by_ids([str(task.id)]) == []


@pytest.mark.asyncio
async def test_the_cleaner_stalls_a_task_into_a_dlq_on_another_backend(mixed_sm):
    two_hours_ago = dt.datetime.now(dt.UTC) - dt.timedelta(hours=2)
    task = Task(
        id=ULID(),
        name="first",
        version=0,
        queue="default",
        status=TaskStatus.STARTED,
        submitted_at=two_hours_ago,
    )
    task.max_heartbeat_interval = dt.timedelta(minutes=5)
    task.dead_letter_policy = DeadLetterPolicy.SAVE
    await mixed_sm.task_state.save_task(task)
    task.heartbeat_at = two_hours_ago
    await mixed_sm.task_state.update_task_heartbeat(task)
    await mixed_sm.routing.save_queue_config(QueueConfig(name="default"))

    await mixed_sm.clean(stale_time=dt.timedelta(minutes=30))

    assert (await mixed_sm.task_state.get_task(task.id)).status == TaskStatus.STALLED
    assert [t.id for t in await mixed_sm.dead_queue.get_by_ids([str(task.id)])] == [task.id]


@pytest.mark.asyncio
async def test_scheduling_a_retry_with_task_state_and_scheduler_on_different_backends(mixed_sm, request):
    """The fixture's scheduler is Redis, so only the SQL task state is mixed here."""
    shares_redis = request.node.callspec.params["mixed_sm"] == "redis-state+sql-dlq"
    assert (mixed_sm._atomic_scheduler is not None) == shares_redis
    task = Task(id=ULID(), name="first", version=0, queue="default", status=TaskStatus.STARTED)
    await mixed_sm.task_state.save_task(task.model_copy())
    task.set_status(TaskStatus.SCHEDULED)

    assert await mixed_sm.schedule_retry_task(task, dt.datetime.now(dt.UTC) - dt.timedelta(seconds=1))

    assert (await mixed_sm.task_state.get_task(task.id)).status == TaskStatus.SCHEDULED
    due = await mixed_sm.task_scheduler.next_due(["default"])
    assert due is not None
    assert due.id == task.id


def _registered(name: str) -> Any:
    config = get_task_config(name, 0)
    assert config is not None
    return config
