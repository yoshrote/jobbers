"""
Writes that follow a commit and cancels that miss their broadcast, on every backend.

With the scheduler and DLQ on another datastore than the task state (``force_saga``), their
writes run after the task state commits. A crash or store error in between used to leave a
task ``SCHEDULED`` that is never dispatched, or failed and out of the DLQ: nothing redid the
write. Each such write is now recorded in the commit it follows, and the Cleaner's
``saga_write_age`` redoes one still recorded.

Cancelling a running task was a pub/sub broadcast only, delivered at most once: a worker
that missed it ran the task to completion. The request is now also stored on the task's
heartbeat lease, and a worker's cancel poll finds it.
"""

from __future__ import annotations

import asyncio
import contextlib
import datetime as dt
from typing import Any

import pytest
from ulid import ULID

from jobbers.adapters.redis import (
    RedisCancellationBus,
    RedisCronDAGScheduler,
    RedisDeadQueue,
    RedisRoutingNotifications,
    RedisTaskScheduler,
    RedisTaskState,
    RedisTaskSubmit,
)
from jobbers.adapters.redis_json import RedisJSONDeadQueue, RedisJSONTaskState, RedisJSONTaskSubmit
from jobbers.adapters.sql import (
    SQLCronDAGScheduler,
    SQLDeadQueue,
    SQLTaskScheduler,
    SQLTaskState,
    SQLTaskSubmit,
)
from jobbers.cancellation import CancelReason
from jobbers.cleaner import Cleaner, CleanerError, CleanerOptions
from jobbers.models.saga import SagaWrite
from jobbers.models.task import Task, TaskStatus
from jobbers.models.task_config import DeadLetterPolicy
from jobbers.registry import register_task, reset_registry
from jobbers.state_manager import StateManager
from jobbers.task_processor import TaskProcessor
from jobbers.utils.mermaid_dag import parse_mermaid_dag

# A tiny age makes every recorded write a candidate at once (0 would switch the check off).
NOW = dt.timedelta(microseconds=1)
RUN_AT = dt.datetime(2020, 1, 1, tzinfo=dt.UTC)
STARTED: asyncio.Event


@pytest.fixture(autouse=True)
def _registry():
    global STARTED
    STARTED = asyncio.Event()
    reset_registry()

    @register_task(name="work", version=0)
    async def work(**kwargs: Any) -> dict[str, Any]:
        return {}

    @register_task(name="next", version=0)
    async def next_(**kwargs: Any) -> dict[str, Any]:
        return {}

    @register_task(name="slow", version=0)
    async def slow(**kwargs: Any) -> dict[str, Any]:
        STARTED.set()
        await asyncio.sleep(30)
        return {}

    yield
    reset_registry()


def _build(request, redis, routing, *, force_saga: bool) -> StateManager:
    backend = request.param
    common: dict[str, Any] = {
        "cancellation_bus": RedisCancellationBus(redis),
        "routing_notifications": RedisRoutingNotifications(redis),
        "force_saga": force_saga,
    }
    if backend == "sql":
        sf = request.getfixturevalue("session_factory")
        stores: dict[str, Any] = {
            "task_state": SQLTaskState(sf),
            "task_submit": SQLTaskSubmit(sf),
            "dead_queue": SQLDeadQueue(sf),
            "task_scheduler": SQLTaskScheduler(sf, routing.get_all_queues),
            "cron_dag_scheduler": SQLCronDAGScheduler(sf),
        }
    else:
        json = backend == "redis_json"
        state = RedisJSONTaskState(redis) if json else RedisTaskState(redis)
        stores = {
            "task_state": state,
            "task_submit": (RedisJSONTaskSubmit if json else RedisTaskSubmit)(redis, state),
            "dead_queue": (RedisJSONDeadQueue if json else RedisDeadQueue)(redis, state),
            "task_scheduler": RedisTaskScheduler(redis, state, routing.get_all_queues),
            "cron_dag_scheduler": RedisCronDAGScheduler(redis),
        }
    sm = StateManager(routing, **stores, **common)
    sm.get_queue_config = sm.routing.get_queue_config  # type: ignore[method-assign]
    sm.get_queues = sm.routing.get_queues  # type: ignore[method-assign]
    sm.get_all_queues = sm.routing.get_all_queues  # type: ignore[method-assign]
    return sm


@pytest.fixture(params=["redis", "redis_json", "sql"])
def sm(request, redis, dummy_routing_backend):
    """Every store but the task state written after its commit."""
    return _build(request, redis, dummy_routing_backend, force_saga=True)


@pytest.fixture(params=["redis", "redis_json", "sql"])
def atomic_sm(request, redis, dummy_routing_backend):
    """Scheduler and DLQ sharing the task state's transaction."""
    return _build(request, redis, dummy_routing_backend, force_saga=False)


def _fail_once(monkeypatch, obj: object, name: str) -> list[int]:
    """Make obj.name raise on its first call, as a store error or a crash right after the commit would."""
    original = getattr(obj, name)
    calls: list[int] = []

    async def _failing(*args: Any, **kwargs: Any) -> Any:
        calls.append(1)
        if len(calls) == 1:
            raise ConnectionError("store lost")
        return await original(*args, **kwargs)

    monkeypatch.setattr(obj, name, _failing)
    return calls


async def _recorded(sm: StateManager, kind: SagaWrite) -> list[ULID]:
    return [w.task_id for w in await sm.task_state.get_saga_writes(kind, dt.datetime.now(dt.UTC))]


async def _stored(sm: StateManager, task_id: ULID) -> Task:
    task = await sm.task_state.get_task(task_id)
    assert task is not None
    return task


def _work() -> Task:
    return Task(id=ULID(), name="work", version=0, queue="default")


# ── item 7: a write that follows the commit is redone if it never ran ────────


@pytest.mark.asyncio
async def test_a_scheduler_add_that_ran_leaves_no_record(sm):
    task = _work()
    await sm.schedule_new_task(task, RUN_AT)

    assert await sm.task_scheduler.get_run_at(task.id) == RUN_AT
    assert await _recorded(sm, SagaWrite.SCHEDULER_ADD) == []


@pytest.mark.asyncio
async def test_a_lost_scheduler_add_is_redone_by_the_cleaner(sm, monkeypatch):
    """Before: the task stayed SCHEDULED with no scheduler entry, and was never dispatched."""
    task = _work()
    _fail_once(monkeypatch, sm.task_scheduler, "add")
    with pytest.raises(ConnectionError):
        await sm.schedule_new_task(task, RUN_AT)
    assert (await _stored(sm, task.id)).status == TaskStatus.SCHEDULED
    assert await sm.task_scheduler.get_run_at(task.id) is None
    assert await _recorded(sm, SagaWrite.SCHEDULER_ADD) == [task.id]

    await Cleaner(sm).run(CleanerOptions(saga_write_age=NOW))

    assert await sm.task_scheduler.get_run_at(task.id) == RUN_AT
    assert await _recorded(sm, SagaWrite.SCHEDULER_ADD) == []
    due = await sm.task_scheduler.next_due(["default"])
    assert due is not None
    assert due.id == task.id
    assert (await sm.dispatch_scheduled_task(due)).status == TaskStatus.SUBMITTED


@pytest.mark.asyncio
async def test_a_lost_scheduled_retry_is_redone_by_the_cleaner(sm, monkeypatch):
    """A retry with a delay: the same gap on the worker's path."""
    task = _work()
    await sm.submit_task(task)
    popped = await sm.task_submit.get_next_task({"default"})
    popped.set_status(TaskStatus.STARTED)
    assert await sm.claim_task(popped)
    retry = popped.model_copy(deep=True)
    retry.set_status(TaskStatus.SCHEDULED)
    _fail_once(monkeypatch, sm.task_scheduler, "add")

    with pytest.raises(ConnectionError):
        await sm.schedule_retry_task(retry, RUN_AT)
    assert await sm.task_scheduler.get_run_at(task.id) is None

    await Cleaner(sm).run(CleanerOptions(saga_write_age=NOW))

    assert await sm.task_scheduler.get_run_at(task.id) == RUN_AT


@pytest.mark.asyncio
async def test_a_lost_dlq_add_is_redone_by_the_cleaner(sm, monkeypatch):
    """Before: a stalled task with dead_letter_policy=SAVE stayed out of the DLQ."""
    task = Task(id=ULID(), name="work", version=0, queue="default", status=TaskStatus.STARTED)
    task.max_heartbeat_interval = dt.timedelta(minutes=5)
    task.dead_letter_policy = DeadLetterPolicy.SAVE
    await sm.task_state.save_task(task)
    task.heartbeat_at = dt.datetime.now(dt.UTC) - dt.timedelta(hours=2)
    await sm.task_state.update_task_heartbeat(task)
    _fail_once(monkeypatch, sm.dead_queue, "add_to_dlq")

    with pytest.raises(CleanerError):
        await Cleaner(sm).run(CleanerOptions(stale_time=dt.timedelta(minutes=30)))
    assert (await _stored(sm, task.id)).status == TaskStatus.STALLED
    assert await sm.dead_queue.get_by_ids([str(task.id)]) == []
    assert await _recorded(sm, SagaWrite.DLQ_ADD) == [task.id]

    await Cleaner(sm).run(CleanerOptions(saga_write_age=NOW))

    assert [t.id for t in await sm.dead_queue.get_by_ids([str(task.id)])] == [task.id]
    assert await _recorded(sm, SagaWrite.DLQ_ADD) == []


@pytest.mark.asyncio
async def test_a_write_for_a_task_that_moved_on_is_dropped_not_redone(sm, monkeypatch):
    """A scheduled task cancelled since its add was lost gets no scheduler entry back."""
    task = _work()
    _fail_once(monkeypatch, sm.task_scheduler, "add")
    with pytest.raises(ConnectionError):
        await sm.schedule_new_task(task, RUN_AT)
    await sm.request_task_cancellation(task.id)
    assert (await _stored(sm, task.id)).status == TaskStatus.CANCELLED

    await Cleaner(sm).run(CleanerOptions(saga_write_age=NOW))

    assert await sm.task_scheduler.get_run_at(task.id) is None
    assert await _recorded(sm, SagaWrite.SCHEDULER_ADD) == []


@pytest.mark.asyncio
async def test_a_write_whose_clear_was_lost_is_redone_harmlessly(sm, monkeypatch):
    """The add ran, its clear did not: the redo rewrites the same entry."""
    task = _work()
    _fail_once(monkeypatch, sm.task_state, "clear_saga_write")
    await sm.schedule_new_task(task, RUN_AT)  # the lost clear is logged, not raised
    assert await _recorded(sm, SagaWrite.SCHEDULER_ADD) == [task.id]

    await Cleaner(sm).run(CleanerOptions(saga_write_age=NOW))

    assert await sm.task_scheduler.get_run_at(task.id) == RUN_AT
    assert await _recorded(sm, SagaWrite.SCHEDULER_ADD) == []


@pytest.mark.asyncio
async def test_a_recent_write_is_left_to_finish(sm, monkeypatch):
    task = _work()
    _fail_once(monkeypatch, sm.task_scheduler, "add")
    with pytest.raises(ConnectionError):
        await sm.schedule_new_task(task, RUN_AT)

    await Cleaner(sm).run(CleanerOptions(saga_write_age=dt.timedelta(hours=1)))

    assert await sm.task_scheduler.get_run_at(task.id) is None
    assert await _recorded(sm, SagaWrite.SCHEDULER_ADD) == [task.id]


@pytest.mark.asyncio
async def test_a_store_sharing_the_transaction_records_nothing(atomic_sm):
    if atomic_sm._atomic_scheduler is None:
        pytest.skip("the scheduler does not share this task state's datastore")
    task = _work()
    await atomic_sm.schedule_new_task(task, RUN_AT)

    assert await atomic_sm.task_scheduler.get_run_at(task.id) == RUN_AT
    assert await _recorded(atomic_sm, SagaWrite.SCHEDULER_ADD) == []


# ── item 8: a cancel whose broadcast a worker missed is found by its poll ─────


async def _claimed(sm: StateManager, task: Task) -> Task:
    await sm.submit_task(task)
    popped = await sm.task_submit.get_next_task({"default"})
    assert popped is not None
    assert popped.id == task.id
    popped.set_status(TaskStatus.STARTED)
    assert await sm.claim_task(popped)
    return popped


@pytest.mark.asyncio
async def test_a_missed_cancel_broadcast_is_found_by_the_poll(sm):
    """No listener runs here, so the broadcast reaches nobody: before, the task ran to completion."""
    task = await _claimed(sm, _work())
    with sm.cancels.cancel_event(task.id):
        await sm.request_task_cancellation(task.id)
        handle = sm.cancels._handles[task.id]
        assert not handle.event.is_set()

        assert await sm.cancels.poll_stored_cancellations() == 1

        assert handle.event.is_set()
        assert handle.reason == CancelReason.USER
        assert await sm.cancels.poll_stored_cancellations() == 0  # signalled once


@pytest.mark.asyncio
async def test_a_cancelling_run_is_found_by_the_poll(sm):
    dag_run_id, (root,) = await sm.submit_dag(
        *parse_mermaid_dag('flowchart TD\n    A["work"] --> B["next"]'), name="t"
    )
    popped = await sm.task_submit.get_next_task({"default"})
    popped.set_status(TaskStatus.STARTED)
    assert await sm.claim_task(popped)
    with sm.cancels.cancel_event(popped.id, dag_run_id):
        await sm.request_dag_cancellation(dag_run_id)

        assert await sm.cancels.poll_stored_cancellations() == 1

        assert sm.cancels._handles[popped.id].event.is_set()


@pytest.mark.asyncio
async def test_a_shielded_task_is_not_asked_about(sm):
    task = await _claimed(sm, _work())
    with sm.cancels.cancel_event(task.id):
        await sm.request_task_cancellation(task.id)
        sm.cancels.shield_from_user_cancel(task.id)

        assert await sm.cancels.poll_stored_cancellations() == 0

        assert not sm.cancels._handles[task.id].event.is_set()


@pytest.mark.asyncio
async def test_a_cancel_request_ends_with_the_attempt(sm):
    """The write that takes the task out of STARTED removes the request with the lease."""
    task = await _claimed(sm, _work())
    await sm.request_task_cancellation(task.id)
    assert await sm.task_state.get_cancel_requests([task.id], []) == ({task.id}, set())

    done = task.model_copy(deep=True)
    done.set_status(TaskStatus.COMPLETED)
    assert await sm.transition(done, expected=TaskStatus.STARTED)

    assert await sm.task_state.get_cancel_requests([task.id], []) == (set(), set())


@pytest.mark.asyncio
async def test_a_worker_that_missed_the_broadcast_cancels_its_task(sm):
    """End to end: the task's function is interrupted, and the task stored CANCELLED."""
    task = Task(id=ULID(), name="slow", version=0, queue="default")
    await sm.submit_task(task)
    popped = await sm.task_submit.get_next_task({"default"})
    poller = asyncio.create_task(sm.cancels.run_cancel_poller(0.05))
    worker = asyncio.create_task(TaskProcessor(sm).run(popped))
    try:
        await asyncio.wait_for(STARTED.wait(), timeout=10)
        await sm.request_task_cancellation(task.id)

        await asyncio.wait_for(worker, timeout=10)
    finally:
        poller.cancel()
        worker.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await poller

    assert (await _stored(sm, task.id)).status == TaskStatus.CANCELLED
    assert await sm.task_state.get_cancel_requests([task.id], []) == (set(), set())


@pytest.mark.asyncio
async def test_a_poll_counts_only_the_cancels_it_newly_signals(sm):
    """
    Two tasks of one cancelling run: one already signalled (its own request), one not.

    Before, the run's cancel re-signalled the first and counted it again, so
    ``stored_cancels_found`` overcounted.
    """
    dag_run_id, (root,) = await sm.submit_dag(
        *parse_mermaid_dag('flowchart TD\n    A["work"] --> B["next"]'), name="t"
    )
    popped = await sm.task_submit.get_next_task({"default"})
    popped.set_status(TaskStatus.STARTED)
    assert await sm.claim_task(popped)
    other = ULID()
    with sm.cancels.cancel_event(popped.id, dag_run_id), sm.cancels.cancel_event(other, dag_run_id):
        assert sm.cancels.signal_cancel(other)  # already signalled, e.g. by the broadcast
        await sm.request_dag_cancellation(dag_run_id)

        assert await sm.cancels.poll_stored_cancellations() == 1

        assert sm.cancels._handles[popped.id].event.is_set()
        assert sm.cancels.signal_cancel_dag(dag_run_id) == 0  # nothing left to signal
