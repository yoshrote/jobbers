"""
Stores on different datastores, as the backend settings allow (e.g. SQL task state with the Redis DLQ).

Atomic mode joins only the stores that share the task state's datastore connection; the
others are written after its commit. Failing, stalling, resubmitting and scheduling a
retry still work across the boundary.
"""

from __future__ import annotations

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
from jobbers.adapters.sql import SQLDeadQueue, SQLTaskState, SQLTaskSubmit
from jobbers.cleaner import Cleaner, CleanerOptions
from jobbers.models.queue_config import QueueConfig
from jobbers.models.task import Task, TaskStatus
from jobbers.models.task_config import DeadLetterPolicy
from jobbers.registry import get_task_config
from jobbers.state_manager import StateManager
from tests._dag_harness import (
    registered_tasks,
)


@pytest.fixture(autouse=True)
def _registry():
    yield from registered_tasks()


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


def _registered(name: str) -> Any:
    config = get_task_config(name, 0)
    assert config is not None
    return config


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

    await Cleaner(mixed_sm).run(CleanerOptions(stale_time=dt.timedelta(minutes=30)))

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
