import asyncio
import contextlib
import datetime as dt
import logging
from collections import defaultdict
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from ulid import ULID

from jobbers import registry
from jobbers.adapters.redis import (
    RedisCancellationBus,
    RedisCronDAGScheduler,
    RedisDeadQueue,
    RedisRoutingBackend,
    RedisRoutingNotifications,
    RedisTaskScheduler,
)
from jobbers.adapters.sql import SQLQueueConfigAdapter, SQLRoutingBackend
from jobbers.adapters.static import StaticRoutingBackend
from jobbers.constants import RERUN_ROUTER_TASK
from jobbers.migrations.runner import run_migrations
from jobbers.models.cron_dag import ConcurrencyPolicy, CronDAGEntry
from jobbers.models.dag import DAGNode, DagRunStatus, DAGTaskSpec, FanInCallback
from jobbers.models.queue_config import QueueConfig, RatePeriod
from jobbers.models.task import Task, TaskPagination
from jobbers.models.task_config import DeadLetterPolicy, TaskConfig
from jobbers.models.task_status import TaskStatus
from jobbers.state_manager import (
    CancelReason,
    RateLimitedMultiRootDAGError,
    StaleTaskCancelledError,
    StateManager,
    TaskException,
    TaskRateLimitedError,
    UnknownQueueError,
    UserCancellationError,
)
from jobbers.utils.mermaid_dag import parse_mermaid_dag
from tests.conftest import DummyCronDAGScheduler, DummyTaskSubmit

FROZEN_TIME = dt.datetime.fromisoformat("2021-01-01T00:00:00+00:00")
ULID1 = ULID.from_str("01JQC31AJP7TSA9X8AEP64XG08")
ULID2 = ULID.from_str("01JQC31BHQ5AXV0JK23ZWSS5NA")


async def schedule(sm: StateManager, task: Task, run_at: dt.datetime) -> None:
    """Stage a task into the task scheduler sorted set at the given run_at time."""
    pipe = sm.task_scheduler.pipeline(transaction=True)
    sm.task_scheduler.stage_add(pipe, task, run_at)
    await pipe.execute()


async def add_to_dlq(sm: StateManager, task: Task, failed_at: dt.datetime) -> None:
    """Stage a task into the dead-letter queue at the given failed_at timestamp."""
    pipe = sm.dead_queue.pipeline(transaction=True)
    sm.dead_queue.stage_add(pipe, task, failed_at)
    await pipe.execute()


@pytest.mark.asyncio
async def test_bump_refresh_tag_publishes_pubsub(redis, state_manager):
    """bump_refresh_tag publishes the new tag value to queue-config-refresh:{role}."""
    with patch.object(redis, "publish", new_callable=AsyncMock) as mock_publish:
        new_tag = await state_manager.bump_refresh_tag("myrole")

    mock_publish.assert_called_once_with("queue-config-refresh:myrole", new_tag)


@pytest.mark.asyncio
async def test_save_role_publishes_pubsub(redis, state_manager):
    """save_role publishes the new refresh tag to queue-config-refresh:{role}."""
    with patch.object(redis, "publish", new_callable=AsyncMock) as mock_publish:
        await state_manager.save_role("newrole", set())

    channel, tag = mock_publish.call_args[0]
    assert channel == "queue-config-refresh:newrole"
    assert tag  # non-empty tag string


# ── get_next_task ─────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_get_next_task_no_task_found(state_manager_real_ta):
    """Test that get_next_task returns None if no task is found."""
    task = await state_manager_real_ta.get_next_task(["queue1", "queue2"], pop_timeout=1)
    assert task is None


@pytest.mark.asyncio
async def test_get_next_task_skips_missing_data_and_returns_valid(redis, state_manager_real_ta):
    """When the first queued task has missing data it is skipped and the next valid task is returned."""
    missing_id = ULID()
    valid_id = ULID()
    valid_task = Task(
        id=valid_id,
        name="Test Task",
        queue="queue1",
        version=1,
        status=TaskStatus.SUBMITTED,
        submitted_at=FROZEN_TIME,
    )

    # missing_id has score=1 so it is popped first; FROZEN_TIME >> 1 so valid_task is popped second
    await redis.zadd("task-queues:queue1", {missing_id.bytes: 1})
    await state_manager_real_ta.task_submit.submit_task(valid_task)

    task = await state_manager_real_ta.get_next_task(["queue1"], pop_timeout=1)

    assert task is not None
    assert task.id == valid_id
    dlq_members = await redis.zrange("dlq-missing-data", 0, -1)
    assert missing_id.bytes in dlq_members


# ── concurrency limits ────────────────────────────────────────────────────────


@pytest.fixture
def rate_limiter(state_manager):
    return state_manager.submission_limiter


@pytest.mark.asyncio
async def test_concurrency_limits_no_limits(rate_limiter):
    task_queues = ["queue1", "queue2"]
    current_tasks_by_queue = {
        "queue1": {ULID()},
        "queue2": {ULID()},
    }

    result = await rate_limiter.concurrency_limits(task_queues, current_tasks_by_queue)
    assert set(result) == {"queue1", "queue2"}


@pytest.mark.asyncio
async def test_concurrency_limits_with_limits(state_manager, rate_limiter):
    await state_manager.routing.save_queue_config(QueueConfig(name="queue1", max_concurrent=1))
    await state_manager.routing.save_queue_config(QueueConfig(name="queue2", max_concurrent=2))

    task_queues = ["queue1", "queue2"]
    current_tasks_by_queue = {
        "queue1": {ULID()},
        "queue2": {ULID()},
    }

    result = await rate_limiter.concurrency_limits(task_queues, current_tasks_by_queue)
    assert result == ["queue2"]


@pytest.mark.asyncio
async def test_concurrency_limits_max_concurrent_zero_is_unlimited(state_manager, rate_limiter):
    """max_concurrent=0 means unlimited, same as None -- not "block this queue"."""
    await state_manager.routing.save_queue_config(QueueConfig(name="queue1", max_concurrent=0))

    task_queues = ["queue1"]
    current_tasks_by_queue = {"queue1": {ULID(), ULID(), ULID()}}

    result = await rate_limiter.concurrency_limits(task_queues, current_tasks_by_queue)
    assert result == ["queue1"]


@pytest.mark.asyncio
async def test_concurrency_limits_empty_queues(state_manager, rate_limiter):
    await state_manager.routing.save_queue_config(QueueConfig(name="queue1", max_concurrent=1))
    await state_manager.routing.save_queue_config(QueueConfig(name="queue2", max_concurrent=1))

    task_queues = ["queue1", "queue2"]
    current_tasks_by_queue = defaultdict(set)

    result = await rate_limiter.concurrency_limits(task_queues, current_tasks_by_queue)
    assert set(result) == {"queue1", "queue2"}


# ── clean ─────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_clean_rate_limit_age(redis, state_manager_real_ta):
    """Test cleaning tasks from the rate limiter based on rate_limit_age."""
    state_manager = state_manager_real_ta
    await state_manager.routing.save_queue_config(QueueConfig(name="queue1"))
    await state_manager.routing.save_queue_config(QueueConfig(name="queue2"))
    await redis.zadd("rate-limiter:queue1", {ULID1.bytes: FROZEN_TIME.timestamp() - 3600})
    await redis.zadd("rate-limiter:queue2", {ULID2.bytes: FROZEN_TIME.timestamp() - 1800})

    with patch("datetime.datetime") as mock_datetime:
        mock_datetime.now.return_value = FROZEN_TIME
        await state_manager.clean(rate_limit_age=dt.timedelta(hours=1))

    queue1_tasks = await redis.zrange("rate-limiter:queue1", 0, -1)
    queue2_tasks = await redis.zrange("rate-limiter:queue2", 0, -1)
    assert queue1_tasks == []
    assert queue2_tasks == [ULID2.bytes]


@pytest.mark.asyncio
async def test_clean_dlq_age_removes_old_entries(redis, state_manager):
    """dlq_age removes DLQ index entries older than the cutoff."""
    await state_manager.routing.save_queue_config(QueueConfig(name="default"))
    old_task = Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.FAILED)
    recent_task = Task(id=ULID2, name="my_task", queue="default", status=TaskStatus.FAILED)
    await add_to_dlq(state_manager, old_task, FROZEN_TIME - dt.timedelta(days=8))
    await add_to_dlq(state_manager, recent_task, FROZEN_TIME - dt.timedelta(days=6))

    with patch("datetime.datetime") as mock_datetime:
        mock_datetime.now.return_value = FROZEN_TIME
        await state_manager.clean(dlq_age=dt.timedelta(days=7))

    assert await redis.zscore("dlq", ULID1.bytes) is None
    assert ULID1.bytes not in await redis.smembers("dlq-queue:default")
    assert await redis.zscore("dlq", ULID2.bytes) is not None


@pytest.mark.asyncio
async def test_clean_dlq_age_keeps_recent_entries(redis, state_manager):
    """dlq_age does not remove DLQ entries within the cutoff window."""
    await state_manager.routing.save_queue_config(QueueConfig(name="default"))
    task = Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.FAILED)
    await add_to_dlq(state_manager, task, FROZEN_TIME - dt.timedelta(days=6))

    with patch("datetime.datetime") as mock_datetime:
        mock_datetime.now.return_value = FROZEN_TIME
        await state_manager.clean(dlq_age=dt.timedelta(days=7))

    assert await redis.zscore("dlq", ULID1.bytes) is not None


def _without_task_module():
    """Patch the registry to know no user task, as in the Cleaner, which never imports the task module."""
    return patch.object(registry, "get_task_config", return_value=None)


async def _attach_config(sm, task_id, task_config):
    """Do to the stored task what the worker does at the start of an attempt: Task.attach_config."""
    task = await sm.task_state.get_task(task_id)
    task.attach_config(task_config)
    await sm.task_state.save_task(task)


@pytest.mark.asyncio
async def test_clean_stale_time_skips_terminal_tasks(redis, state_manager_real_ta):
    """A COMPLETED task with a stale heartbeat entry is NOT re-marked STALLED."""
    two_hours_ago = dt.datetime.now(dt.UTC) - dt.timedelta(hours=2)
    completed = Task(
        id=ULID1,
        name="my_task",
        queue="default",
        status=TaskStatus.COMPLETED,
        completed_at=two_hours_ago + dt.timedelta(minutes=30),
        heartbeat_at=two_hours_ago,
    )
    await state_manager_real_ta.task_state.save_task(completed)
    await redis.zadd("task-heartbeats:default", {ULID1.bytes: two_hours_ago.timestamp()})
    await state_manager_real_ta.routing.save_queue_config(QueueConfig(name="default"))

    stale_config = TaskConfig(
        name="my_task", function=dummy_fn, max_heartbeat_interval=dt.timedelta(minutes=5)
    )
    await _attach_config(state_manager_real_ta, ULID1, stale_config)
    with _without_task_module():
        await state_manager_real_ta.clean(stale_time=dt.timedelta(minutes=30))

    saved = await state_manager_real_ta.task_state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.COMPLETED


@pytest.mark.asyncio
async def test_clean_stale_time_skips_task_without_heartbeat_interval(redis, state_manager_real_ta):
    """A STARTED task carrying no max_heartbeat_interval is never stalled, however old its heartbeat."""
    two_hours_ago = dt.datetime.now(dt.UTC) - dt.timedelta(hours=2)
    started = Task(
        id=ULID1,
        name="my_task",
        queue="default",
        status=TaskStatus.STARTED,
        started_at=two_hours_ago,
        heartbeat_at=two_hours_ago,
    )
    await state_manager_real_ta.task_state.save_task(started)
    await redis.zadd("task-heartbeats:default", {ULID1.bytes: two_hours_ago.timestamp()})
    await state_manager_real_ta.routing.save_queue_config(QueueConfig(name="default"))

    await state_manager_real_ta.clean(stale_time=dt.timedelta(minutes=30))

    saved = await state_manager_real_ta.task_state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.STARTED


@pytest.mark.asyncio
async def test_clean_stale_time_removes_heartbeat_on_stall(redis, state_manager_real_ta):
    """When a STARTED task is marked STALLED, its heartbeat sorted-set entry is removed."""
    two_hours_ago = dt.datetime.now(dt.UTC) - dt.timedelta(hours=2)
    started = Task(
        id=ULID1,
        name="my_task",
        queue="default",
        status=TaskStatus.STARTED,
        started_at=two_hours_ago,
        heartbeat_at=two_hours_ago,
    )
    await state_manager_real_ta.task_state.save_task(started)
    await redis.zadd("task-heartbeats:default", {ULID1.bytes: two_hours_ago.timestamp()})
    await state_manager_real_ta.routing.save_queue_config(QueueConfig(name="default"))

    stale_config = TaskConfig(
        name="my_task", function=dummy_fn, max_heartbeat_interval=dt.timedelta(minutes=5)
    )
    await _attach_config(state_manager_real_ta, ULID1, stale_config)
    with _without_task_module():
        await state_manager_real_ta.clean(stale_time=dt.timedelta(minutes=30))

    saved = await state_manager_real_ta.task_state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.STALLED
    assert await redis.zscore("task-heartbeats:default", ULID1.bytes) is None


@pytest.mark.asyncio
async def test_clean_stale_time_publishes_stale_cancellation_and_counts_it(redis, state_manager_real_ta):
    """Marking a task STALLED publishes a stale cancellation and increments stale_cancellations_published."""
    two_hours_ago = dt.datetime.now(dt.UTC) - dt.timedelta(hours=2)
    started = Task(
        id=ULID1,
        name="my_task",
        queue="default",
        status=TaskStatus.STARTED,
        started_at=two_hours_ago,
        heartbeat_at=two_hours_ago,
    )
    await state_manager_real_ta.task_state.save_task(started)
    await redis.zadd("task-heartbeats:default", {ULID1.bytes: two_hours_ago.timestamp()})
    await state_manager_real_ta.routing.save_queue_config(QueueConfig(name="default"))

    stale_config = TaskConfig(
        name="my_task", function=dummy_fn, max_heartbeat_interval=dt.timedelta(minutes=5)
    )
    await _attach_config(state_manager_real_ta, ULID1, stale_config)
    with (
        _without_task_module(),
        patch.object(
            state_manager_real_ta.cancellation_bus, "publish_stale_cancellation", new=AsyncMock()
        ) as mock_publish,
        patch("jobbers.state_manager.stale_cancellations_published") as mock_counter,
    ):
        await state_manager_real_ta.clean(stale_time=dt.timedelta(minutes=30))

    mock_publish.assert_awaited_once_with(ULID1)
    mock_counter.add.assert_called_once_with(1, {"queue": "default", "task": "my_task", "version": 0})


@pytest.mark.asyncio
async def test_clean_stale_time_signals_live_worker_via_real_cancellation_bus(redis, state_manager_real_ta):
    """
    End-to-end: a live worker receives the Cleaner's stale cancellation over the real bus.

    The Cleaner's stale sweep publishes over the real cancellation bus, a worker's
    run_cancel_listener consumes it, and the registered monitor raises
    StaleTaskCancelledError -- while the persisted status stays STALLED and the
    heartbeat is removed exactly once. Exercises the atomicity/ordering-sensitive
    interaction between clean() and a live in-flight worker, per CLAUDE.md's rule that
    this needs a real backend, not just DummyTaskAdapter.
    """
    two_hours_ago = dt.datetime.now(dt.UTC) - dt.timedelta(hours=2)
    started = Task(
        id=ULID1,
        name="my_task",
        queue="default",
        status=TaskStatus.STARTED,
        started_at=two_hours_ago,
        heartbeat_at=two_hours_ago,
    )
    await state_manager_real_ta.task_state.save_task(started)
    await redis.zadd("task-heartbeats:default", {ULID1.bytes: two_hours_ago.timestamp()})
    await state_manager_real_ta.routing.save_queue_config(QueueConfig(name="default"))

    stale_config = TaskConfig(
        name="my_task", function=dummy_fn, max_heartbeat_interval=dt.timedelta(minutes=5)
    )

    listener = asyncio.create_task(state_manager_real_ta.run_cancel_listener())
    try:
        with state_manager_real_ta.cancel_event(ULID1):
            monitor = asyncio.create_task(state_manager_real_ta.monitor_task_cancellation(ULID1))
            await asyncio.sleep(0.05)  # let the listener subscribe

            await _attach_config(state_manager_real_ta, ULID1, stale_config)
            with _without_task_module():
                await state_manager_real_ta.clean(stale_time=dt.timedelta(minutes=30))

            with pytest.raises(StaleTaskCancelledError):
                await asyncio.wait_for(monitor, timeout=1.0)
    finally:
        listener.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await listener

    saved = await state_manager_real_ta.task_state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.STALLED
    assert await redis.zscore("task-heartbeats:default", ULID1.bytes) is None


@pytest.mark.asyncio
async def test_mark_task_stale_drops_write_when_task_resolved_during_race_window(
    redis, state_manager_real_ta
):
    """
    _mark_task_stale guards against the inverse race: a worker's own write lands between the Cleaner's snapshot and its STALLED write.

    A worker's CAS-guarded completion write lands between the Cleaner's stale-scan
    snapshot and the Cleaner's own STALLED write. The Cleaner's write must lose -- not
    silently overwrite a real COMPLETED result back to STALLED (and incorrectly DLQ it).
    """
    await state_manager_real_ta.task_state.save_task(
        Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.STARTED)
    )
    # A snapshot of the task the way clean()'s stale scan would have captured it, with
    # the local mutation to STALLED already applied (mirroring clean()'s own logic)
    # before the guarded write.
    snapshot = Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.STALLED)

    # Simulate a worker completing the task in the race window -- after the Cleaner's
    # scan but before the Cleaner's write -- via the same CAS-guarded save handle_success uses.
    completed = Task(
        id=ULID1, name="my_task", queue="default", status=TaskStatus.COMPLETED, results={"ok": True}
    )
    worker_applied = await state_manager_real_ta.task_state.save_task_if_status(completed, TaskStatus.STARTED)
    assert worker_applied is True

    applied = await state_manager_real_ta._mark_task_stale(
        snapshot, needs_dlq=True, now=dt.datetime.now(dt.UTC)
    )

    assert applied is False
    saved = await state_manager_real_ta.task_state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.COMPLETED
    assert saved.results == {"ok": True}
    assert await state_manager_real_ta.dead_queue.get_by_ids([str(ULID1)]) == []


@pytest.mark.asyncio
async def test_clean_stale_time_stalled_dag_task_leaves_run_open(redis, state_manager_real_ta):
    """
    A stale-heartbeat DAG task is marked STALLED but never closes out of DAG_RUN_PENDING.

    Regression test: an earlier version of this Cleaner path called
    close_dag_run_task_and_sweep for newly-stalled tasks, which would delete this
    task (its own cleanup_on matches STALLED) once it looked like the run's last
    pending task. A STALLED task never calls generate_callbacks(), so its
    FanInCallback/DynamicFanOutCallback never fires and the DAG can't complete on
    its own — the run must stay open (fan-in tracking and sibling records
    preserved for a resume) instead of being swept away as if it had
    completed normally.

    The stall is still recorded against the run as a failure, as finalize_dag_run_task
    would have done had the worker survived: otherwise the run reports ``running``
    forever, clean_dag_runs (which keeps running runs) never ages it out, and resume's
    per-stuck-task reconcile undoes an increment that was never made.
    """
    two_hours_ago = dt.datetime.now(dt.UTC) - dt.timedelta(hours=2)
    dag_run_id = ULID()
    started = Task(
        id=ULID1,
        name="my_task",
        queue="default",
        status=TaskStatus.STARTED,
        started_at=two_hours_ago,
        heartbeat_at=two_hours_ago,
        dag_run_id=dag_run_id,
        submitted_at=two_hours_ago,
    )
    await state_manager_real_ta.task_submit.submit_task(task=started)
    await redis.zadd("task-heartbeats:default", {ULID1.bytes: two_hours_ago.timestamp()})
    await state_manager_real_ta.routing.save_queue_config(QueueConfig(name="default"))

    stale_config = TaskConfig(
        name="my_task",
        function=dummy_fn,
        max_heartbeat_interval=dt.timedelta(minutes=5),
        cleanup_on=frozenset({TaskStatus.STALLED}),
    )
    await _attach_config(state_manager_real_ta, ULID1, stale_config)
    with _without_task_module():
        await state_manager_real_ta.clean(stale_time=dt.timedelta(minutes=30))

    saved = await state_manager_real_ta.task_state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.STALLED
    run = await state_manager_real_ta.get_dag_run(dag_run_id)
    assert run is not None
    assert run.status == DagRunStatus.FAILED
    # Never closed out of DAG_RUN_PENDING: close_dag_run_task still finds it
    # pending and decrements successfully, instead of reporting -1 (already closed).
    assert await state_manager_real_ta.close_dag_run_task(dag_run_id, ULID1) == 0


@pytest.mark.asyncio
async def test_clean_stale_time_stalled_task_with_dlq_policy_moves_to_dlq(redis, state_manager_real_ta):
    """A stale-heartbeat task with dead_letter_policy=SAVE is marked STALLED and sent to the DLQ."""
    two_hours_ago = dt.datetime.now(dt.UTC) - dt.timedelta(hours=2)
    started = Task(
        id=ULID1,
        name="my_task",
        queue="default",
        status=TaskStatus.STARTED,
        started_at=two_hours_ago,
        heartbeat_at=two_hours_ago,
        submitted_at=two_hours_ago,
    )
    await state_manager_real_ta.task_submit.submit_task(task=started)
    await redis.zadd("task-heartbeats:default", {ULID1.bytes: two_hours_ago.timestamp()})
    await state_manager_real_ta.routing.save_queue_config(QueueConfig(name="default"))

    stale_config = TaskConfig(
        name="my_task",
        function=dummy_fn,
        max_heartbeat_interval=dt.timedelta(minutes=5),
        dead_letter_policy=DeadLetterPolicy.SAVE,
    )
    await _attach_config(state_manager_real_ta, ULID1, stale_config)
    with _without_task_module():
        await state_manager_real_ta.clean(stale_time=dt.timedelta(minutes=30))

    saved = await state_manager_real_ta.task_state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.STALLED
    dlq = await state_manager_real_ta.dead_queue.get_by_ids([str(ULID1)])
    assert len(dlq) == 1
    assert dlq[0].id == ULID1


@pytest.mark.asyncio
async def test_clean_stale_time_stalled_task_without_dlq_policy_skips_dlq(redis, state_manager_real_ta):
    """A stale-heartbeat task with the default (NONE) dead_letter_policy is not sent to the DLQ."""
    two_hours_ago = dt.datetime.now(dt.UTC) - dt.timedelta(hours=2)
    started = Task(
        id=ULID1,
        name="my_task",
        queue="default",
        status=TaskStatus.STARTED,
        started_at=two_hours_ago,
        heartbeat_at=two_hours_ago,
        submitted_at=two_hours_ago,
    )
    await state_manager_real_ta.task_submit.submit_task(task=started)
    await redis.zadd("task-heartbeats:default", {ULID1.bytes: two_hours_ago.timestamp()})
    await state_manager_real_ta.routing.save_queue_config(QueueConfig(name="default"))

    stale_config = TaskConfig(
        name="my_task", function=dummy_fn, max_heartbeat_interval=dt.timedelta(minutes=5)
    )
    await _attach_config(state_manager_real_ta, ULID1, stale_config)
    with _without_task_module():
        await state_manager_real_ta.clean(stale_time=dt.timedelta(minutes=30))

    saved = await state_manager_real_ta.task_state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.STALLED
    assert await state_manager_real_ta.dead_queue.get_by_ids([str(ULID1)]) == []


@pytest.mark.asyncio
async def test_clean_stale_time_stalled_task_with_dlq_policy_saga_mode(saga_state_manager):
    """Same DLQ-on-stall behavior holds in saga mode (non-atomic task-state backend)."""
    two_hours_ago = dt.datetime.now(dt.UTC) - dt.timedelta(hours=2)
    started = Task(
        id=ULID1,
        name="my_task",
        queue="default",
        status=TaskStatus.STARTED,
        started_at=two_hours_ago,
        heartbeat_at=two_hours_ago,
    )
    await saga_state_manager.task_state.save_task(started)
    await saga_state_manager.task_state.update_task_heartbeat(started)
    await saga_state_manager.routing.save_queue_config(QueueConfig(name="default"))

    stale_config = TaskConfig(
        name="my_task",
        function=dummy_fn,
        max_heartbeat_interval=dt.timedelta(minutes=5),
        dead_letter_policy=DeadLetterPolicy.SAVE,
    )
    await _attach_config(saga_state_manager, ULID1, stale_config)
    with _without_task_module():
        await saga_state_manager.clean(stale_time=dt.timedelta(minutes=30))

    saved = await saga_state_manager.task_state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.STALLED
    dlq = await saga_state_manager.dead_queue.get_by_ids([str(ULID1)])
    assert len(dlq) == 1
    assert dlq[0].id == ULID1


# ── close_dag_run_task_and_sweep / sweep_dag_run ──────────────────────────────


@pytest.mark.asyncio
async def test_close_dag_run_task_and_sweep_waits_when_siblings_pending(state_manager_real_ta):
    """Remaining > 0 must not trigger a sweep — the still-pending sibling is untouched."""
    dag_run_id = ULID()
    task_a = Task(
        id=ULID1,
        name="my_task",
        version=1,
        status=TaskStatus.COMPLETED,
        queue="default",
        dag_run_id=dag_run_id,
        submitted_at=FROZEN_TIME,
    )
    task_b = Task(
        id=ULID2,
        name="my_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        queue="default",
        dag_run_id=dag_run_id,
        submitted_at=FROZEN_TIME,
    )
    await state_manager_real_ta.task_submit.submit_task(task=task_a)
    await state_manager_real_ta.task_submit.submit_task(task=task_b)

    cleanup_config = TaskConfig(
        name="my_task", function=dummy_fn, cleanup_on=frozenset({TaskStatus.COMPLETED})
    )
    with patch.object(registry, "get_task_config", return_value=cleanup_config):
        await state_manager_real_ta.close_dag_run_task_and_sweep(task_a)

    assert await state_manager_real_ta.task_state.task_exists(ULID1)


@pytest.mark.asyncio
async def test_close_dag_run_task_and_sweep_deletes_terminal_siblings_when_run_closes(state_manager_real_ta):
    """When the last sibling closes, the sweep deletes every sibling whose status matches its cleanup_on."""
    dag_run_id = ULID()
    task_a = Task(
        id=ULID1,
        name="my_task",
        version=1,
        status=TaskStatus.COMPLETED,
        queue="default",
        dag_run_id=dag_run_id,
        submitted_at=FROZEN_TIME,
    )
    task_b = Task(
        id=ULID2,
        name="my_task",
        version=1,
        status=TaskStatus.FAILED,
        queue="default",
        dag_run_id=dag_run_id,
        submitted_at=FROZEN_TIME,
    )
    await state_manager_real_ta.task_submit.submit_task(task=task_a)
    await state_manager_real_ta.task_submit.submit_task(task=task_b)

    cleanup_config = TaskConfig(
        name="my_task", function=dummy_fn, cleanup_on=frozenset({TaskStatus.COMPLETED, TaskStatus.FAILED})
    )
    with patch.object(registry, "get_task_config", return_value=cleanup_config):
        await state_manager_real_ta.close_dag_run_task_and_sweep(task_a)
        await state_manager_real_ta.close_dag_run_task_and_sweep(task_b)

    assert not await state_manager_real_ta.task_state.task_exists(ULID1)
    assert not await state_manager_real_ta.task_state.task_exists(ULID2)


@pytest.mark.asyncio
async def test_sweep_dag_run_orphaned_index_falls_back_to_fallback_task(state_manager_real_ta):
    """
    An orphaned run index still cleans up the task that triggered the call, per its own cleanup_on.

    Regression test: _sweep_dag_run used to just return when get_dag_run() found
    nothing (e.g. clean_dag_runs concurrently swept the run's index), leaving the
    completing task stuck instead of being reclaimed immediately.
    """
    dag_run_id = ULID()  # never registered via submit_task, so get_dag_run() -> None
    task = Task(
        id=ULID1,
        name="my_task",
        version=1,
        status=TaskStatus.COMPLETED,
        queue="default",
        dag_run_id=dag_run_id,
        submitted_at=FROZEN_TIME,
    )
    await state_manager_real_ta.task_state.save_task(task)

    cleanup_config = TaskConfig(
        name="my_task", function=dummy_fn, cleanup_on=frozenset({TaskStatus.COMPLETED})
    )
    with patch.object(registry, "get_task_config", return_value=cleanup_config):
        await state_manager_real_ta.sweep_dag_run(dag_run_id, fallback_task=task)

    assert not await state_manager_real_ta.task_state.task_exists(ULID1)


@pytest.mark.asyncio
async def test_sweep_dag_run_orphaned_index_skips_fallback_when_status_not_in_cleanup_on(
    state_manager_real_ta,
):
    """Orphaned run index + fallback_task whose status doesn't match cleanup_on -> no deletion."""
    dag_run_id = ULID()
    task = Task(
        id=ULID1,
        name="my_task",
        version=1,
        status=TaskStatus.COMPLETED,
        queue="default",
        dag_run_id=dag_run_id,
        submitted_at=FROZEN_TIME,
    )
    await state_manager_real_ta.task_state.save_task(task)

    cleanup_config = TaskConfig(name="my_task", function=dummy_fn, cleanup_on=frozenset({TaskStatus.FAILED}))
    with patch.object(registry, "get_task_config", return_value=cleanup_config):
        await state_manager_real_ta.sweep_dag_run(dag_run_id, fallback_task=task)

    assert await state_manager_real_ta.task_state.task_exists(ULID1)


@pytest.mark.asyncio
async def test_sweep_dag_run_orphaned_index_no_fallback_task_is_noop(state_manager_real_ta):
    """Orphaned run index with no fallback_task is a plain no-op (no error)."""
    dag_run_id = ULID()
    await state_manager_real_ta.sweep_dag_run(dag_run_id)


# ── finalize_dag_run_task ───────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_finalize_dag_run_task_uses_pipelined_path_when_atomic_dag_run_available(state_manager_real_ta):
    """
    Sanity check for the fixture used by the tests below.

    state_manager_real_ta's RedisTaskState implements AtomicDagRunProtocol, so
    finalize_dag_run_task takes the pipelined record+close round trip.
    """
    assert state_manager_real_ta._atomic_dag_run is not None


@pytest.mark.asyncio
async def test_finalize_dag_run_task_completes_run_only_after_last_task(state_manager_real_ta):
    """Pipelined path: a 2-task run reaches 'complete' only once both tasks have finalized."""
    dag_run_id = ULID()
    task_a = Task(
        id=ULID1,
        name="my_task",
        version=1,
        status=TaskStatus.COMPLETED,
        queue="default",
        dag_run_id=dag_run_id,
        submitted_at=FROZEN_TIME,
    )
    task_b = Task(
        id=ULID2,
        name="my_task",
        version=1,
        status=TaskStatus.COMPLETED,
        queue="default",
        dag_run_id=dag_run_id,
        submitted_at=FROZEN_TIME,
    )
    await state_manager_real_ta.task_submit.submit_task(task=task_a)
    await state_manager_real_ta.task_submit.submit_task(task=task_b)

    cleanup_config = TaskConfig(name="my_task", function=dummy_fn)
    with patch.object(registry, "get_task_config", return_value=cleanup_config):
        await state_manager_real_ta.finalize_dag_run_task(task_a)
        run = await state_manager_real_ta.get_dag_run(dag_run_id)
        assert run is not None
        assert run.status.value == "running"

        await state_manager_real_ta.finalize_dag_run_task(task_b)
        run = await state_manager_real_ta.get_dag_run(dag_run_id)
        assert run is not None
        assert run.status.value == "complete"


@pytest.mark.asyncio
async def test_finalize_dag_run_task_stuck_status_records_but_never_closes(state_manager_real_ta):
    """
    A FAILED task's outcome is recorded by its write, and it never closes out of the pending set.

    finalize_dag_run_task records nothing for a stuck task: fail_task already did, in the
    same transaction as the FAILED write, and only because that write applied.
    """
    sm = state_manager_real_ta
    dag_run_id = ULID()
    task = Task(
        id=ULID1,
        name="my_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        queue="default",
        dag_run_id=dag_run_id,
        submitted_at=FROZEN_TIME,
    )
    await sm.task_submit.submit_task(task=task)
    task.set_status(TaskStatus.STARTED)
    await sm.task_state.save_task(task)

    task.set_status(TaskStatus.FAILED)
    await sm.finalize_dag_run_task(task)
    run = await sm.get_dag_run(dag_run_id)
    assert run is not None
    assert run.status.value == "running", "finalize alone records no stuck outcome"

    assert await sm.fail_task(task)
    await sm.finalize_dag_run_task(task)

    run = await sm.get_dag_run(dag_run_id)
    assert run is not None
    assert run.status.value == "failed"
    # Never closed out of DAG_RUN_PENDING: close_dag_run_task still finds it pending.
    assert await state_manager_real_ta.close_dag_run_task(dag_run_id, ULID1) == 0


@pytest.mark.asyncio
async def test_finalize_dag_run_task_sequential_fallback_matches_pipelined_result(state_manager_real_ta):
    """
    Sequential fallback (no AtomicDagRunProtocol) reaches the same end state as the pipelined path.

    With _atomic_dag_run forced off, finalize_dag_run_task falls back to two
    sequential calls: record_dag_run_task_terminal then close_dag_run_task_and_sweep.
    """
    state_manager_real_ta._atomic_dag_run = None

    dag_run_id = ULID()
    task_a = Task(
        id=ULID1,
        name="my_task",
        version=1,
        status=TaskStatus.COMPLETED,
        queue="default",
        dag_run_id=dag_run_id,
        submitted_at=FROZEN_TIME,
    )
    task_b = Task(
        id=ULID2,
        name="my_task",
        version=1,
        status=TaskStatus.COMPLETED,
        queue="default",
        dag_run_id=dag_run_id,
        submitted_at=FROZEN_TIME,
    )
    await state_manager_real_ta.task_submit.submit_task(task=task_a)
    await state_manager_real_ta.task_submit.submit_task(task=task_b)

    cleanup_config = TaskConfig(name="my_task", function=dummy_fn)
    with patch.object(registry, "get_task_config", return_value=cleanup_config):
        await state_manager_real_ta.finalize_dag_run_task(task_a)
        run = await state_manager_real_ta.get_dag_run(dag_run_id)
        assert run is not None
        assert run.status.value == "running"

        await state_manager_real_ta.finalize_dag_run_task(task_b)
        run = await state_manager_real_ta.get_dag_run(dag_run_id)
        assert run is not None
        assert run.status.value == "complete"


# ── fail_task ─────────────────────────────────────────────────────────────────


async def dummy_fn():  # pragma: no cover
    pass


def make_task_config(dead_letter_policy: DeadLetterPolicy = DeadLetterPolicy.NONE) -> TaskConfig:
    return TaskConfig(name="my_task", function=dummy_fn, dead_letter_policy=dead_letter_policy)


@pytest.mark.asyncio
async def test_fail_task_no_dlq_writes_redis_only(redis, state_manager):
    """fail_task with NONE policy updates Redis but does not touch the DLQ."""
    await state_manager.task_state.save_task(
        Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.STARTED)
    )
    task = Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.FAILED)
    task.task_config = make_task_config(DeadLetterPolicy.NONE)

    await state_manager.fail_task(task)

    saved = await state_manager.task_state.get_task(ULID1)
    assert saved.status == TaskStatus.FAILED
    assert await state_manager.dead_queue.get_by_ids([str(ULID1)]) == []


@pytest.mark.asyncio
async def test_fail_task_with_dlq_writes_both_stores(redis, state_manager):
    """fail_task with SAVE policy updates Redis and writes to the DLQ."""
    await state_manager.task_state.save_task(
        Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.STARTED)
    )
    task = Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.FAILED, errors=["oops"])
    task.task_config = make_task_config(DeadLetterPolicy.SAVE)

    await state_manager.fail_task(task)

    saved = await state_manager.task_state.get_task(ULID1)
    assert saved.status == TaskStatus.FAILED
    dlq = await state_manager.dead_queue.get_by_ids([str(ULID1)])
    assert len(dlq) == 1
    assert dlq[0].id == ULID1


@pytest.mark.asyncio
async def test_fail_task_drops_write_and_dlq_add_when_marked_stale_meanwhile(redis, state_manager_real_ta):
    """
    fail_task's atomic+DLQ branch is CAS-guarded against a Cleaner-marked-stale task.

    If the Cleaner already marked the task STALLED, the write and the DLQ add are both
    dropped rather than applied. Exercises atomic_save_if_status's stage_extra path
    against a real WATCH/MULTI backend, per CLAUDE.md's rule that atomicity-sensitive
    interactions need a real backend, not a DummyTaskAdapter.
    """
    await state_manager_real_ta.task_state.save_task(
        Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.STARTED)
    )
    # Simulate the Cleaner marking the task STALLED while a worker is still computing a result.
    marked_stale = await state_manager_real_ta.task_state.compare_and_set_status(
        ULID1, TaskStatus.STARTED, TaskStatus.STALLED
    )
    assert marked_stale is True

    stale_copy = Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.FAILED, errors=["oops"])
    stale_copy.task_config = make_task_config(DeadLetterPolicy.SAVE)

    with patch("jobbers.state_manager.tasks_completed_after_stale") as mock_counter:
        await state_manager_real_ta.fail_task(stale_copy)

    saved = await state_manager_real_ta.task_state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.STALLED
    assert await state_manager_real_ta.dead_queue.get_by_ids([str(ULID1)]) == []
    mock_counter.add.assert_called_once_with(1, {"queue": "default", "task": "my_task"})


# ── resubmit_dead_tasks ───────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_resubmit_dead_tasks_requeues_and_clears_dlq(redis, state_manager):
    """All tasks are enqueued in Redis and removed from the DLQ."""
    task1 = Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.FAILED, errors=["e1"])
    task2 = Task(id=ULID2, name="my_task", queue="default", status=TaskStatus.FAILED, errors=["e2"])
    await state_manager.task_state.save_task(task1)
    await state_manager.task_state.save_task(task2)
    await add_to_dlq(state_manager, task1, FROZEN_TIME)
    await add_to_dlq(state_manager, task2, FROZEN_TIME)

    await state_manager.resubmit_dead_tasks([task1, task2])

    queue_members = await redis.zrange("task-queues:default", 0, -1)
    assert bytes(ULID1) in queue_members
    assert bytes(ULID2) in queue_members
    assert await state_manager.dead_queue.get_by_ids([str(ULID1), str(ULID2)]) == []


@pytest.mark.asyncio
async def test_resubmit_dead_tasks_is_idempotent(redis, state_manager):
    """Re-running resubmit for a task already in Redis does not raise and clears the DLQ."""
    task = Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.FAILED, errors=["e1"])
    await state_manager.task_state.save_task(task)
    await add_to_dlq(state_manager, task, FROZEN_TIME)

    await state_manager.resubmit_dead_tasks([task])

    task2 = Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.FAILED, errors=["e1"])
    await add_to_dlq(state_manager, task2, FROZEN_TIME)
    await state_manager.resubmit_dead_tasks([task2])

    queue_members = await redis.zrange("task-queues:default", 0, -1)
    assert bytes(ULID1) in queue_members
    assert await state_manager.dead_queue.get_by_ids([str(ULID1)]) == []


# ── dispatch_scheduled_task ───────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_dispatch_scheduled_task(redis, state_manager):
    """dispatch_scheduled_task moves a due task from the scheduler into its Redis queue."""
    task = Task(id=ULID1, name="retry_task", queue="default", status=TaskStatus.SUBMITTED, retry_attempt=1)
    run_at = dt.datetime(2020, 1, 1, tzinfo=dt.UTC)
    await state_manager.task_state.save_task(task)
    await schedule(state_manager, task, run_at)

    due = await state_manager.task_scheduler.next_due(["default"])
    assert due is not None
    await state_manager.dispatch_scheduled_task(due)

    queue_members = await redis.zrange("task-queues:default", 0, -1)
    assert bytes(ULID1) in queue_members
    assert await state_manager.task_scheduler.next_due(["default"]) is None


@pytest.mark.asyncio
async def test_dispatch_scheduled_task_skips_cancelled(redis, state_manager):
    """dispatch_scheduled_task does not re-enqueue a task that was cancelled after scheduler acquisition."""
    cancelled = Task(
        id=ULID1, name="retry_task", queue="default", status=TaskStatus.CANCELLED, retry_attempt=1
    )
    await state_manager.task_state.save_task(cancelled)

    stale = Task(id=ULID1, name="retry_task", queue="default", status=TaskStatus.SCHEDULED, retry_attempt=1)
    await state_manager.dispatch_scheduled_task(stale)

    queue_members = await redis.zrange("task-queues:default", 0, -1)
    assert bytes(ULID1) not in queue_members
    saved = await state_manager.task_state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.CANCELLED


@pytest.mark.asyncio
async def test_dispatch_scheduled_task_skips_cancelled_task(redis, state_manager):
    """dispatch_scheduled_task silently skips tasks that are already CANCELLED."""
    task = Task(id=ULID1, name="t", version=1, queue="default", status=TaskStatus.CANCELLED)
    await state_manager.task_state.save_task(task)

    result = await state_manager.dispatch_scheduled_task(task)

    assert result is task
    members = await redis.zrange("task-queues:default", 0, -1)
    assert bytes(ULID1) not in members


# ── schedule_retry_task / dispatch recovery ───────────────────────────────────


@pytest.mark.asyncio
async def test_schedule_retry_task_self_heals_via_dispatch(redis, state_manager):
    """If save_task was missed (crash), the scheduler dispatch recovers by re-enqueueing."""
    task = Task(id=ULID1, name="retry_task", queue="default", status=TaskStatus.STARTED, retry_attempt=1)
    run_at = FROZEN_TIME

    await state_manager.task_state.save_task(task)
    await schedule(state_manager, task, run_at)

    due = await state_manager.task_scheduler.next_due(["default"])
    assert due is not None
    await state_manager.dispatch_scheduled_task(due)

    queue_members = await redis.zrange("task-queues:default", 0, -1)
    assert bytes(ULID1) in queue_members
    assert await state_manager.task_scheduler.next_due(["default"]) is None


@pytest.mark.asyncio
async def test_dispatch_acquired_record_not_requeued(redis, state_manager):
    """A task removed from the schedule by next_due is not returned on a subsequent call."""
    task = Task(id=ULID1, name="retry_task", queue="default", status=TaskStatus.SUBMITTED, retry_attempt=1)
    run_at = FROZEN_TIME

    await state_manager.task_state.save_task(task)
    await schedule(state_manager, task, run_at)
    await state_manager.task_scheduler.next_due(["default"])

    assert await state_manager.task_scheduler.next_due(["default"]) is None


# ── request_task_cancellation ─────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_cancel_scheduled_task(redis, state_manager):
    """Cancelling a SCHEDULED task removes it from the scheduler and marks it CANCELLED in Redis."""
    task = Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.SCHEDULED, retry_attempt=1)
    run_at = FROZEN_TIME + dt.timedelta(hours=1)
    await schedule(state_manager, task, run_at)
    await state_manager.save_task(task)

    result = await state_manager.request_task_cancellation(ULID1)

    assert result is not None
    assert result.status == TaskStatus.CANCELLED
    assert await state_manager.task_scheduler.next_due(["default"]) is None
    saved = await state_manager.task_state.get_task(ULID1)
    assert saved.status == TaskStatus.CANCELLED


@pytest.mark.asyncio
async def test_request_task_cancellation_returns_none_for_missing_task(state_manager):
    """request_task_cancellation returns None when the task does not exist."""
    result = await state_manager.request_task_cancellation(ULID1)
    assert result is None


@pytest.mark.asyncio
async def test_cancel_submitted_task(redis, state_manager):
    """Cancelling a SUBMITTED task removes it from the queue and marks it CANCELLED."""
    task = Task(
        id=ULID1, name="my_task", queue="default", status=TaskStatus.SUBMITTED, submitted_at=FROZEN_TIME
    )
    pipe = state_manager.task_state.pipeline()
    state_manager.task_state.stage_requeue(pipe, task)
    await pipe.execute()
    await state_manager.task_state.save_task(task)

    result = await state_manager.request_task_cancellation(ULID1)

    assert result is not None
    assert result.status == TaskStatus.CANCELLED
    members = await redis.zrange("task-queues:default", 0, -1)
    assert bytes(ULID1) not in members
    saved = await state_manager.task_state.get_task(ULID1)
    assert saved.status == TaskStatus.CANCELLED


@pytest.mark.asyncio
async def test_cancel_started_task_publishes_message(state_manager):
    """Cancelling a STARTED task signals the cancel event via the shared pubsub channel."""
    task = Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.STARTED)
    await state_manager.task_state.save_task(task)

    with state_manager.cancel_event(ULID1):
        cancel_listener = asyncio.create_task(state_manager.run_cancel_listener())
        monitor = asyncio.create_task(state_manager.monitor_task_cancellation(ULID1))
        await asyncio.sleep(0.05)  # let the listener subscribe
        result = await state_manager.request_task_cancellation(ULID1)

        assert result is not None
        assert result.status == TaskStatus.STARTED  # status unchanged — worker handles it
        with pytest.raises(UserCancellationError):
            await asyncio.wait_for(monitor, timeout=1.0)

        cancel_listener.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await cancel_listener


@pytest.mark.asyncio
async def test_cancel_terminal_task_raises(state_manager):
    """Cancelling a task in a terminal status raises TaskException."""
    task = Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.COMPLETED)
    await state_manager.task_state.save_task(task)

    with pytest.raises(TaskException, match="cannot be cancelled"):
        await state_manager.request_task_cancellation(ULID1)


# ── request_dag_cancellation ───────────────────────────────────────────────────
#
# Uses state_manager_real_ta (real RedisTaskState/RedisTaskSubmit via FakeRedis)
# rather than the Dummy-backed `state_manager` fixture: get_dag_run is not
# implemented on DummyTaskState (see tests/conftest.py), and per CLAUDE.md this
# dispatch-adjacent, race-prone path needs a real-backend test regardless.


@pytest.mark.asyncio
async def test_request_dag_cancellation_returns_none_for_unknown_run(state_manager_real_ta):
    """request_dag_cancellation returns None when the DAG run has never been registered."""
    result = await state_manager_real_ta.request_dag_cancellation(ULID())
    assert result is None


@pytest.mark.asyncio
async def test_request_dag_cancellation_sweeps_every_status_bucket(state_manager_real_ta):
    """
    A single sweep correctly buckets SCHEDULED/SUBMITTED/STARTED/already-terminal tasks.

    SCHEDULED and SUBMITTED tasks are cancelled immediately; STARTED is left for the
    trailing broadcast; already-terminal (COMPLETED) tasks are counted but untouched.
    """
    dag_run_id = ULID()
    scheduled_id, submitted_id, started_id, completed_id = ULID(), ULID(), ULID(), ULID()
    run_at = FROZEN_TIME + dt.timedelta(hours=1)

    scheduled_task = Task(
        id=scheduled_id, name="my_task", queue="default", dag_run_id=dag_run_id, status=TaskStatus.SUBMITTED
    )
    await state_manager_real_ta.submit_task(scheduled_task)
    scheduled_task.set_status(TaskStatus.SCHEDULED)
    await state_manager_real_ta.task_scheduler.add(scheduled_task, run_at)
    await state_manager_real_ta.task_state.save_task(scheduled_task)

    submitted_task = Task(
        id=submitted_id, name="my_task", queue="default", dag_run_id=dag_run_id, status=TaskStatus.SUBMITTED
    )
    await state_manager_real_ta.submit_task(submitted_task)

    started_task = Task(
        id=started_id, name="my_task", queue="default", dag_run_id=dag_run_id, status=TaskStatus.SUBMITTED
    )
    await state_manager_real_ta.submit_task(started_task)
    started_task.set_status(TaskStatus.STARTED)
    await state_manager_real_ta.task_state.save_task(started_task)

    completed_task = Task(
        id=completed_id, name="my_task", queue="default", dag_run_id=dag_run_id, status=TaskStatus.SUBMITTED
    )
    await state_manager_real_ta.submit_task(completed_task)
    completed_task.set_status(TaskStatus.COMPLETED)
    await state_manager_real_ta.task_state.save_task(completed_task)

    result = await state_manager_real_ta.request_dag_cancellation(dag_run_id)

    assert result is not None
    assert result.already_terminal == 1
    assert result.cancelled_immediately == 2
    assert result.signalled_running == 1
    assert {(t.task_id, t.status) for t in result.tasks} == {
        (scheduled_id, "cancelled"),
        (submitted_id, "cancelled"),
        (started_id, "signalled"),
        (completed_id, "already_terminal"),
    }

    assert (await state_manager_real_ta.task_state.get_task(scheduled_id)).status == TaskStatus.CANCELLED
    assert (await state_manager_real_ta.task_state.get_task(submitted_id)).status == TaskStatus.CANCELLED
    # STARTED tasks are only signalled here, not directly transitioned.
    assert (await state_manager_real_ta.task_state.get_task(started_id)).status == TaskStatus.STARTED
    assert (await state_manager_real_ta.task_state.get_task(completed_id)).status == TaskStatus.COMPLETED
    assert await state_manager_real_ta.task_scheduler.next_due(["default"]) is None
    assert await state_manager_real_ta.is_dag_run_cancelling(dag_run_id) is True
    # started_id is still STARTED (unresolved) -- the run isn't fully settled yet.
    run_after = await state_manager_real_ta.get_dag_run(dag_run_id)
    assert run_after.status == DagRunStatus.CANCELLING


@pytest.mark.asyncio
async def test_request_dag_cancellation_settles_run_status_to_cancelled(state_manager_real_ta):
    """
    get_dag_run reports CANCELLED (not stuck at CANCELLING) once the sweep is the only work left.

    Regression test: the SCHEDULED/SUBMITTED/UNSUBMITTED branch cancels tasks
    directly, bypassing TaskProcessor -- which is what normally calls
    finalize_dag_run_task -> record_dag_run_task_terminal on a terminal
    transition. Without an equivalent call here, the run's completed/failed
    counters would never reach len(task_ids), and get_dag_run's CANCELLING-vs-
    CANCELLED derivation (state_manager.py's request_dag_cancellation docstring)
    would report CANCELLING forever even after every task has actually stopped.
    """
    dag_run_id = ULID()
    task_a = Task(
        id=ULID1, name="my_task", queue="default", dag_run_id=dag_run_id, status=TaskStatus.SUBMITTED
    )
    task_b = Task(
        id=ULID2, name="my_task", queue="default", dag_run_id=dag_run_id, status=TaskStatus.SUBMITTED
    )
    await state_manager_real_ta.submit_task(task_a)
    await state_manager_real_ta.submit_task(task_b)

    await state_manager_real_ta.request_dag_cancellation(dag_run_id)

    run = await state_manager_real_ta.get_dag_run(dag_run_id)
    assert run is not None
    assert run.status == DagRunStatus.CANCELLED


@pytest.mark.asyncio
async def test_request_dag_cancellation_signals_all_started_tasks_via_one_broadcast(state_manager_real_ta):
    """
    N concurrently-STARTED tasks in one DAG run are all cancelled via a single broadcast.

    This is the core noise-avoidance property of DAG cancellation (see
    "Cancelling DAG runs" in docs/interacting-with-dags.md): publish_dag_cancellation is called exactly
    once regardless of how many STARTED tasks the run has, and every worker-local
    cancel_event for that run fires off that one message.
    """
    dag_run_id = ULID()
    task_ids = [ULID() for _ in range(5)]
    for tid in task_ids:
        task = Task(
            id=tid, name="my_task", queue="default", dag_run_id=dag_run_id, status=TaskStatus.SUBMITTED
        )
        await state_manager_real_ta.submit_task(task)
        task.set_status(TaskStatus.STARTED)
        await state_manager_real_ta.task_state.save_task(task)

    with contextlib.ExitStack() as stack:
        for tid in task_ids:
            stack.enter_context(state_manager_real_ta.cancel_event(tid, dag_run_id))

        cancel_listener = asyncio.create_task(state_manager_real_ta.run_cancel_listener())
        await asyncio.sleep(0.05)  # let the listener subscribe

        with patch.object(
            state_manager_real_ta.cancellation_bus,
            "publish_dag_cancellation",
            wraps=state_manager_real_ta.cancellation_bus.publish_dag_cancellation,
        ) as mock_publish:
            result = await state_manager_real_ta.request_dag_cancellation(dag_run_id)
            await asyncio.sleep(0.1)  # let the listener process the one broadcast

        assert result is not None
        assert result.signalled_running == 5
        mock_publish.assert_awaited_once_with(dag_run_id)
        assert all(state_manager_real_ta._cancel_events[tid].event.is_set() for tid in task_ids)

        cancel_listener.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await cancel_listener


@pytest.mark.asyncio
async def test_request_dag_cancellation_no_broadcast_when_nothing_started(state_manager_real_ta):
    """No pub/sub message is published when the run has no STARTED tasks to signal."""
    dag_run_id = ULID()
    task = Task(id=ULID1, name="my_task", queue="default", dag_run_id=dag_run_id, status=TaskStatus.SUBMITTED)
    await state_manager_real_ta.submit_task(task)

    with patch.object(
        state_manager_real_ta.cancellation_bus, "publish_dag_cancellation", new_callable=AsyncMock
    ) as mock_publish:
        result = await state_manager_real_ta.request_dag_cancellation(dag_run_id)

    assert result is not None
    assert result.signalled_running == 0
    mock_publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_mark_and_is_dag_run_cancelling_proxy(state_manager_real_ta):
    """mark_dag_run_cancelling/is_dag_run_cancelling proxy through to the task_state adapter."""
    dag_run_id = ULID()
    task = Task(id=ULID1, name="my_task", queue="default", dag_run_id=dag_run_id, status=TaskStatus.SUBMITTED)
    await state_manager_real_ta.submit_task(task)

    assert await state_manager_real_ta.is_dag_run_cancelling(dag_run_id) is False
    await state_manager_real_ta.mark_dag_run_cancelling(dag_run_id)
    assert await state_manager_real_ta.is_dag_run_cancelling(dag_run_id) is True


# ── can_resume_dag_run / resume_dag_run ────────────────────────────────────────
#
# Uses state_manager_real_ta for the same reason as request_dag_cancellation's
# tests: get_dag_run/fan-in tracking aren't implemented on DummyTaskState, and
# per CLAUDE.md this dispatch-adjacent, race-prone path needs a real-backend test.


async def _make_stuck_task(sm, task_id, dag_run_id, status, **kwargs):
    """Submit a task, then drive it to a stuck terminal status via the same path TaskProcessor would."""
    task = Task(
        id=task_id,
        name="my_task",
        queue="default",
        dag_run_id=dag_run_id,
        status=TaskStatus.SUBMITTED,
        **kwargs,
    )
    await sm.submit_task(task)
    task.set_status(status)
    await sm.task_state.save_task(task)
    await sm.finalize_dag_run_task(task)
    return task


@pytest.mark.asyncio
async def test_can_resume_dag_run_not_found(state_manager_real_ta):
    """can_resume_dag_run reports dag_run_not_found_or_expired for an unregistered run."""
    result = await state_manager_real_ta.can_resume_dag_run(ULID())
    assert result.resumable is False
    assert result.reason == "dag_run_not_found_or_expired"


@pytest.mark.asyncio
async def test_can_resume_dag_run_task_history_incomplete(state_manager_real_ta):
    """A run whose index survived but whose task blob was pruned is not resumable."""
    dag_run_id = ULID()
    task = await _make_stuck_task(state_manager_real_ta, ULID1, dag_run_id, TaskStatus.FAILED)
    await state_manager_real_ta.task_state.delete_task(task)  # simulate clean_terminal_tasks pruning the blob

    result = await state_manager_real_ta.can_resume_dag_run(dag_run_id)
    assert result.resumable is False
    assert result.reason == "task_history_incomplete"


@pytest.mark.asyncio
async def test_can_resume_dag_run_no_stuck_tasks(state_manager_real_ta):
    """A run with no stuck tasks (e.g. already fully succeeded) is not resumable."""
    dag_run_id = ULID()
    await _make_stuck_task(state_manager_real_ta, ULID1, dag_run_id, TaskStatus.COMPLETED)

    result = await state_manager_real_ta.can_resume_dag_run(dag_run_id)
    assert result.resumable is False
    assert result.reason == "no_stuck_tasks"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status", [TaskStatus.FAILED, TaskStatus.STALLED, TaskStatus.CANCELLED, TaskStatus.DROPPED]
)
async def test_can_resume_dag_run_resumable_for_every_stuck_status(state_manager_real_ta, status):
    """Every TaskStatus.stuck_statuses() member is reported as a resumable stuck task."""
    dag_run_id = ULID()
    await _make_stuck_task(state_manager_real_ta, ULID1, dag_run_id, status)

    result = await state_manager_real_ta.can_resume_dag_run(dag_run_id)
    assert result.resumable is True
    assert result.stuck_task_ids == [ULID1]


@pytest.mark.asyncio
async def test_can_resume_dag_run_fan_in_tracking_expired(state_manager_real_ta):
    """A run that declares a fan-in edge but has no live tracking hash is not resumable."""
    dag_run_id = ULID()
    fan_in_callback = FanInCallback(
        task=DAGTaskSpec(id=ULID2, name="collector_task", queue="default"), fan_in_key="fan-in:missing"
    )
    await _make_stuck_task(
        state_manager_real_ta, ULID1, dag_run_id, TaskStatus.FAILED, dag_callbacks=[fan_in_callback]
    )
    # init_fan_in was never called for "fan-in:missing" -- its tracking hash doesn't exist.

    result = await state_manager_real_ta.can_resume_dag_run(dag_run_id)
    assert result.resumable is False
    assert result.reason == "fan_in_tracking_expired"


@pytest.mark.asyncio
async def test_can_resume_dag_run_fan_in_tracking_alive(state_manager_real_ta):
    """A run whose declared fan-in tracking hash is still present is resumable."""
    dag_run_id = ULID()
    fan_in_callback = FanInCallback(
        task=DAGTaskSpec(id=ULID2, name="collector_task", queue="default"), fan_in_key="fan-in:alive"
    )
    await state_manager_real_ta.task_state.init_fan_in(dag_run_id, "fan-in:alive", {ULID1})
    await _make_stuck_task(
        state_manager_real_ta, ULID1, dag_run_id, TaskStatus.FAILED, dag_callbacks=[fan_in_callback]
    )

    result = await state_manager_real_ta.can_resume_dag_run(dag_run_id)
    assert result.resumable is True


@pytest.mark.asyncio
async def test_resume_dag_run_raises_when_not_resumable(state_manager_real_ta):
    """resume_dag_run raises TaskException with the precheck's reason embedded."""
    with pytest.raises(TaskException, match="dag_run_not_found_or_expired"):
        await state_manager_real_ta.resume_dag_run(ULID())


@pytest.mark.asyncio
async def test_resume_dag_run_resubmits_stuck_task_from_stored_parameters(state_manager_real_ta):
    """resume_dag_run resets retry_attempt, marks the errors list, and re-enqueues the task."""
    dag_run_id = ULID()
    task = await _make_stuck_task(state_manager_real_ta, ULID1, dag_run_id, TaskStatus.FAILED)
    task.retry_attempt = 3
    task.errors = ["boom"]
    await state_manager_real_ta.task_state.save_task(task)

    result = await state_manager_real_ta.resume_dag_run(dag_run_id)

    assert result.dag_run_id == dag_run_id
    assert result.resumed_task_ids == [ULID1]
    resumed = await state_manager_real_ta.task_state.get_task(ULID1)
    assert resumed is not None
    assert resumed.status == TaskStatus.SUBMITTED
    assert resumed.retry_attempt == 0
    assert resumed.errors[0] == "boom"
    assert resumed.errors[-1].startswith("--- resumed by operator")
    popped = await state_manager_real_ta.task_submit.get_next_task({"default"})
    assert popped is not None
    assert popped.id == ULID1


@pytest.mark.asyncio
async def test_resume_dag_run_clears_cancellation_marker(state_manager_real_ta):
    """resume_dag_run clears a run's cancelled_at marker, or the resumed task's own retries/descendants would be suppressed."""
    dag_run_id = ULID()
    await _make_stuck_task(state_manager_real_ta, ULID1, dag_run_id, TaskStatus.CANCELLED)
    await state_manager_real_ta.mark_dag_run_cancelling(dag_run_id)
    assert await state_manager_real_ta.is_dag_run_cancelling(dag_run_id) is True

    await state_manager_real_ta.resume_dag_run(dag_run_id)

    assert await state_manager_real_ta.is_dag_run_cancelling(dag_run_id) is False


@pytest.mark.asyncio
async def test_resume_dag_run_reconciles_failed_counter_so_run_can_complete(state_manager_real_ta):
    """
    After a resumed task goes on to succeed, the run can reach COMPLETE.

    Regression guard: record_dag_run_task_terminal's
    'failed' counter is otherwise monotonic, so without reconcile_dag_run_task_retry a
    run that fully recovers via resume would be stuck reporting partial_failure forever.
    """
    dag_run_id = ULID()
    await _make_stuck_task(state_manager_real_ta, ULID1, dag_run_id, TaskStatus.FAILED)
    await state_manager_real_ta.resume_dag_run(dag_run_id)

    resumed = await state_manager_real_ta.task_state.get_task(ULID1)
    resumed.set_status(TaskStatus.COMPLETED)
    await state_manager_real_ta.task_state.save_task(resumed)
    await state_manager_real_ta.finalize_dag_run_task(resumed)

    run = await state_manager_real_ta.get_dag_run(dag_run_id)
    assert run is not None
    assert run.status == DagRunStatus.COMPLETE


@pytest.mark.asyncio
async def test_resume_dag_run_resubmits_only_stuck_tasks_in_mixed_run(state_manager_real_ta):
    """A run with one still-active task and one stuck task only resubmits the stuck one."""
    dag_run_id = ULID()
    active_task = Task(
        id=ULID2, name="my_task", queue="default", dag_run_id=dag_run_id, status=TaskStatus.SUBMITTED
    )
    await state_manager_real_ta.submit_task(active_task)
    await _make_stuck_task(state_manager_real_ta, ULID1, dag_run_id, TaskStatus.FAILED)

    result = await state_manager_real_ta.resume_dag_run(dag_run_id)

    assert result.resumed_task_ids == [ULID1]
    still_active = await state_manager_real_ta.task_state.get_task(ULID2)
    assert still_active is not None
    assert still_active.status == TaskStatus.SUBMITTED


# ── submit_task (rate-limited branch) ─────────────────────────────────────────


@pytest.mark.asyncio
async def test_submit_task_rate_limited_branch(redis, state_manager_real_ta):
    """submit_task routes through submit_rate_limited_task when queue has rate config."""
    await state_manager_real_ta.routing.save_queue_config(
        QueueConfig(
            name="default",
            rate_numerator=5,
            rate_denominator=1,
            rate_period=RatePeriod.MINUTE,
        )
    )
    task = Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.UNSUBMITTED)

    await state_manager_real_ta.submit_task(task)

    assert task.status == TaskStatus.SUBMITTED
    count = await redis.zcard(state_manager_real_ta.task_state.QUEUE_RATE_LIMITER(queue="default"))
    assert count == 1
    members = await redis.zrange("task-queues:default", 0, -1)
    assert bytes(ULID1) in members


@pytest.mark.asyncio
async def test_submit_task_raises_and_reverts_status_when_rate_limited(redis, state_manager_real_ta):
    """submit_task raises TaskRateLimitedError and reverts task.status when the limit is exceeded."""
    await state_manager_real_ta.routing.save_queue_config(
        QueueConfig(
            name="default",
            rate_numerator=1,
            rate_denominator=1,
            rate_period=RatePeriod.MINUTE,
        )
    )
    occupier = Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.UNSUBMITTED)
    await state_manager_real_ta.submit_task(occupier)

    rejected = Task(id=ULID2, name="my_task", queue="default", status=TaskStatus.UNSUBMITTED)

    with pytest.raises(TaskRateLimitedError):
        await state_manager_real_ta.submit_task(rejected)

    assert rejected.status == TaskStatus.UNSUBMITTED
    members = await redis.zrange("task-queues:default", 0, -1)
    assert bytes(ULID2) not in members


# ── task_in_registry ──────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_task_in_registry(state_manager):
    """Test that a task is correctly identified as being in the active tasks registry."""
    task = Task(
        id=ULID2,
        name="No Submitted At",
        status=TaskStatus.SUBMITTED,
        queue="default",
        submitted_at=None,
    )

    assert task.id not in state_manager.current_tasks_by_queue[task.queue]

    with state_manager.task_in_registry(task):
        assert task.id in state_manager.current_tasks_by_queue[task.queue]

    assert task.id not in state_manager.current_tasks_by_queue[task.queue]


# ── cancel_event ──────────────────────────────────────────────────────────────


def test_cancel_event_registers_and_deregisters(state_manager):
    """cancel_event adds the event on enter and removes it on exit."""
    assert ULID1 not in state_manager._cancel_events

    with state_manager.cancel_event(ULID1):
        assert ULID1 in state_manager._cancel_events

    assert ULID1 not in state_manager._cancel_events


def test_cancel_event_stores_dag_run_id(state_manager):
    """cancel_event registers dag_run_id alongside the event, for signal_cancel_dag to match on."""
    dag_run_id = ULID2
    with state_manager.cancel_event(ULID1, dag_run_id):
        assert state_manager._cancel_events[ULID1].dag_run_id == dag_run_id


def test_cancel_event_defaults_dag_run_id_to_none(state_manager):
    """cancel_event's dag_run_id parameter is optional, for callers with no DAG run."""
    with state_manager.cancel_event(ULID1):
        assert state_manager._cancel_events[ULID1].dag_run_id is None


# ── signal_cancel_dag ─────────────────────────────────────────────────────────


def test_signal_cancel_dag_fires_matching_events_only(state_manager):
    """signal_cancel_dag sets the event for every in-flight task with a matching dag_run_id, and no others."""
    dag_run_id = ULID2
    other_dag_run_id = ULID()
    with (
        state_manager.cancel_event(ULID1, dag_run_id),
        state_manager.cancel_event(other_dag_run_id, other_dag_run_id),
    ):
        count = state_manager.signal_cancel_dag(dag_run_id)

        assert count == 1
        assert state_manager._cancel_events[ULID1].event.is_set()
        assert not state_manager._cancel_events[other_dag_run_id].event.is_set()


def test_signal_cancel_dag_fires_all_matching_events(state_manager):
    """signal_cancel_dag fires every in-flight task belonging to the run, not just one."""
    dag_run_id = ULID2
    task_ids = [ULID(), ULID(), ULID()]
    with contextlib.ExitStack() as stack:
        for tid in task_ids:
            stack.enter_context(state_manager.cancel_event(tid, dag_run_id))

        count = state_manager.signal_cancel_dag(dag_run_id)

        assert count == 3
        assert all(state_manager._cancel_events[tid].event.is_set() for tid in task_ids)


def test_signal_cancel_dag_returns_zero_when_no_matching_tasks(state_manager):
    """signal_cancel_dag returns 0 and is a no-op when no in-flight task belongs to the run."""
    assert state_manager.signal_cancel_dag(ULID()) == 0


# ── monitor_task_cancellation ──────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_monitor_task_cancellation_raises_on_cancel_message(state_manager):
    """monitor_task_cancellation raises UserCancellationError when signal_cancel is called."""
    task_id = ULID1
    with state_manager.cancel_event(task_id):
        monitor = asyncio.create_task(state_manager.monitor_task_cancellation(task_id))
        state_manager.signal_cancel(task_id)
        with pytest.raises(UserCancellationError):
            await monitor


@pytest.mark.asyncio
async def test_monitor_task_cancellation_does_not_exit_without_message(state_manager):
    """monitor_task_cancellation keeps running when no cancel signal is sent."""
    task_id = ULID1
    with state_manager.cancel_event(task_id):
        monitor = asyncio.create_task(state_manager.monitor_task_cancellation(task_id))
        await asyncio.sleep(0.1)
        assert not monitor.done(), "monitor should still be running when no cancel signal is sent"
        monitor.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await monitor


@pytest.mark.asyncio
async def test_monitor_task_cancellation_raises_stale_error_on_stale_signal(state_manager):
    """monitor_task_cancellation raises StaleTaskCancelledError (not UserCancellationError) for a stale-reason signal."""
    task_id = ULID1
    with state_manager.cancel_event(task_id):
        monitor = asyncio.create_task(state_manager.monitor_task_cancellation(task_id))
        state_manager.signal_cancel(task_id, reason=CancelReason.STALE)
        with pytest.raises(StaleTaskCancelledError):
            await monitor


# ── cancel_reason ─────────────────────────────────────────────────────────────


def test_cancel_reason_returns_none_when_no_handle_registered(state_manager):
    """cancel_reason returns None for a task with no in-flight cancel handle."""
    assert state_manager.cancel_reason(ULID1) is None


def test_cancel_reason_defaults_to_user(state_manager):
    """cancel_reason defaults to CancelReason.USER for a freshly registered handle."""
    with state_manager.cancel_event(ULID1):
        assert state_manager.cancel_reason(ULID1) == CancelReason.USER


def test_cancel_reason_reflects_stale_signal(state_manager):
    """cancel_reason reports CancelReason.STALE after a stale-reason signal_cancel call."""
    with state_manager.cancel_event(ULID1):
        state_manager.signal_cancel(ULID1, reason=CancelReason.STALE)
        assert state_manager.cancel_reason(ULID1) == CancelReason.STALE


# ── schedule_new_task ─────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_schedule_new_task_sets_status_and_submitted_at(state_manager):
    """schedule_new_task sets status=SCHEDULED and saves the task."""
    task = Task(id=ULID1, name="t", version=1, queue="default")
    run_at = FROZEN_TIME + dt.timedelta(hours=1)

    result = await state_manager.schedule_new_task(task, run_at)

    assert result is task
    assert task.status == TaskStatus.SCHEDULED
    assert task.submitted_at is None


@pytest.mark.asyncio
async def test_schedule_new_task_appears_in_scheduler(state_manager):
    """schedule_new_task registers the task in the scheduler sorted set."""
    task = Task(id=ULID1, name="t", version=1, queue="default")
    run_at = FROZEN_TIME + dt.timedelta(hours=1)

    await state_manager.schedule_new_task(task, run_at)

    scheduled = await state_manager.task_scheduler.get_by_filter(queue="default")
    assert len(scheduled) == 1
    assert scheduled[0][0].id == ULID1
    assert scheduled[0][0].status == TaskStatus.SCHEDULED


@pytest.mark.asyncio
async def test_schedule_new_task_does_not_increment_retry_attempt(state_manager):
    """schedule_new_task leaves retry_attempt=0 for a fresh task."""
    task = Task(id=ULID1, name="t", version=1, queue="default", retry_attempt=0)
    run_at = FROZEN_TIME + dt.timedelta(hours=1)

    await state_manager.schedule_new_task(task, run_at)

    assert task.retry_attempt == 0


# ── schedule_retry_task ───────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_schedule_retry_task_adds_to_scheduler(redis, state_manager):
    """schedule_retry_task saves the task and adds it to the scheduled queue."""
    task = Task(id=ULID1, name="t", version=1, queue="default", status=TaskStatus.STARTED)
    # The stub stores the object it is given; store a copy so the status change below is not a stored change.
    await state_manager.task_state.save_task(task.model_copy())
    task.status = TaskStatus.SCHEDULED
    run_at = FROZEN_TIME + dt.timedelta(minutes=5)

    assert await state_manager.schedule_retry_task(task, run_at)
    due = await state_manager.task_scheduler.next_due(["default"])
    assert due is not None
    assert due.id == ULID1


# ── update_task_heartbeat / remove_task_heartbeat / get_active_tasks ─────────


@pytest.mark.asyncio
async def test_update_task_heartbeat_sets_timestamp(redis, state_manager_real_ta):
    """update_task_heartbeat stamps heartbeat_at on the task and persists it."""
    task = Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.STARTED)
    await state_manager_real_ta.task_state.save_task(task)
    assert task.heartbeat_at is None

    await state_manager_real_ta.update_task_heartbeat(task)

    assert task.heartbeat_at is not None
    score = await redis.zscore(
        state_manager_real_ta.task_state.HEARTBEAT_SCORES(queue="default"), bytes(ULID1)
    )
    assert score is not None


@pytest.mark.asyncio
async def test_remove_task_heartbeat_clears_entry(redis, state_manager_real_ta):
    """remove_task_heartbeat removes the task from the heartbeat sorted set."""
    task = Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.STARTED)
    await state_manager_real_ta.task_state.save_task(task)
    await state_manager_real_ta.update_task_heartbeat(task)

    await state_manager_real_ta.remove_task_heartbeat(task)

    score = await redis.zscore(
        state_manager_real_ta.task_state.HEARTBEAT_SCORES(queue="default"), bytes(ULID1)
    )
    assert score is None


@pytest.mark.asyncio
async def test_get_active_tasks_returns_heartbeating_tasks(state_manager_real_ta):
    """get_active_tasks returns tasks currently registered in any heartbeat sorted set."""
    task = Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.STARTED)
    await state_manager_real_ta.task_state.save_task(task)
    await state_manager_real_ta.update_task_heartbeat(task)

    active = await state_manager_real_ta.get_active_tasks({"default"})

    assert len(active) == 1
    assert active[0].id == ULID1


# ── queue_retry_task ──────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_queue_retry_task_requeues_immediately(redis, state_manager):
    """queue_retry_task sets status to SUBMITTED and enqueues the task."""
    task = Task(id=ULID1, name="t", version=1, queue="default", status=TaskStatus.STARTED)
    # The stub stores the object it is given; store a copy so the status change below is not a stored change.
    await state_manager.task_state.save_task(task.model_copy())

    assert await state_manager.queue_retry_task(task)
    assert task.status == TaskStatus.SUBMITTED
    members = await redis.zrange("task-queues:default", 0, -1)
    assert bytes(ULID1) in members


@pytest.mark.asyncio
async def test_queue_retry_task_bypasses_rate_limit(redis, state_manager_real_ta):
    """
    queue_retry_task succeeds and does not touch the rate-limiter bucket even when the queue is at capacity.

    Retries must never be gated by rate limits: blocking them would require manual
    intervention (e.g. moving to the DLQ) rather than allowing automatic recovery.
    """
    await state_manager_real_ta.routing.save_queue_config(
        QueueConfig(name="default", rate_numerator=1, rate_denominator=1, rate_period=RatePeriod.MINUTE)
    )
    rate_key = state_manager_real_ta.task_state.QUEUE_RATE_LIMITER(queue="default")
    await redis.zadd(rate_key, {ULID2.bytes: FROZEN_TIME.timestamp()})

    task = Task(id=ULID1, name="t", version=1, queue="default", status=TaskStatus.STARTED)
    await state_manager_real_ta.task_state.save_task(task)
    assert await state_manager_real_ta.queue_retry_task(task)
    result = task

    assert result.status == TaskStatus.SUBMITTED
    members = await redis.zrange("task-queues:default", 0, -1)
    assert bytes(ULID1) in members
    count = await redis.zcard(rate_key)
    assert count == 1


@pytest.mark.asyncio
async def test_schedule_retry_task_bypasses_rate_limit(redis, state_manager_real_ta):
    """
    schedule_retry_task succeeds and does not touch the rate-limiter bucket even when the queue is at capacity.

    Retries must never be gated by rate limits: blocking them would require manual
    intervention (e.g. moving to the DLQ) rather than allowing automatic recovery.
    """
    await state_manager_real_ta.routing.save_queue_config(
        QueueConfig(name="default", rate_numerator=1, rate_denominator=1, rate_period=RatePeriod.MINUTE)
    )
    rate_key = state_manager_real_ta.task_state.QUEUE_RATE_LIMITER(queue="default")
    await redis.zadd(rate_key, {ULID2.bytes: FROZEN_TIME.timestamp()})

    task = Task(id=ULID1, name="t", version=1, queue="default", status=TaskStatus.STARTED)
    await state_manager_real_ta.task_state.save_task(task)
    task.status = TaskStatus.SCHEDULED
    run_at = FROZEN_TIME + dt.timedelta(minutes=5)
    assert await state_manager_real_ta.schedule_retry_task(task, run_at)
    due = await state_manager_real_ta.task_scheduler.next_due(["default"])
    assert due is not None
    assert due.id == ULID1
    count = await redis.zcard(rate_key)
    assert count == 1


# ── active_tasks_per_queue ────────────────────────────────────────────────────


def test_active_tasks_per_queue_reflects_registry(state_manager):
    """
    active_tasks_per_queue mirrors the tasks currently tracked in task_in_registry.

    this is only true while there is one task consumer
    """
    task1 = Task(id=ULID1, name="t1", version=1, queue="q1")
    task2 = Task(id=ULID2, name="t2", version=1, queue="q1")

    assert state_manager.active_tasks_per_queue == {}

    with state_manager.task_in_registry(task1):
        assert state_manager.active_tasks_per_queue == {"q1": 1}
        with state_manager.task_in_registry(task2):
            assert state_manager.active_tasks_per_queue == {"q1": 2}
        assert state_manager.active_tasks_per_queue == {"q1": 1}

    assert state_manager.active_tasks_per_queue == {"q1": 0}


# ── submit_dag ────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_submit_dag_simple_chain(state_manager):
    """submit_dag submits root tasks and returns Task objects."""
    root = DAGNode("fetch_data")
    child = DAGNode("process_data")
    root.then(child)

    dag_run_id, submitted = await state_manager.submit_dag(root, name="my-run")

    assert dag_run_id is not None
    assert len(submitted) == 1
    assert submitted[0].id == root.id
    assert submitted[0].status == TaskStatus.SUBMITTED
    assert submitted[0].dag_run_id is not None
    assert submitted[0].dag_run_name == "my-run"


@pytest.mark.asyncio
async def test_submit_dag_defaults_dag_run_id_when_no_name_and_no_override(state_manager):
    """submit_dag self-generates a dag_run_id when neither name nor dag_run_id is supplied."""
    root = DAGNode("fetch_data")

    dag_run_id, submitted = await state_manager.submit_dag(root, name="unnamed")

    assert submitted[0].dag_run_id == dag_run_id


@pytest.mark.asyncio
async def test_submit_dag_honors_explicit_dag_run_id_override(state_manager):
    """submit_dag uses a caller-supplied dag_run_id instead of self-generating one."""
    root = DAGNode("fetch_data")
    forced_id = ULID()

    dag_run_id, submitted = await state_manager.submit_dag(root, name="forced", dag_run_id=forced_id)

    assert dag_run_id == forced_id
    assert submitted[0].dag_run_id == forced_id


@pytest.mark.asyncio
async def test_submit_dag_multi_root_shares_dag_run_id(state_manager):
    """All roots submitted in the same submit_dag call share a single dag_run_id."""
    branch_a = DAGNode("branch_a")
    branch_b = DAGNode("branch_b")
    collector = DAGNode("collect")
    DAGNode.merge(branch_a, branch_b, into=collector)

    state_manager.init_fan_in = AsyncMock()

    dag_run_id, submitted = await state_manager.submit_dag(branch_a, branch_b, name="multi-root-run")

    assert dag_run_id is not None
    assert len(submitted) == 2
    assert submitted[0].dag_run_id is not None
    assert submitted[0].dag_run_id == submitted[1].dag_run_id
    assert submitted[0].dag_run_id == dag_run_id
    assert submitted[0].dag_run_name == "multi-root-run"
    assert submitted[1].dag_run_name == "multi-root-run"


@pytest.mark.asyncio
async def test_submit_dag_fan_in_initialises_fan_in_sets(state_manager):
    """submit_dag pre-populates Redis fan-in sets before submitting tasks."""
    branch_a = DAGNode("branch_a")
    branch_b = DAGNode("branch_b")
    collector = DAGNode("collect")
    DAGNode.merge(branch_a, branch_b, into=collector)

    state_manager.init_fan_in = AsyncMock()

    dag_run_id, submitted = await state_manager.submit_dag(branch_a, branch_b, name="fan-in-run")

    # init_fan_in must be called with the run's dag_run_id and the collector's fan-in key
    fan_in_key = f"dag:fan-in:{collector.id}"
    state_manager.init_fan_in.assert_awaited_once_with(dag_run_id, fan_in_key, {branch_a.id, branch_b.id})
    assert len(submitted) == 2


# ── dispatch_cron_dag ─────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_dispatch_cron_dag_submits_task_and_reschedules(redis, state_manager):
    """dispatch_cron_dag submits the root task and reschedules the entry."""
    spec = DAGTaskSpec(name="my_job", queue="default")
    entry = CronDAGEntry(
        name="daily_job",
        cron_expr="0 0 * * *",
        dag_spec=spec,
        concurrency_policy=ConcurrencyPolicy.ALWAYS,
    )
    run_at = FROZEN_TIME

    await state_manager.dispatch_cron_dag(entry, run_at)

    # A task should now exist in the DummyTaskAdapter store
    stored = state_manager.task_state._store
    assert len(stored) == 1
    task = next(iter(stored.values()))
    assert task.name == "my_job"
    assert task.status == TaskStatus.SUBMITTED

    # The entry should be rescheduled in the cron sorted set
    members = await redis.zrange("cron-schedule", 0, -1)
    assert bytes(entry.id) in members


@pytest.mark.asyncio
async def test_dispatch_cron_dag_skip_if_running_skips_when_active(redis, state_manager):
    """dispatch_cron_dag skips dispatch but reschedules when concurrency_policy=SKIP_IF_RUNNING and previous run is active."""
    spec = DAGTaskSpec(name="my_job", queue="default")
    entry = CronDAGEntry(
        name="guarded_job",
        cron_expr="0 0 * * *",
        dag_spec=spec,
        concurrency_policy=ConcurrencyPolicy.SKIP_IF_RUNNING,
    )

    # Plant an active task that the skip-guard will find
    active_task = Task(id=ULID1, name="my_job", queue="default", status=TaskStatus.STARTED)
    await state_manager.task_state.save_task(active_task)
    await redis.set(f"cron-active:{entry.id}", str(ULID1))

    run_at = FROZEN_TIME
    await state_manager.dispatch_cron_dag(entry, run_at)

    # No new tasks should have been submitted (only the pre-planted active one)
    stored = state_manager.task_state._store
    assert len(stored) == 1
    assert ULID1 in stored

    # Entry must still be rescheduled
    members = await redis.zrange("cron-schedule", 0, -1)
    assert bytes(entry.id) in members


@pytest.mark.asyncio
async def test_dispatch_cron_dag_skips_when_dispatch_lock_lost(redis, state_manager):
    """
    dispatch_cron_dag does nothing at all if another dispatcher already holds the lock.

    Distinct from the SKIP_IF_RUNNING "previous run still active" skip: this is the
    dispatch-lock guard against two dispatchers racing to fire the same due occurrence
    (e.g. during a scheduler restart), and applies regardless of concurrency_policy.
    """
    spec = DAGTaskSpec(name="my_job", queue="default")
    entry = CronDAGEntry(
        name="unguarded_job",
        cron_expr="0 0 * * *",
        dag_spec=spec,
        concurrency_policy=ConcurrencyPolicy.ALWAYS,
    )

    with patch.object(
        state_manager.cron_dag_scheduler, "try_acquire_dispatch_lock", AsyncMock(return_value=False)
    ) as mock_acquire:
        await state_manager.dispatch_cron_dag(entry, FROZEN_TIME)

    mock_acquire.assert_awaited_once_with(entry.id)
    # Nothing should have been submitted or rescheduled -- the method returned immediately.
    stored = state_manager.task_state._store
    assert len(stored) == 0
    members = await redis.zrange("cron-schedule", 0, -1)
    assert bytes(entry.id) not in members


@pytest.mark.asyncio
async def test_dispatch_cron_dag_skip_if_running_records_active_task_when_not_skipping(redis, state_manager):
    """dispatch_cron_dag records the new root task when concurrency_policy=SKIP_IF_RUNNING and no prior run is active."""
    spec = DAGTaskSpec(name="my_job", queue="default")
    entry = CronDAGEntry(
        name="guarded_job",
        cron_expr="0 0 * * *",
        dag_spec=spec,
        concurrency_policy=ConcurrencyPolicy.SKIP_IF_RUNNING,
    )
    # No active run planted — guard should not fire

    run_at = FROZEN_TIME
    await state_manager.dispatch_cron_dag(entry, run_at)

    # The new root task should have been submitted
    stored = state_manager.task_state._store
    assert len(stored) == 1

    # The active-run key should now record the new task ID
    active_key = f"cron-active:{entry.id}"
    active_val = await redis.get(active_key)
    assert active_val is not None


@pytest.mark.asyncio
async def test_dispatch_cron_dag_fan_in_dag_initialises_sets(state_manager):
    """dispatch_cron_dag pre-populates fan-in sets when the DAG contains fan-in nodes."""
    # Build a diamond DAG: root → (a, b) → collector (fan-in)
    root_node = DAGNode("root_job")
    branch_a = DAGNode("branch_a")
    branch_b = DAGNode("branch_b")
    collector = DAGNode("collector")
    root_node.then(branch_a, branch_b)
    DAGNode.merge(branch_a, branch_b, into=collector)

    root_spec = root_node.to_spec()
    entry = CronDAGEntry(
        name="fan_in_job",
        cron_expr="0 0 * * *",
        dag_spec=root_spec,
        concurrency_policy=ConcurrencyPolicy.ALWAYS,
    )

    run_at = FROZEN_TIME
    with patch.object(state_manager.task_state, "stage_init_fan_in") as mock_stage_init:
        await state_manager.dispatch_cron_dag(entry, run_at)

    # stage_init_fan_in must have been called for the collector's fan-in key
    assert mock_stage_init.call_count >= 1


@pytest.mark.asyncio
async def test_dispatch_cron_dag_stages_submission_in_pipeline_for_non_rate_limited_queue(state_manager):
    """For non-rate-limited queues, submission is staged in the same pipeline (no separate submit_task call)."""
    spec = DAGTaskSpec(name="my_job", queue="default")
    entry = CronDAGEntry(
        name="daily_job",
        cron_expr="0 0 * * *",
        dag_spec=spec,
        concurrency_policy=ConcurrencyPolicy.ALWAYS,
    )

    with (
        patch.object(
            state_manager.task_state, "stage_submit_task", wraps=state_manager.task_state.stage_submit_task
        ) as mock_stage,
        patch.object(state_manager, "submit_task", new_callable=AsyncMock) as mock_submit,
    ):
        await state_manager.dispatch_cron_dag(entry, FROZEN_TIME)

    mock_stage.assert_called_once()
    mock_submit.assert_not_called()


@pytest.mark.asyncio
async def test_dispatch_cron_dag_falls_back_to_submit_task_for_rate_limited_queue(state_manager):
    """For rate-limited queues, dispatch_cron_dag falls back to submit_task() to enforce the rate limit."""
    await state_manager.routing.save_queue_config(
        QueueConfig(name="default", rate_numerator=5, rate_denominator=1, rate_period=RatePeriod.MINUTE)
    )

    spec = DAGTaskSpec(name="my_job", queue="default")
    entry = CronDAGEntry(
        name="daily_job",
        cron_expr="0 0 * * *",
        dag_spec=spec,
        concurrency_policy=ConcurrencyPolicy.ALWAYS,
    )

    with (
        patch.object(state_manager.task_state, "stage_submit_task") as mock_stage,
        patch.object(state_manager, "submit_task", new_callable=AsyncMock) as mock_submit,
    ):
        await state_manager.dispatch_cron_dag(entry, FROZEN_TIME)

    mock_stage.assert_not_called()
    mock_submit.assert_called_once()


@pytest.mark.asyncio
async def test_dispatch_cron_dag_swallows_rate_limit_rejection(state_manager, caplog):
    """A rate-limited root task doesn't crash dispatch_cron_dag -- it's logged and skipped."""
    await state_manager.routing.save_queue_config(
        QueueConfig(name="default", rate_numerator=5, rate_denominator=1, rate_period=RatePeriod.MINUTE)
    )

    spec = DAGTaskSpec(name="my_job", queue="default")
    entry = CronDAGEntry(
        name="daily_job",
        cron_expr="0 0 * * *",
        dag_spec=spec,
        concurrency_policy=ConcurrencyPolicy.ALWAYS,
    )

    with (
        patch.object(
            state_manager, "submit_task", side_effect=TaskRateLimitedError("queue is full")
        ) as mock_submit,
        caplog.at_level(logging.WARNING),
    ):
        await state_manager.dispatch_cron_dag(entry, FROZEN_TIME)  # must not raise

    mock_submit.assert_called_once()
    assert any("rejected by queue" in record.message for record in caplog.records)


# ── cache behaviour ───────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_get_queue_config_caches_result(redis, session_factory, dummy_task_adapter):
    """get_queue_config returns a cached value on the second call."""
    routing_backend = SQLRoutingBackend(session_factory)
    sm = StateManager(
        routing_backend,
        task_state=dummy_task_adapter,
        task_submit=DummyTaskSubmit(dummy_task_adapter._store),
        dead_queue=RedisDeadQueue(redis, dummy_task_adapter),
        task_scheduler=RedisTaskScheduler(redis, dummy_task_adapter, routing_backend.get_all_queues),
        cron_dag_scheduler=RedisCronDAGScheduler(redis),
        cancellation_bus=RedisCancellationBus(redis),
        routing_notifications=RedisRoutingNotifications(redis),
    )
    await sm.routing.save_queue_config(QueueConfig(name="q1", max_concurrent=5))
    r1 = await sm.get_queue_config("q1")
    assert r1 is not None
    assert r1.max_concurrent == 5
    # Replace the adapter method so any second SQL call would return a different value
    sm.routing.get_queue_config = AsyncMock(return_value=QueueConfig(name="q1", max_concurrent=99))
    r2 = await sm.get_queue_config("q1")
    assert r2 is not None
    assert r2.max_concurrent == 5, "cache should serve the original value"


# ── explicit invalidation ─────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_save_queue_config_invalidates_cache_and_bumps_refresh_tag(
    redis, session_factory, dummy_task_adapter
):
    """save_queue_config writes to SQL, clears the cache entry, and bumps refresh_tag for containing roles."""
    routing_backend = SQLRoutingBackend(session_factory)
    sm = StateManager(
        routing_backend,
        task_state=dummy_task_adapter,
        task_submit=DummyTaskSubmit(dummy_task_adapter._store),
        dead_queue=RedisDeadQueue(redis, dummy_task_adapter),
        task_scheduler=RedisTaskScheduler(redis, dummy_task_adapter, routing_backend.get_all_queues),
        cron_dag_scheduler=RedisCronDAGScheduler(redis),
        cancellation_bus=RedisCancellationBus(redis),
        routing_notifications=RedisRoutingNotifications(redis),
    )
    qca = SQLQueueConfigAdapter(session_factory)
    await qca.save_queue_config(QueueConfig(name="q1", max_concurrent=5))
    await qca.save_role("role_a", {"q1"})
    tag_before = await sm.poll_refresh_signal("role_a")

    # Warm the cache
    r1 = await sm.get_queue_config("q1")
    assert r1 is not None
    assert r1.max_concurrent == 5

    # Update via the StateManager wrapper
    await sm.save_queue_config(QueueConfig(name="q1", max_concurrent=20))

    # Cache should be cleared — next call hits SQL and returns the new value
    r2 = await sm.get_queue_config("q1")
    assert r2 is not None
    assert r2.max_concurrent == 20

    # refresh_tag should have been bumped for role_a (contains q1)
    tag_after = await sm.get_refresh_tag("role_a")
    assert tag_after != tag_before


# ── saga-mode state-manager paths ────────────────────────────────────────────
# These tests use saga_state_manager (DummyTaskState, _atomic_state=None) or
# cron_saga_state_manager (AtomicDummyTaskState + DummyCronDAGScheduler) to
# exercise the else/elif branches that are dead code when all adapters are atomic.


async def _dlq_saga(sm: StateManager, task: Task, failed_at: dt.datetime) -> None:
    """Seed a task into the DLQ via the direct add_to_dlq method (saga-mode DLQ)."""
    await sm.dead_queue.add_to_dlq(task, failed_at)


async def _schedule_saga(sm: StateManager, task: Task, run_at: dt.datetime) -> None:
    """Seed a task into the scheduler via the direct add method (saga-mode scheduler)."""
    await sm.task_scheduler.add(task, run_at)


@pytest.mark.asyncio
async def test_fail_task_with_dlq_saga_mode(saga_state_manager):
    """fail_task calls dead_queue.add_to_dlq directly when adapters are non-atomic."""
    await saga_state_manager.task_state.save_task(
        Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.STARTED)
    )
    task = Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.FAILED, errors=["oops"])
    task.task_config = make_task_config(DeadLetterPolicy.SAVE)

    await saga_state_manager.fail_task(task)

    saved = await saga_state_manager.task_state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.FAILED
    dlq = await saga_state_manager.dead_queue.get_by_ids([str(ULID1)])
    assert len(dlq) == 1


@pytest.mark.asyncio
async def test_fail_task_no_dlq_saga_mode(saga_state_manager):
    """fail_task with NONE policy saves the task without touching the DLQ in saga mode."""
    await saga_state_manager.task_state.save_task(
        Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.STARTED)
    )
    task = Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.FAILED)
    task.task_config = make_task_config(DeadLetterPolicy.NONE)

    await saga_state_manager.fail_task(task)

    saved = await saga_state_manager.task_state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.FAILED
    assert await saga_state_manager.dead_queue.get_by_ids([str(ULID1)]) == []


@pytest.mark.asyncio
async def test_resubmit_dead_tasks_saga_mode(saga_state_manager):
    """resubmit_dead_tasks saves the blob, actually enqueues it, then removes from DLQ."""
    task = Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.FAILED, errors=["e"])
    await saga_state_manager.task_state.save_task(task)
    await _dlq_saga(saga_state_manager, task, FROZEN_TIME)

    await saga_state_manager.resubmit_dead_tasks([task])

    saved = await saga_state_manager.task_state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.SUBMITTED
    assert ULID1 in saga_state_manager.task_submit.queued
    assert await saga_state_manager.dead_queue.get_by_ids([str(ULID1)]) == []


@pytest.mark.asyncio
async def test_submit_tasks_batch_saga_mode(saga_state_manager):
    """submit_tasks_batch saves each blob and actually enqueues each task in saga mode."""
    tasks = [
        Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.UNSUBMITTED),
        Task(id=ULID2, name="my_task", queue="default", status=TaskStatus.UNSUBMITTED),
    ]

    await saga_state_manager.submit_tasks_batch(tasks)

    for task_id in (ULID1, ULID2):
        saved = await saga_state_manager.task_state.get_task(task_id)
        assert saved is not None
        assert saved.status == TaskStatus.SUBMITTED
        assert task_id in saga_state_manager.task_submit.queued


@pytest.mark.asyncio
async def test_requeue_task_saga_mode(saga_state_manager):
    """requeue_task saves the blob and actually enqueues the task in saga mode."""
    task = Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.SUBMITTED)
    await saga_state_manager.task_state.save_task(task)

    assert await saga_state_manager.requeue_task(task)

    saved = await saga_state_manager.task_state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.SUBMITTED
    assert ULID1 in saga_state_manager.task_submit.queued


@pytest.mark.asyncio
async def test_cancel_submitted_task_saga_mode(saga_state_manager):
    """Cancelling a SUBMITTED task in saga mode saves CANCELLED state without a pipeline."""
    task = Task(
        id=ULID1, name="my_task", queue="default", status=TaskStatus.SUBMITTED, submitted_at=FROZEN_TIME
    )
    await saga_state_manager.task_state.save_task(task)

    result = await saga_state_manager.request_task_cancellation(ULID1)

    assert result is not None
    assert result.status == TaskStatus.CANCELLED
    saved = await saga_state_manager.task_state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.CANCELLED


@pytest.mark.asyncio
async def test_cancel_scheduled_task_saga_mode(saga_state_manager):
    """Cancelling a SCHEDULED task in saga mode removes it from the scheduler sequentially."""
    task = Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.SCHEDULED)
    run_at = FROZEN_TIME + dt.timedelta(hours=1)
    await saga_state_manager.task_state.save_task(task)
    await _schedule_saga(saga_state_manager, task, run_at)

    result = await saga_state_manager.request_task_cancellation(ULID1)

    assert result is not None
    assert result.status == TaskStatus.CANCELLED
    assert await saga_state_manager.task_scheduler.get_run_at(ULID1) is None
    saved = await saga_state_manager.task_state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.CANCELLED


@pytest.mark.asyncio
async def test_schedule_new_task_saga_mode(saga_state_manager):
    """schedule_new_task saves the task and calls scheduler.add() sequentially in saga mode."""
    task = Task(id=ULID1, name="t", version=1, queue="default")
    run_at = FROZEN_TIME + dt.timedelta(hours=1)

    result = await saga_state_manager.schedule_new_task(task, run_at)

    assert result is task
    assert task.status == TaskStatus.SCHEDULED
    saved = await saga_state_manager.task_state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.SCHEDULED
    scheduled_at = await saga_state_manager.task_scheduler.get_run_at(ULID1)
    assert scheduled_at is not None


@pytest.mark.asyncio
async def test_clean_stale_task_saga_mode(saga_state_manager):
    """clean() with stale_time saves STALLED status and removes heartbeat sequentially in saga mode."""
    two_hours_ago = dt.datetime.now(dt.UTC) - dt.timedelta(hours=2)
    started = Task(
        id=ULID1,
        name="my_task",
        queue="default",
        status=TaskStatus.STARTED,
        started_at=two_hours_ago,
        heartbeat_at=two_hours_ago,
    )
    await saga_state_manager.task_state.save_task(started)
    await saga_state_manager.task_state.update_task_heartbeat(started)
    await saga_state_manager.routing.save_queue_config(QueueConfig(name="default"))

    stale_config = TaskConfig(
        name="my_task", function=dummy_fn, max_heartbeat_interval=dt.timedelta(minutes=5)
    )
    await _attach_config(saga_state_manager, ULID1, stale_config)
    with _without_task_module():
        await saga_state_manager.clean(stale_time=dt.timedelta(minutes=30))

    saved = await saga_state_manager.task_state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.STALLED
    assert ULID1 not in saga_state_manager.task_state._heartbeats


@pytest.mark.asyncio
async def test_save_task_saga_mode(saga_state_manager):
    """StateManager.save_task delegates directly to task_state.save_task when non-atomic."""
    sm = saga_state_manager
    task = Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.STARTED)

    result = await sm.save_task(task)

    assert result is task
    saved = await sm.task_state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.STARTED


@pytest.mark.asyncio
async def test_mark_task_stale_saga_mode_skips_when_already_resolved(saga_state_manager):
    """
    _mark_task_stale's saga path drops a stale write once the live worker resolves it first.

    A live worker's own CAS-guarded write (e.g. handle_success) already changed the
    stored status before this runs. ``task`` here plays the role of the snapshot
    clean() captured earlier in its stale scan -- it still says STARTED even though
    the store has since moved on.
    """
    sm = saga_state_manager
    await sm.task_state.save_task(
        Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.COMPLETED)
    )

    stale_snapshot = Task(id=ULID1, name="my_task", queue="default", status=TaskStatus.STARTED)
    stale_snapshot.heartbeat_at = dt.datetime.now(dt.UTC) - dt.timedelta(hours=2)
    stale_snapshot.set_status(TaskStatus.STALLED)

    applied = await sm._mark_task_stale(stale_snapshot, needs_dlq=False, now=dt.datetime.now(dt.UTC))

    assert applied is False
    saved = await sm.task_state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.COMPLETED  # the live worker's outcome wins


# ── dispatch_scheduled_task saga mode ─────────────────────────────────────────


@pytest.mark.asyncio
async def test_dispatch_scheduled_task_saga_mode(saga_state_manager):
    """
    dispatch_scheduled_task's saga path CASes SCHEDULED->SUBMITTED, enqueues, then removes.

    Regression coverage: the saga branch previously CASed the status and removed the
    scheduler entry but never called task_submit.enqueue(), so the task was marked
    SUBMITTED yet never actually reachable by a worker.
    """
    sm = saga_state_manager
    task = Task(id=ULID1, name="retry_task", queue="default", status=TaskStatus.SCHEDULED, retry_attempt=1)
    run_at = FROZEN_TIME
    await sm.task_state.save_task(task)
    await _schedule_saga(sm, task, run_at)

    due = await sm.task_scheduler.next_due(["default"])
    assert due is not None
    result = await sm.dispatch_scheduled_task(due)

    assert result.status == TaskStatus.SUBMITTED
    saved = await sm.task_state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.SUBMITTED
    assert ULID1 in sm.task_submit.queued
    assert await sm.task_scheduler.next_due(["default"]) is None


@pytest.mark.asyncio
async def test_dispatch_scheduled_task_saga_mode_skips_cancelled(saga_state_manager):
    """In saga mode, a task cancelled after scheduler acquisition is not dispatched."""
    sm = saga_state_manager
    cancelled = Task(
        id=ULID1, name="retry_task", queue="default", status=TaskStatus.CANCELLED, retry_attempt=1
    )
    await sm.task_state.save_task(cancelled)

    stale = Task(id=ULID1, name="retry_task", queue="default", status=TaskStatus.SCHEDULED, retry_attempt=1)
    result = await sm.dispatch_scheduled_task(stale)

    assert result is stale
    assert ULID1 not in sm.task_submit.queued
    saved = await sm.task_state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.CANCELLED


# ── request_dag_cancellation saga mode ────────────────────────────────────────


@pytest.mark.asyncio
async def test_request_dag_cancellation_saga_mode(saga_state_manager):
    """request_dag_cancellation saves each cancelled task sequentially when adapters are non-atomic."""
    sm = saga_state_manager
    dag_run_id = ULID2
    scheduled = Task(
        id=ULID1, name="my_task", queue="default", status=TaskStatus.SCHEDULED, dag_run_id=dag_run_id
    )
    await sm.task_state.save_task(scheduled)
    await _schedule_saga(sm, scheduled, FROZEN_TIME + dt.timedelta(hours=1))

    result = await sm.request_dag_cancellation(dag_run_id)

    assert result is not None
    assert result.already_terminal == 0
    assert result.cancelled_immediately == 1
    assert result.signalled_running == 0
    saved = await sm.task_state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.CANCELLED
    assert await sm.task_scheduler.get_run_at(ULID1) is None


# ── resume_dag_run saga mode ──────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_resume_dag_run_saga_mode(saga_state_manager):
    """resume_dag_run saves and re-enqueues each stuck task sequentially when adapters are non-atomic."""
    sm = saga_state_manager
    dag_run_id = ULID2
    stuck = Task(
        id=ULID1,
        name="my_task",
        queue="default",
        status=TaskStatus.FAILED,
        dag_run_id=dag_run_id,
        errors=["boom"],
        retry_attempt=3,
    )
    await sm.task_state.save_task(stuck)

    result = await sm.resume_dag_run(dag_run_id)

    assert result.dag_run_id == dag_run_id
    assert result.resumed_task_ids == [ULID1]
    saved = await sm.task_state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.SUBMITTED
    assert saved.retry_attempt == 0
    assert ULID1 in sm.task_submit.queued


# ── recover_orphaned_scheduled ───────────────────────────────────────────────


@pytest.mark.asyncio
async def test_clean_recover_orphan_skipped_when_flag_false(redis, state_manager):
    """clean() without recover_orphaned_scheduled=True does not re-add orphans."""
    task = Task(id=ULID1, name="my_task", version=1, queue="default", status=TaskStatus.SCHEDULED)
    await state_manager.task_state.save_task(task)
    await redis.hset(state_manager.task_scheduler.SCHEDULE_TASK_QUEUE, str(ULID1), "default")

    with patch("datetime.datetime") as mock_dt:
        mock_dt.now.return_value = FROZEN_TIME
        await state_manager.clean()

    score = await redis.zscore(state_manager.task_scheduler.SCHEDULE_QUEUE(queue="default"), bytes(ULID1))
    assert score is None


# ── drop_stale_indexes ───────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_clean_drop_stale_indexes_skipped_when_flag_false(state_manager):
    """clean() without drop_stale_indexes=True does not call drop_stale_indexes on any adapter."""
    with (
        patch.object(state_manager.routing, "drop_stale_indexes", AsyncMock(return_value=[])) as routing_drop,
        patch.object(state_manager.task_state, "drop_stale_indexes", AsyncMock(return_value=[])) as task_drop,
        patch.object(state_manager.dead_queue, "drop_stale_indexes", AsyncMock(return_value=[])) as dlq_drop,
    ):
        await state_manager.clean()

    routing_drop.assert_not_called()
    task_drop.assert_not_called()
    dlq_drop.assert_not_called()


@pytest.mark.asyncio
async def test_clean_drop_stale_indexes_calls_all_three_adapters(state_manager):
    """clean(drop_stale_indexes=True) calls drop_stale_indexes on routing, task_state, and dead_queue."""
    with (
        patch.object(
            state_manager.routing, "drop_stale_indexes", AsyncMock(return_value=["routing-idx-v1"])
        ) as routing_drop,
        patch.object(
            state_manager.task_state, "drop_stale_indexes", AsyncMock(return_value=["task-idx-v1"])
        ) as task_drop,
        patch.object(
            state_manager.dead_queue, "drop_stale_indexes", AsyncMock(return_value=["dlq-idx-v1"])
        ) as dlq_drop,
    ):
        await state_manager.clean(drop_stale_indexes=True)

    routing_drop.assert_called_once()
    task_drop.assert_called_once()
    dlq_drop.assert_called_once()


# ── clean_orphaned_dlq ───────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_clean_orphaned_dlq_skipped_when_flag_false(state_manager):
    """clean() without clean_orphaned_dlq=True does not call clean_orphaned_entries."""
    with patch.object(
        state_manager.dead_queue, "clean_orphaned_entries", AsyncMock(return_value=0)
    ) as dlq_clean:
        await state_manager.clean()

    dlq_clean.assert_not_called()


@pytest.mark.asyncio
async def test_clean_orphaned_dlq_calls_dead_queue(state_manager):
    """clean(clean_orphaned_dlq=True) calls clean_orphaned_entries on the dead queue."""
    with patch.object(
        state_manager.dead_queue, "clean_orphaned_entries", AsyncMock(return_value=2)
    ) as dlq_clean:
        await state_manager.clean(clean_orphaned_dlq=True)

    dlq_clean.assert_called_once()


# ── cron no-pipeline paths ────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_dispatch_cron_dag_no_pipeline(cron_saga_state_manager):
    """dispatch_cron_dag calls reschedule/set_active_run/submit_task sequentially when cron is non-atomic."""
    spec_queue = "default"
    await cron_saga_state_manager.routing.save_queue_config(QueueConfig(name=spec_queue))

    from jobbers.models.dag import DAGTaskSpec

    spec = DAGTaskSpec(name="my_job", queue=spec_queue)
    entry = CronDAGEntry(
        name="nightly",
        cron_expr="0 0 * * *",
        dag_spec=spec,
    )
    cron_sched = cron_saga_state_manager.cron_dag_scheduler
    assert isinstance(cron_sched, DummyCronDAGScheduler)
    await cron_sched.add(entry, FROZEN_TIME - dt.timedelta(hours=1))

    await cron_saga_state_manager.dispatch_cron_dag(entry, FROZEN_TIME)

    # Entry should have been rescheduled to a future time
    next_run_at = await cron_sched.get_next_run_at(entry.id)
    assert next_run_at is not None
    assert next_run_at > FROZEN_TIME

    # A task should have been submitted
    submitted = list(cron_saga_state_manager.task_state._store.values())
    assert len(submitted) == 1
    assert submitted[0].status == TaskStatus.SUBMITTED


@pytest.mark.asyncio
async def test_complete_task_for_a_cron_task_same_backend_atomic_pipeline(state_manager_real_ta):
    """When cron and task-state share a backend, complete_task folds both ops into one pipeline."""
    sm = state_manager_real_ta
    # Sanity: RedisTaskState and RedisCronDAGScheduler share the same Redis client here,
    # so backend_key matches and _atomic_cron is set -- this is the "same pipeline" mode.
    assert sm._atomic_cron is not None

    from jobbers.models.dag import DAGTaskSpec

    spec = DAGTaskSpec(name="my_job", queue="default")
    entry = CronDAGEntry(name="nightly", cron_expr="0 0 * * *", dag_spec=spec)
    await sm.cron_dag_scheduler.add(entry, FROZEN_TIME)
    task_id = ULID()
    await sm.cron_dag_scheduler.set_active_run(entry.id, task_id, ttl=3600)

    task = Task(id=task_id, name="my_job", queue="default", status=TaskStatus.COMPLETED, cron_id=entry.id)

    await sm.task_state.save_task(task.model_copy(update={"status": TaskStatus.STARTED}))
    assert await sm.complete_task(task)

    saved = await sm.task_state.get_task(task_id)
    assert saved is not None
    assert saved.status == TaskStatus.COMPLETED
    assert await sm.cron_dag_scheduler.get_active_run(entry.id) is None


@pytest.mark.asyncio
async def test_reschedule_cron_entries_bulk_atomic_pipeline(state_manager_real_ta):
    """reschedule_cron_entries_bulk stages every entry into one pipeline when the cron scheduler is atomic."""
    sm = state_manager_real_ta

    from jobbers.models.dag import DAGTaskSpec

    spec = DAGTaskSpec(name="my_job", queue="default")
    entry_a = CronDAGEntry(name="nightly-a", cron_expr="0 0 * * *", dag_spec=spec)
    entry_b = CronDAGEntry(name="nightly-b", cron_expr="0 0 * * *", dag_spec=spec)
    await sm.cron_dag_scheduler.add(entry_a, FROZEN_TIME)
    await sm.cron_dag_scheduler.add(entry_b, FROZEN_TIME)

    await sm.reschedule_cron_entries_bulk([(entry_a, FROZEN_TIME), (entry_b, FROZEN_TIME)])

    next_a = await sm.cron_dag_scheduler.get_next_run_at(entry_a.id)
    next_b = await sm.cron_dag_scheduler.get_next_run_at(entry_b.id)
    assert next_a is not None
    assert next_a > FROZEN_TIME
    assert next_b is not None
    assert next_b > FROZEN_TIME


@pytest.mark.asyncio
async def test_complete_task_for_a_cron_task_atomic_state_separate_cron_backend(cron_saga_state_manager):
    """complete_task saves via pipeline and calls clear_active_run separately on a non-atomic cron."""
    cron_sched = cron_saga_state_manager.cron_dag_scheduler
    assert isinstance(cron_sched, DummyCronDAGScheduler)

    from jobbers.models.dag import DAGTaskSpec

    spec = DAGTaskSpec(name="my_job", queue="default")
    entry = CronDAGEntry(name="nightly", cron_expr="0 0 * * *", dag_spec=spec)
    await cron_sched.add(entry, FROZEN_TIME)
    task_id = ULID()
    await cron_sched.set_active_run(entry.id, task_id)

    task = Task(id=task_id, name="my_job", queue="default", status=TaskStatus.COMPLETED, cron_id=entry.id)

    await cron_saga_state_manager.task_state.save_task(task.model_copy(update={"status": TaskStatus.STARTED}))
    assert await cron_saga_state_manager.complete_task(task)

    saved = await cron_saga_state_manager.task_state.get_task(task_id)
    assert saved is not None
    assert saved.status == TaskStatus.COMPLETED
    assert await cron_sched.get_active_run(entry.id) is None


@pytest.mark.asyncio
async def test_complete_task_for_a_cron_task_full_saga_mode(saga_state_manager):
    """complete_task uses save_task + clear_active_run sequentially when state is also non-atomic."""
    from jobbers.models.dag import DAGTaskSpec

    spec = DAGTaskSpec(name="my_job", queue="default")
    entry = CronDAGEntry(name="nightly", cron_expr="0 0 * * *", dag_spec=spec)
    cron_sched = saga_state_manager.cron_dag_scheduler
    await cron_sched.add(entry, FROZEN_TIME)
    task_id = ULID()
    await cron_sched.set_active_run(entry.id, task_id, ttl=3600)

    task = Task(id=task_id, name="my_job", queue="default", status=TaskStatus.COMPLETED, cron_id=entry.id)

    await saga_state_manager.task_state.save_task(task.model_copy(update={"status": TaskStatus.STARTED}))
    assert await saga_state_manager.complete_task(task)

    saved = await saga_state_manager.task_state.get_task(task_id)
    assert saved is not None
    assert saved.status == TaskStatus.COMPLETED
    assert await cron_sched.get_active_run(entry.id) is None


@pytest.mark.asyncio
async def test_reschedule_cron_entries_bulk_no_pipeline(cron_saga_state_manager):
    """reschedule_cron_entries_bulk calls reschedule() sequentially when cron scheduler is non-atomic."""
    from jobbers.models.dag import DAGTaskSpec

    spec = DAGTaskSpec(name="my_job", queue="default")
    entry = CronDAGEntry(name="nightly", cron_expr="0 0 * * *", dag_spec=spec)
    cron_sched = cron_saga_state_manager.cron_dag_scheduler
    assert isinstance(cron_sched, DummyCronDAGScheduler)
    await cron_sched.add(entry, FROZEN_TIME)

    run_at = FROZEN_TIME
    await cron_saga_state_manager.reschedule_cron_entries_bulk([(entry, run_at)])

    next_run_at = await cron_sched.get_next_run_at(entry.id)
    assert next_run_at is not None
    assert next_run_at > run_at


# ── cross-process config propagation (refresh_config_if_stale) ────────────────
#
# Every process caches queue/routing config documents forever, and a write only
# invalidates the cache of the process that served it. These tests use two
# StateManagers over one shared backend to stand in for two Manager replicas (or a
# Manager and the Scheduler): one writes, the other must pick the change up without
# a restart.


def _sm_pair(redis, session_factory, dummy_task_adapter):
    """Two StateManagers over one shared routing backend, as two processes would be."""
    routing_backend = SQLRoutingBackend(session_factory)

    def build(adapter):
        return StateManager(
            SQLRoutingBackend(session_factory),
            task_state=adapter,
            task_submit=DummyTaskSubmit(adapter._store),
            dead_queue=RedisDeadQueue(redis, adapter),
            task_scheduler=RedisTaskScheduler(redis, adapter, routing_backend.get_all_queues),
            cron_dag_scheduler=RedisCronDAGScheduler(redis),
            cancellation_bus=RedisCancellationBus(redis),
            routing_notifications=RedisRoutingNotifications(redis),
        )

    return build(dummy_task_adapter), build(dummy_task_adapter)


@pytest.mark.asyncio
async def test_creating_a_queue_expires_a_cached_negative_lookup(redis, session_factory, dummy_task_adapter):
    """A queue created elsewhere clears a cached None -- validation stops rejecting it."""
    writer, reader = _sm_pair(redis, session_factory, dummy_task_adapter)

    # The reader probes the target before it exists (what validate_task does) and caches None.
    assert await reader.get_queue_config("late_q") is None

    assert await writer.create_queue_config(QueueConfig(name="late_q", max_concurrent=3)) is True

    assert await reader.refresh_config_if_stale(min_interval=0) is True
    config = await reader.get_queue_config("late_q")
    assert config is not None, "a cached negative lookup must not outlive the queue creation"
    assert config.max_concurrent == 3


@pytest.mark.asyncio
async def test_writer_does_not_drop_its_own_cache_on_the_next_poll(
    redis, session_factory, dummy_task_adapter
):
    """A process that bumped the version adopts it, so its own write is not a cache clear."""
    writer, _ = _sm_pair(redis, session_factory, dummy_task_adapter)
    await writer.save_queue_config(QueueConfig(name="q1", max_concurrent=4))
    await writer.save_queue_config(QueueConfig(name="q2", max_concurrent=5))
    assert await writer.get_queue_config("q2") is not None

    assert await writer.refresh_config_if_stale(min_interval=0) is False
    assert "q2" in writer._queue_config_cache, "the writer already invalidated what it changed"


@pytest.mark.asyncio
async def test_writer_still_picks_up_another_process_write(redis, session_factory, dummy_task_adapter):
    """Adopting our own version must not swallow a change made elsewhere first."""
    writer, other = _sm_pair(redis, session_factory, dummy_task_adapter)
    await writer.save_queue_config(QueueConfig(name="shared_q", max_concurrent=1))
    assert (await other.get_queue_config("shared_q")).max_concurrent == 1

    await writer.save_queue_config(QueueConfig(name="shared_q", max_concurrent=9))
    # `other` writes an unrelated queue: its bump must not blind it to shared_q's change.
    await other.save_queue_config(QueueConfig(name="other_q", max_concurrent=2))

    assert (await other.get_queue_config("shared_q")).max_concurrent == 9


@pytest.mark.asyncio
async def test_refresh_config_if_stale_is_throttled(redis, session_factory, dummy_task_adapter):
    """Within min_interval the version is read once; min_interval=0 always reads."""
    _, reader = _sm_pair(redis, session_factory, dummy_task_adapter)
    reader.routing_notifications.get_config_version = AsyncMock(return_value=None)

    assert await reader.refresh_config_if_stale(min_interval=60) is False
    assert await reader.refresh_config_if_stale(min_interval=60) is False
    assert reader.routing_notifications.get_config_version.await_count == 1

    assert await reader.refresh_config_if_stale(min_interval=0) is False
    assert reader.routing_notifications.get_config_version.await_count == 2


@pytest.mark.asyncio
async def test_refresh_config_if_stale_noop_without_a_version(redis, session_factory, dummy_task_adapter):
    """With no version written (e.g. the read-only static backend) the caches are kept."""
    _, reader = _sm_pair(redis, session_factory, dummy_task_adapter)
    await reader.routing.save_queue_config(QueueConfig(name="q1", max_concurrent=7))
    assert await reader.get_queue_config("q1") is not None

    assert await reader.refresh_config_if_stale(min_interval=0) is False
    assert "q1" in reader._queue_config_cache, "nothing changed, so nothing should be dropped"


@pytest.mark.asyncio
async def test_submit_task_polls_for_config_changes(redis, session_factory, dummy_task_adapter, monkeypatch):
    """
    submit_task itself picks up a queue-config change -- no explicit refresh call needed.

    This pins the throttled poll to the submit path. submit_task is the one place every
    submission reads queue config (for the rate limit), so if the call is removed a
    capacity or rate-limit edit made through one Manager is served stale by every other
    replica until it restarts, with nothing failing to say so.
    """
    monkeypatch.setattr("jobbers.state_manager.CONFIG_POLL_INTERVAL", 0.0)
    writer, reader = _sm_pair(redis, session_factory, dummy_task_adapter)
    await writer.save_queue_config(QueueConfig(name="default", max_concurrent=1))

    # The reader warms its cache against the pre-change config.
    cached = await reader.get_queue_config("default")
    assert cached is not None
    assert cached.max_concurrent == 1

    await writer.save_queue_config(QueueConfig(name="default", max_concurrent=50))

    # No explicit refresh_config_if_stale() here: submitting is what must notice.
    await reader.submit_task(Task(id=ULID(), name="t", version=1, queue="default"))

    updated = await reader.get_queue_config("default")
    assert updated is not None
    assert updated.max_concurrent == 50, "submit_task must drop a stale queue-config cache"


@pytest.mark.asyncio
async def test_dispatch_cron_dag_polls_for_config_changes(redis, state_manager, monkeypatch):
    """
    The cron dispatch path stages its own submit, so it carries its own staleness poll.

    It bypasses submit_task, so the call added there does not cover it. The propagation
    semantics themselves are covered by test_submit_task_polls_for_config_changes; this
    pins the call site so the cron path cannot silently lose it.
    """
    monkeypatch.setattr("jobbers.state_manager.CONFIG_POLL_INTERVAL", 0.0)
    calls = 0
    real = state_manager.refresh_config_if_stale

    async def counting(*args, **kwargs):
        nonlocal calls
        calls += 1
        return await real(*args, **kwargs)

    monkeypatch.setattr(state_manager, "refresh_config_if_stale", counting)

    entry = CronDAGEntry(
        name="nightly",
        cron_expr="0 0 * * *",
        dag_spec=DAGTaskSpec(name="my_job", queue="default"),
        concurrency_policy=ConcurrencyPolicy.ALWAYS,
    )
    await state_manager.dispatch_cron_dag(entry, FROZEN_TIME)

    assert calls >= 1, "cron dispatch must poll for config changes before reading queue config"


@pytest.mark.asyncio
async def test_queue_config_change_reaches_a_second_process(redis, session_factory, dummy_task_adapter):
    """An edited queue config (e.g. a new rate limit) is not served stale forever."""
    writer, reader = _sm_pair(redis, session_factory, dummy_task_adapter)
    await writer.save_queue_config(QueueConfig(name="q1", max_concurrent=1))
    cached = await reader.get_queue_config("q1")
    assert cached is not None
    assert cached.max_concurrent == 1

    await writer.save_queue_config(QueueConfig(name="q1", max_concurrent=50))

    assert await reader.refresh_config_if_stale(min_interval=0) is True
    updated = await reader.get_queue_config("q1")
    assert updated is not None
    assert updated.max_concurrent == 50


@pytest.mark.asyncio
async def test_a_concurrent_writers_change_survives_our_own_bump(redis, session_factory, dummy_task_adapter):
    """
    A write landing between our staleness check and our own SET must not be lost.

    bump_config_version used to check for staleness *before* writing and then adopt the
    ULID it wrote. Another replica's SET arriving in that window left this process holding
    its own, newer ULID: the key matched on every later poll, so the other replica's change
    was never noticed and this process served the stale document until restart.
    """
    writer, other = _sm_pair(redis, session_factory, dummy_task_adapter)

    # Both processes are up to date and `writer` has shared_q cached, which is what makes
    # a missed invalidation observable at all.
    await other.save_queue_config(QueueConfig(name="shared_q", max_concurrent=1))
    await writer.save_queue_config(QueueConfig(name="writer_warmup", max_concurrent=1))
    assert (await writer.get_queue_config("shared_q")).max_concurrent == 1

    # `other` changes shared_q at exactly the moment `writer` is bumping for an unrelated
    # queue of its own.
    real_bump = writer.routing_notifications.bump_config_version

    async def bump_with_interleaved_write():
        await other.save_queue_config(QueueConfig(name="shared_q", max_concurrent=7))
        return await real_bump()

    writer.routing_notifications.bump_config_version = bump_with_interleaved_write
    await writer.save_queue_config(QueueConfig(name="writer_q", max_concurrent=3))

    assert (await writer.get_queue_config("shared_q")).max_concurrent == 7, (
        "the interleaved write must not be hidden by adopting our own version"
    )


@pytest.mark.asyncio
async def test_delete_queue_does_not_leave_a_concurrently_recached_config(
    redis, session_factory, dummy_task_adapter
):
    """
    A read racing a delete must not re-cache the doomed queue for good.

    delete_queue used to invalidate before deleting, so a get_queue_config landing in
    between re-cached a config whose row was about to disappear -- and nothing afterwards
    evicted it, leaving that replica accepting submissions to a queue that no longer
    exists.
    """
    sm, _ = _sm_pair(redis, session_factory, dummy_task_adapter)
    await sm.create_queue_config(QueueConfig(name="doomed_q", max_concurrent=2))

    real_delete = sm.routing.delete_queue

    async def delete_with_concurrent_read(name):
        # A reader that got in just before the row went away.
        await sm.get_queue_config(name)
        return await real_delete(name)

    sm.routing.delete_queue = delete_with_concurrent_read
    await sm.delete_queue("doomed_q")

    assert await sm.get_queue_config("doomed_q") is None, (
        "a deleted queue must not survive in the cache of the replica that deleted it"
    )


# ── record_terminal_task: one transaction ─────────────────────────────────────


def _placeholder_task(dag_run_id: ULID, status: TaskStatus = TaskStatus.FAILED) -> Task:
    """Build a task that is already terminal and was never submitted, as a placeholder is."""
    task = Task(id=ULID2, name=RERUN_ROUTER_TASK, queue="default", status=status)
    task.dag_run_id = dag_run_id
    task.task_config = make_task_config(DeadLetterPolicy.SAVE)
    return task


@pytest.mark.asyncio
async def test_record_terminal_task_writes_everything_in_one_transaction(state_manager_real_ta):
    """
    Blob, DLQ entry, run membership and terminal counters all land from one call.

    Real-backend test: the point is the actual writes, not that four adapter methods were
    invoked. A stub would show the calls and tell us nothing about what is in the store.
    """
    dag_run_id = ULID1
    anchor = Task(id=ULID.from_str("01JQC31AJP7TSA9X8AEP64XG09"), name="my_task", queue="default")
    anchor.dag_run_id = dag_run_id
    await state_manager_real_ta.submit_tasks_batch([anchor])

    placeholder = _placeholder_task(dag_run_id)
    await state_manager_real_ta.record_terminal_task(placeholder)

    saved = await state_manager_real_ta.task_state.get_task(placeholder.id)
    assert saved is not None
    assert saved.status == TaskStatus.FAILED

    detail = await state_manager_real_ta.task_state.get_dag_run(dag_run_id)
    assert detail is not None
    assert placeholder.id in detail.task_ids, "membership comes from enqueueing, so it must be explicit"
    assert detail.status == DagRunStatus.FAILED, "the terminal outcome must have posted too"

    dlq = await state_manager_real_ta.dead_queue.get_by_ids([str(placeholder.id)])
    assert len(dlq) == 1


@pytest.mark.asyncio
async def test_record_terminal_task_writes_nothing_when_the_transaction_fails(state_manager_real_ta):
    """
    A failed commit leaves no partial placeholder behind.

    This is what folding the four writes into one pipeline buys. Sequentially, a failure
    after the blob save left a task invisible to can_resume_dag_run -- precisely the state
    record_terminal_task exists to prevent -- or a run reporting `running` with a stuck
    task in it.

    Real-backend test by nature: it asserts on store contents after a rolled-back
    MULTI/EXEC.
    """
    dag_run_id = ULID1
    anchor = Task(id=ULID.from_str("01JQC31AJP7TSA9X8AEP64XG09"), name="my_task", queue="default")
    anchor.dag_run_id = dag_run_id
    await state_manager_real_ta.submit_tasks_batch([anchor])

    real_pipeline = state_manager_real_ta.task_state.pipeline

    def failing_pipeline(transaction: bool = True):
        pipe = real_pipeline(transaction=transaction)

        async def _boom():
            raise RuntimeError("commit failed")

        pipe.execute = _boom
        return pipe

    placeholder = _placeholder_task(dag_run_id)
    with patch.object(state_manager_real_ta.task_state, "pipeline", failing_pipeline):
        with pytest.raises(RuntimeError, match="commit failed"):
            await state_manager_real_ta.record_terminal_task(placeholder)

    assert await state_manager_real_ta.task_state.get_task(placeholder.id) is None
    detail = await state_manager_real_ta.task_state.get_dag_run(dag_run_id)
    assert detail is not None
    assert placeholder.id not in detail.task_ids
    assert detail.status == DagRunStatus.RUNNING, "no outcome may have posted either"
    assert await state_manager_real_ta.dead_queue.get_by_ids([str(placeholder.id)]) == []


@pytest.mark.asyncio
async def test_record_terminal_task_saga_mode_still_records_everything(saga_state_manager):
    """Without an atomic adapter the same four writes happen sequentially, blob first."""
    dag_run_id = ULID1
    placeholder = _placeholder_task(dag_run_id)

    await saga_state_manager.record_terminal_task(placeholder)

    assert await saga_state_manager.task_state.get_task(placeholder.id) is not None
    assert saga_state_manager.task_state.registered_dag_run_tasks == [(dag_run_id, placeholder.id, False)]
    dlq = await saga_state_manager.dead_queue.get_by_ids([str(placeholder.id)])
    assert len(dlq) == 1


# ── cancel_queued_tasks (the Cleaner's --cancel-queued-tasks) ─────────────────


@pytest.fixture(params=["redis", "sql"])
def reset_sm(request):
    """cancel_queued_tasks runs against a Redis- and a SQL-backed StateManager."""
    return request.getfixturevalue(
        "state_manager_real_ta" if request.param == "redis" else "state_manager_sql"
    )


@pytest.mark.asyncio
async def test_cancel_queued_tasks_empties_queues_and_records_dag_runs(reset_sm):
    """
    Every queued task is taken off its queue and saved CANCELLED; running tasks are left.

    A cancelled DAG task is recorded against its run the way a DAG cancel records it, so
    the run reports the failure instead of sitting at ``running`` with nothing queued.
    """
    sm = reset_sm
    dag_run_id = ULID()
    plain = Task(id=ULID(), name="my_task", queue="default")
    in_dag = Task(id=ULID(), name="my_task", queue="other", dag_run_id=dag_run_id, dag_run_name="run")
    running = Task(id=ULID(), name="my_task", queue="default")
    # A worker claims `running` off the queue before the others are queued.
    running.set_status(TaskStatus.SUBMITTED)
    await sm.task_submit.submit_task(running)
    claimed = await sm.task_submit.get_next_task({"default"}, pop_timeout=1)
    assert claimed is not None
    assert claimed.id == running.id
    claimed.set_status(TaskStatus.STARTED)
    await sm.task_state.save_task(claimed)
    for task in (plain, in_dag):
        task.set_status(TaskStatus.SUBMITTED)
        await sm.task_submit.submit_task(task)

    assert await sm.cancel_queued_tasks({"default", "other"}) == 2

    for task_id in (plain.id, in_dag.id):
        saved = await sm.task_state.get_task(task_id)
        assert saved is not None
        assert saved.status == TaskStatus.CANCELLED
    still_running = await sm.task_state.get_task(running.id)
    assert still_running is not None
    assert still_running.status == TaskStatus.STARTED
    for queue in ("default", "other"):
        queued = await sm.task_state.get_all_tasks(TaskPagination(queue=queue, status=TaskStatus.SUBMITTED))
        assert queued == []
    run = await sm.get_dag_run(dag_run_id)
    assert run is not None
    assert run.status != DagRunStatus.RUNNING


@pytest.mark.asyncio
async def test_cancel_queued_tasks_with_nothing_queued(reset_sm):
    """An empty queue set or empty queues cancel nothing."""
    assert await reset_sm.cancel_queued_tasks(set()) == 0
    assert await reset_sm.cancel_queued_tasks({"default"}) == 0


@pytest.mark.asyncio
async def test_clean_cancel_queued_tasks_uses_every_known_queue(state_manager_real_ta):
    """clean(cancel_queued_tasks=True) resets every queue the routing backend knows."""
    sm = state_manager_real_ta
    await sm.routing.save_queue_config(QueueConfig(name="default"))
    task = Task(id=ULID(), name="my_task", queue="default")
    task.set_status(TaskStatus.SUBMITTED)
    await sm.task_submit.submit_task(task)

    await sm.clean(cancel_queued_tasks=True)

    saved = await sm.task_state.get_task(task.id)
    assert saved is not None
    assert saved.status == TaskStatus.CANCELLED


# ── clear_scheduled_and_dlq (the Cleaner's --clear-scheduled-and-dlq) ─────────


@pytest.mark.asyncio
async def test_clear_scheduled_and_dlq_cancels_scheduled_and_empties_dlq(reset_sm):
    """
    Scheduled tasks are taken off the scheduler and saved CANCELLED; the DLQ is emptied.

    A scheduled DAG task is recorded against its run like any other cancellation. A task
    whose DLQ entry is removed keeps its FAILED record, so its run stays resumable.
    """
    sm = reset_sm
    dag_run_id = ULID()
    later = dt.datetime.now(dt.UTC) + dt.timedelta(hours=1)
    retry = Task(id=ULID(), name="my_task", queue="default", dag_run_id=dag_run_id, dag_run_name="run")
    retry.set_status(TaskStatus.SUBMITTED)
    await sm.task_submit.submit_task(retry)
    retry.set_status(TaskStatus.STARTED)  # running, then fails with a delayed retry
    await sm.task_state.save_task(retry)
    retry.set_status(TaskStatus.SCHEDULED)
    assert await sm.schedule_retry_task(retry, later)

    failed = Task(id=ULID(), name="my_task", queue="default")
    failed.set_status(TaskStatus.FAILED)
    await sm.task_state.save_task(failed)
    await sm.dead_queue.add_to_dlq(failed, dt.datetime.now(dt.UTC) - dt.timedelta(minutes=1))

    assert await sm.clear_scheduled_and_dlq({"default"}, dt.datetime.now(dt.UTC)) == 1

    saved = await sm.task_state.get_task(retry.id)
    assert saved is not None
    assert saved.status == TaskStatus.CANCELLED
    assert await sm.task_scheduler.get_by_filter("default", None, None, 100, None) == []
    run = await sm.get_dag_run(dag_run_id)
    assert run is not None
    assert run.status != DagRunStatus.RUNNING
    assert await sm.dead_queue.get_by_ids([str(failed.id)]) == []
    still_failed = await sm.task_state.get_task(failed.id)
    assert still_failed is not None
    assert still_failed.status == TaskStatus.FAILED


# ── paused queues (QueueConfig.paused) ────────────────────────────────────────


@pytest.mark.asyncio
async def test_paused_queue_holds_work_until_unpaused(state_manager_real_ta):
    """
    A paused queue still accepts work but hands none out; unpausing releases it.

    Pause is pop-side only, so a submission (or a fan-out arm, retry or scheduler
    dispatch) into a paused queue succeeds and waits rather than being rejected.
    """
    sm = state_manager_real_ta
    await sm.routing.save_queue_config(QueueConfig(name="default", paused=True))
    sm.invalidate_queue_config("default")
    task = Task(id=ULID(), name="my_task", queue="default")
    task.set_status(TaskStatus.SUBMITTED)
    await sm.task_submit.submit_task(task)

    assert await sm.get_next_task({"default"}, pop_timeout=1) is None
    held = await sm.task_state.get_task(task.id)
    assert held is not None
    assert held.status == TaskStatus.SUBMITTED

    await sm.routing.save_queue_config(QueueConfig(name="default", paused=False))
    sm.invalidate_queue_config("default")
    popped = await sm.get_next_task({"default"}, pop_timeout=1)
    assert popped is not None
    assert popped.id == task.id


@pytest.mark.asyncio
async def test_paused_queue_does_not_block_other_queues(state_manager_real_ta):
    """Pausing one queue leaves the worker's other queues served."""
    sm = state_manager_real_ta
    await sm.routing.save_queue_config(QueueConfig(name="default", paused=True))
    await sm.routing.save_queue_config(QueueConfig(name="other"))
    sm.invalidate_queue_config("default")
    sm.invalidate_queue_config("other")
    for queue in ("default", "other"):
        task = Task(id=ULID(), name="my_task", queue=queue)
        task.set_status(TaskStatus.SUBMITTED)
        await sm.task_submit.submit_task(task)

    popped = await sm.get_next_task({"default", "other"}, pop_timeout=1)
    assert popped is not None
    assert popped.queue == "other"


# ── every queue a DAG names must exist ────────────────────────────────────────

_MISSING_QUEUE_DAGS = {
    "a successor": 'A["t"] -->|missing| B["t"]',
    "a join": 'A["t"] --> J["t"]\n    B["t"] -->|missing| J',
    "a router candidate": 'A["t"] --> R{"r"}\n    R -->|missing| B["t"]\n    R --> C["t"]',
    "a fan-out arm": 'A["t"] ==>|missing| X["t"]\n    X --o C["t"]',
    "a per-item router candidate": (
        'A["t"] ==> R{"r"}\n    R -->|missing| X["t"]\n    R --> Y["t"]\n    X --o C["t"]\n    Y --o C'
    ),
    "a collector": 'A["t"] ==> X["t"]\n    X --o|missing| C["t"]',
}


@pytest.mark.asyncio
@pytest.mark.parametrize("where", sorted(_MISSING_QUEUE_DAGS))
async def test_submit_dag_rejects_a_dag_naming_a_missing_queue_anywhere(real_sm, where):
    """Any node that could run is checked, and nothing is written when one is missing."""
    roots = parse_mermaid_dag("flowchart TD\n    " + _MISSING_QUEUE_DAGS[where])

    with pytest.raises(UnknownQueueError, match="missing"):
        await real_sm.submit_dag(*roots, name="t")

    for root in roots:
        assert await real_sm.task_state.get_task(root.id) is None
    assert await real_sm.task_submit.get_next_task(["default"], pop_timeout=1) is None


@pytest.mark.asyncio
async def test_submit_dag_accepts_a_dag_whose_queues_all_exist(real_sm):
    await real_sm.routing.save_queue_config(QueueConfig(name="present"))
    roots = parse_mermaid_dag('flowchart TD\n    A["t"] -->|present| B["t"]')

    _, (task,) = await real_sm.submit_dag(*roots, name="t")

    assert task.status == TaskStatus.SUBMITTED


@pytest.mark.asyncio
async def test_a_cron_run_whose_queue_was_deleted_is_skipped_and_rescheduled(redis, state_manager):
    """The queue went away after the entry was saved: no task is submitted, the entry still advances."""
    spec = DAGTaskSpec(name="my_job", queue="gone")
    entry = CronDAGEntry(name="daily", cron_expr="0 0 * * *", dag_spec=spec)

    await state_manager.dispatch_cron_dag(entry, FROZEN_TIME)

    assert state_manager.task_state._store == {}
    assert (
        await redis.zscore("cron-schedule", bytes(entry.id))
        == (FROZEN_TIME + dt.timedelta(days=1)).timestamp()
    )


# ── what deleting a queue would strand ────────────────────────────────────────


async def _put(sm, queue: str, status: TaskStatus) -> Task:
    task = Task(id=ULID(), name="t", queue=queue, submitted_at=FROZEN_TIME)
    task.status = status
    if status == TaskStatus.SUBMITTED:
        await sm.task_submit.submit_task(task)
    else:
        await sm.task_state.save_task(task)
        if status == TaskStatus.STARTED:
            task.heartbeat_at = FROZEN_TIME
            await sm.task_state.update_task_heartbeat(task)
        if status == TaskStatus.SCHEDULED:
            await sm.task_scheduler.add(task, FROZEN_TIME + dt.timedelta(days=1))
    return task


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "label"),
    [(TaskStatus.SUBMITTED, "queued"), (TaskStatus.STARTED, "running"), (TaskStatus.SCHEDULED, "scheduled")],
)
async def test_queue_work_remaining_names_each_kind_of_work(real_sm, status, label):
    await real_sm.routing.save_queue_config(QueueConfig(name="busy"))
    await _put(real_sm, "busy", status)

    assert await real_sm.queue_work_remaining("busy") == [label]
    assert await real_sm.queue_work_remaining("default") == []


@pytest.mark.asyncio
async def test_finished_and_dead_lettered_work_does_not_hold_a_queue(real_sm):
    await real_sm.routing.save_queue_config(QueueConfig(name="done"))
    for status in (TaskStatus.COMPLETED, TaskStatus.FAILED, TaskStatus.CANCELLED):
        await _put(real_sm, "done", status)

    assert await real_sm.queue_work_remaining("done") == []


@pytest.mark.asyncio
async def test_a_deleted_queue_with_scheduled_tasks_is_reported_stranded(real_sm, caplog):
    await real_sm.routing.save_queue_config(QueueConfig(name="retired"))
    await _put(real_sm, "retired", TaskStatus.SCHEDULED)
    await _put(real_sm, "default", TaskStatus.SCHEDULED)
    assert await real_sm.stranded_scheduled_queues() == set()

    await real_sm.routing.delete_queue("retired")

    assert await real_sm.stranded_scheduled_queues() == {"retired"}
    with caplog.at_level(logging.WARNING, logger="jobbers.state_manager"):
        await real_sm.clean(report_stranded_scheduled=True)
    assert "Queue 'retired' was deleted but still holds scheduled tasks" in caplog.text


# ── the default queue and role ────────────────────────────────────────────────


@pytest.fixture(params=["redis", "sql"])
def sm_with_routing(request, state_manager_real_ta, redis, session_factory):
    """Return a StateManager over a real, writable routing backend, starting empty."""
    sm = state_manager_real_ta
    sm.routing = (
        RedisRoutingBackend(redis) if request.param == "redis" else SQLRoutingBackend(session_factory)
    )
    sm.get_queue_config = sm.routing.get_queue_config
    return sm


@pytest.mark.asyncio
async def test_ensure_default_queue_creates_the_queue_and_role_on_an_empty_backend(sm_with_routing):
    sm = sm_with_routing
    assert await sm.routing.get_queue_config("default") is None

    await sm.ensure_default_queue()

    assert await sm.routing.get_queue_config("default") == QueueConfig(name="default")
    assert await sm.routing.get_queues("default") == {"default"}


@pytest.mark.asyncio
async def test_ensure_default_queue_never_overwrites_an_edited_queue_or_role(sm_with_routing):
    sm = sm_with_routing
    edited = QueueConfig(name="default", max_concurrent=3, priority=2)
    await sm.routing.create_queue_config(edited)
    await sm.routing.create_queue_config(QueueConfig(name="other"))
    await sm.routing.create_role("default", {"default", "other"})

    await sm.ensure_default_queue()

    assert await sm.routing.get_queue_config("default") == edited
    assert await sm.routing.get_queues("default") == {"default", "other"}


@pytest_asyncio.fixture(params=["redis", "sql"])
async def pooled_routing(request, redis, tmp_path):
    """
    Yield a writable routing backend whose concurrent sessions are really separate.

    SQL runs on a file-backed SQLite here: the in-memory engine the other fixtures use
    shares one connection between sessions, so one session's rollback undoes another's
    insert, and a race on it tests the harness, not the backend.
    """
    if request.param == "redis":
        yield RedisRoutingBackend(redis)
        return
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'routing.db'}")
    await run_migrations(engine)
    yield SQLRoutingBackend(async_sessionmaker(engine, expire_on_commit=False))
    await engine.dispose()


@pytest.mark.asyncio
async def test_concurrent_startups_both_succeed(state_manager_real_ta, pooled_routing):
    """A Manager and a Worker starting together each try to create; one wins, neither fails."""
    sm = state_manager_real_ta
    sm.routing = pooled_routing
    sm.get_queue_config = sm.routing.get_queue_config

    await asyncio.gather(sm.ensure_default_queue(), sm.ensure_default_queue())

    assert await sm.routing.get_queue_config("default") == QueueConfig(name="default")
    assert await sm.routing.get_queues("default") == {"default"}


@pytest.mark.asyncio
async def test_ensure_default_queue_leaves_a_static_backend_alone(state_manager_real_ta):
    """The static backend is read-only; its config decides, even one with no default queue."""
    sm = state_manager_real_ta
    sm.routing = StaticRoutingBackend(queues=[QueueConfig(name="only")], roles={"workers": {"only"}})
    sm.get_queue_config = sm.routing.get_queue_config

    await sm.ensure_default_queue()

    assert await sm.routing.get_queue_config("default") is None


# ── queue priority ────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_concurrency_limits_orders_queues_by_priority_highest_first(state_manager, rate_limiter):
    for name, priority in (("low", -1), ("mid", 0), ("high", 5)):
        await state_manager.routing.save_queue_config(QueueConfig(name=name, priority=priority))
    current = {"low": set(), "mid": set(), "high": set()}

    assert await rate_limiter.concurrency_limits({"low", "mid", "high"}, current) == ["high", "mid", "low"]


@pytest.mark.asyncio
async def test_concurrency_limits_rotates_queues_of_equal_priority(state_manager, rate_limiter):
    """Each call moves the next queue of a tie to the front; a higher tier stays ahead of all of them."""
    await state_manager.routing.save_queue_config(QueueConfig(name="top", priority=1))
    for name in ("a", "b", "c"):
        await state_manager.routing.save_queue_config(QueueConfig(name=name))
    current = {q: set() for q in ("top", "a", "b", "c")}
    queues = {"top", "a", "b", "c"}

    orders = [await rate_limiter.concurrency_limits(queues, current) for _ in range(4)]

    assert orders == [
        ["top", "a", "b", "c"],
        ["top", "b", "c", "a"],
        ["top", "c", "a", "b"],
        ["top", "a", "b", "c"],
    ]


@pytest.mark.asyncio
async def test_a_full_high_priority_queue_falls_through_to_a_lower_one(state_manager, rate_limiter):
    await state_manager.routing.save_queue_config(QueueConfig(name="high", priority=1, max_concurrent=1))
    await state_manager.routing.save_queue_config(QueueConfig(name="low"))
    current = {"high": {ULID()}, "low": set()}

    assert await rate_limiter.concurrency_limits({"high", "low"}, current) == ["low"]


@pytest.mark.asyncio
async def test_a_worker_pops_its_highest_priority_queue_first(real_sm):
    """On a real backend: the high-priority queue's task comes out first even though it is newer."""
    await real_sm.routing.save_queue_config(QueueConfig(name="low"))
    await real_sm.routing.save_queue_config(QueueConfig(name="high", priority=10))
    older = Task(id=ULID(), name="t", queue="low", submitted_at=FROZEN_TIME)
    newer = Task(id=ULID(), name="t", queue="high", submitted_at=FROZEN_TIME + dt.timedelta(minutes=1))
    for task in (older, newer):
        task.status = TaskStatus.SUBMITTED
        await real_sm.task_submit.submit_task(task)

    first = await real_sm.get_next_task({"low", "high"}, pop_timeout=1)
    second = await real_sm.get_next_task({"low", "high"}, pop_timeout=1)

    assert first is not None
    assert first.id == newer.id
    assert second is not None
    assert second.id == older.id


@pytest.mark.asyncio
async def test_queues_of_equal_priority_take_turns(real_sm):
    """Two equal queues each holding two tasks are drained alternately, not one queue at a time."""
    for name in ("a", "b"):
        await real_sm.routing.save_queue_config(QueueConfig(name=name))
    for i, queue in enumerate(("a", "a", "b", "b")):
        task = Task(id=ULID(), name="t", queue=queue, submitted_at=FROZEN_TIME + dt.timedelta(seconds=i))
        task.status = TaskStatus.SUBMITTED
        await real_sm.task_submit.submit_task(task)

    popped = [await real_sm.get_next_task({"a", "b"}, pop_timeout=1) for _ in range(4)]

    assert [t.queue for t in popped if t] == ["a", "b", "a", "b"]


# ── multi-root DAGs on rate-limited queues ────────────────────────────────────


@pytest.fixture(params=["redis", "sql"])
def real_sm(request):
    return request.getfixturevalue(
        "state_manager_real_ta" if request.param == "redis" else "state_manager_sql"
    )


async def _limit(sm, queue: str) -> None:
    await sm.routing.save_queue_config(
        QueueConfig(name=queue, rate_numerator=5, rate_denominator=1, rate_period=RatePeriod.MINUTE)
    )


@pytest.mark.asyncio
async def test_submit_dag_rejects_several_roots_when_one_root_queue_is_rate_limited(real_sm):
    """The limit could admit some roots and reject the rest, so the DAG is refused, with nothing written."""
    await _limit(real_sm, "limited")
    free = DAGNode("t", queue="default")
    limited = DAGNode("t", queue="limited")

    with pytest.raises(RateLimitedMultiRootDAGError, match="limited"):
        await real_sm.submit_dag(free, limited, name="t")

    for node in (free, limited):
        assert await real_sm.task_state.get_task(node.id) is None
    assert await real_sm.task_submit.get_next_task({"default", "limited"}, pop_timeout=1) is None


@pytest.mark.asyncio
async def test_submit_dag_accepts_a_single_root_on_a_rate_limited_queue(real_sm):
    await _limit(real_sm, "limited")
    root = DAGNode("t", queue="limited")
    root.then(DAGNode("t", queue="default"), DAGNode("t", queue="default"))

    _, (task,) = await real_sm.submit_dag(root, name="t")

    assert task.status == TaskStatus.SUBMITTED


@pytest.mark.asyncio
async def test_submit_dag_accepts_several_roots_when_no_root_queue_is_rate_limited(real_sm):
    _, submitted = await real_sm.submit_dag(DAGNode("t"), DAGNode("t"), name="t")

    assert [t.status for t in submitted] == [TaskStatus.SUBMITTED, TaskStatus.SUBMITTED]
