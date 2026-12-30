"""
A queue that does not share the task state's transaction (``force_saga``, or another connection).

The task state's own writes are always one transaction. The queue joins it only when the
queue store shares the task state's datastore connection; otherwise StateManager commits the
records first and writes the queue entries after (``UnitOfWork.submit``/``requeue``). These
run every path that writes a queue entry with the queue split off, against the real adapters:
a crash between the commit and the enqueue leaves a task ``SUBMITTED`` in no queue, which the
Cleaner's unclaimed-task check puts back, and a queue entry a cancel could not remove is
dropped by the worker's claim.
"""

from __future__ import annotations

import datetime as dt
from collections import Counter
from typing import Any

import pytest
import pytest_asyncio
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
from jobbers.adapters.sql import (
    SQLCronDAGScheduler,
    SQLDeadQueue,
    SQLTaskScheduler,
    SQLTaskState,
    SQLTaskSubmit,
)
from jobbers.cleaner import Cleaner, CleanerOptions
from jobbers.models.cron_dag import ConcurrencyPolicy, CronDAGEntry
from jobbers.models.dag import DagRunStatus, DAGTaskSpec
from jobbers.models.task import Task, TaskStatus
from jobbers.models.task_config import DeadLetterPolicy
from jobbers.registry import register_task, reset_registry
from jobbers.state_manager import StateManager
from jobbers.task_processor import TaskProcessor
from jobbers.utils.mermaid_dag import parse_mermaid_dag

CALLS: Counter[str] = Counter()
FAIL_ONCE: set[str] = set()
# A tiny age makes every unqueued SUBMITTED task a candidate at once (0 would switch the check off).
NOW = dt.timedelta(microseconds=1)


@pytest.fixture(autouse=True)
def _registry():
    reset_registry()
    CALLS.clear()
    FAIL_ONCE.clear()
    for name in ("work", "next"):

        def _make(task_name: str):
            async def _task(**kwargs: Any) -> dict[str, Any]:
                CALLS[task_name] += 1
                if task_name in FAIL_ONCE:
                    FAIL_ONCE.discard(task_name)
                    raise RuntimeError("boom")
                return {}

            return _task

        register_task(name=name, version=0)(_make(name))
    yield
    reset_registry()


def _wire(sm: StateManager) -> StateManager:
    sm.get_queue_config = sm.routing.get_queue_config  # type: ignore[method-assign]
    sm.get_queues = sm.routing.get_queues  # type: ignore[method-assign]
    sm.get_all_queues = sm.routing.get_all_queues  # type: ignore[method-assign]
    assert sm._queue_shared is False
    return sm


@pytest_asyncio.fixture
async def redis_sm(redis, dummy_routing_backend):
    state = RedisTaskState(redis)
    return _wire(
        StateManager(
            dummy_routing_backend,
            task_state=state,
            task_submit=RedisTaskSubmit(redis, state),
            dead_queue=RedisDeadQueue(redis, state),
            task_scheduler=RedisTaskScheduler(redis, state, dummy_routing_backend.get_all_queues),
            cron_dag_scheduler=RedisCronDAGScheduler(redis),
            cancellation_bus=RedisCancellationBus(redis),
            routing_notifications=RedisRoutingNotifications(redis),
            force_saga=True,
        )
    )


@pytest_asyncio.fixture
async def sql_sm(redis, dummy_routing_backend, session_factory):
    sf = session_factory
    return _wire(
        StateManager(
            dummy_routing_backend,
            task_state=SQLTaskState(sf),
            task_submit=SQLTaskSubmit(sf),
            dead_queue=SQLDeadQueue(sf),
            task_scheduler=SQLTaskScheduler(sf, dummy_routing_backend.get_all_queues),
            cron_dag_scheduler=SQLCronDAGScheduler(sf),
            cancellation_bus=RedisCancellationBus(redis),
            routing_notifications=RedisRoutingNotifications(redis),
            force_saga=True,
        )
    )


@pytest.fixture(params=["redis", "sql"])
def sm(request):
    return request.getfixturevalue(f"{request.param}_sm")


async def _pop(sm) -> Task | None:
    # A timeout of 0 would block forever on Redis when the queue is empty.
    return await sm.task_submit.get_next_task({"default"}, pop_timeout=1)


async def _stored(sm, task_id: ULID) -> Task:
    task = await sm.task_state.get_task(task_id)
    assert task is not None
    return task


async def _drain(sm) -> None:
    while (task := await _pop(sm)) is not None:
        await TaskProcessor(sm).process(task)


async def _run_status(sm, dag_run_id: ULID) -> DagRunStatus:
    run = await sm.get_dag_run(dag_run_id)
    assert run is not None
    return run.status


def test_a_queue_on_the_task_states_connection_shares_its_transaction(
    state_manager_real_ta, state_manager_sql
):
    assert state_manager_real_ta._queue_shared is True
    assert state_manager_sql._queue_shared is True


@pytest.mark.asyncio
async def test_a_dag_runs_to_completion(sm):
    """Successors are submitted record first, queue entry after, and the run completes."""
    dag_run_id, _ = await sm.submit_dag(
        *parse_mermaid_dag('flowchart TD\n    A["work"] --> B["next"]'), name="t"
    )
    await _drain(sm)

    assert await _run_status(sm, dag_run_id) == DagRunStatus.COMPLETE
    assert CALLS == {"work": 1, "next": 1}


@pytest.mark.asyncio
async def test_a_redone_continuation_enqueues_what_it_submits(sm, monkeypatch):
    """
    Batch submits save the records without queue entries and enqueue after.

    The first attempt's successor submit fails, so the task ends CONTINUATION_FAILED; the
    resume's redo goes through ``StateManager.spawn``, whose queue entries follow the commit.
    """
    monkeypatch.setattr("jobbers.task_processor.CONTINUATION_ATTEMPTS", 1)
    dag_run_id, (root,) = await sm.submit_dag(
        *parse_mermaid_dag('flowchart TD\n    A["work"] --> B["next"]'), name="t"
    )
    submit = sm.spawn
    calls = 0

    async def _fail_first(*args: Any, **kwargs: Any) -> list[Task]:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ConnectionError("store down")
        return await submit(*args, **kwargs)

    monkeypatch.setattr(sm, "spawn", _fail_first)
    await _drain(sm)
    assert (await _stored(sm, root.id)).status == TaskStatus.CONTINUATION_FAILED

    await sm.resume_dag_run(dag_run_id)
    await _drain(sm)

    assert await _run_status(sm, dag_run_id) == DagRunStatus.COMPLETE
    assert CALLS == {"work": 1, "next": 1}


@pytest.mark.asyncio
async def test_a_crash_between_the_commit_and_the_enqueue_is_recovered(sm, monkeypatch):
    """The record is committed SUBMITTED and the enqueue never happens: the Cleaner puts it back."""
    enqueue = sm.task_submit.enqueue
    lost: list[ULID] = []

    async def _die_once(task: Task) -> None:
        if not lost:
            lost.append(task.id)
            raise ConnectionError("worker killed")
        await enqueue(task)

    monkeypatch.setattr(sm.task_submit, "enqueue", _die_once)
    task = Task(id=ULID(), name="work", version=0, queue="default")
    with pytest.raises(ConnectionError):
        await sm.submit_tasks_batch([task])

    assert (await _stored(sm, task.id)).status == TaskStatus.SUBMITTED
    assert await _pop(sm) is None

    await Cleaner(sm).run(CleanerOptions(unclaimed_task_age=NOW))
    await _drain(sm)

    assert (await _stored(sm, task.id)).status == TaskStatus.COMPLETED
    assert CALLS == {"work": 1}


@pytest.mark.asyncio
async def test_a_cancelled_tasks_leftover_queue_entry_is_dropped_by_the_claim(sm):
    """A cancel cannot remove a separate queue's entry; the worker that pops it drops it unrun."""
    task = Task(id=ULID(), name="work", version=0, queue="default")
    await sm.submit_tasks_batch([task])
    await sm.request_task_cancellation(task.id)

    popped = await _pop(sm)
    assert popped is not None
    await TaskProcessor(sm).process(popped)

    assert (await _stored(sm, task.id)).status == TaskStatus.CANCELLED
    assert CALLS == {}


@pytest.mark.asyncio
async def test_a_scheduled_task_is_dispatched_into_its_queue(sm):
    task = Task(id=ULID(), name="work", version=0, queue="default")
    await sm.schedule_new_task(task, dt.datetime(2020, 1, 1, tzinfo=dt.UTC))
    due = await sm.task_scheduler.next_due(["default"])
    assert due is not None

    dispatched = await sm.dispatch_scheduled_task(due)

    assert dispatched.status == TaskStatus.SUBMITTED
    assert (await _stored(sm, task.id)).status == TaskStatus.SUBMITTED
    await _drain(sm)
    assert CALLS == {"work": 1}


@pytest.mark.asyncio
async def test_a_retry_and_a_resume_requeue_into_the_queue(sm):
    """An immediate retry and a resume both put the task back: record first, queue entry after."""
    FAIL_ONCE.add("next")
    dag_run_id, _ = await sm.submit_dag(
        *parse_mermaid_dag('flowchart TD\n    A["work"] --> B["next"]'), name="t"
    )
    await _drain(sm)
    assert await _run_status(sm, dag_run_id) == DagRunStatus.PARTIAL_FAILURE

    result = await sm.resume_dag_run(dag_run_id)
    assert len(result.resumed_task_ids) == 1
    assert await _run_status(sm, dag_run_id) == DagRunStatus.RUNNING  # the outcome forget committed
    await _drain(sm)

    assert await _run_status(sm, dag_run_id) == DagRunStatus.COMPLETE
    assert CALLS == {"work": 1, "next": 2}


@pytest.mark.asyncio
async def test_the_cleaner_dead_letters_a_stalled_task_once(sm):
    """A stall with dead_letter_policy=SAVE writes its DLQ entry once, from the transition's unit of work."""
    task = Task(id=ULID(), name="work", version=0, queue="default", status=TaskStatus.STARTED)
    task.max_heartbeat_interval = dt.timedelta(minutes=5)
    task.dead_letter_policy = DeadLetterPolicy.SAVE
    await sm.task_state.save_task(task)
    task.heartbeat_at = dt.datetime.now(dt.UTC) - dt.timedelta(hours=2)
    await sm.task_state.update_task_heartbeat(task)

    adds = Counter[ULID]()
    original = sm.dead_queue.add_to_dlq

    async def add_to_dlq(t, *args, **kwargs):
        adds[t.id] += 1
        return await original(t, *args, **kwargs)

    sm.dead_queue.add_to_dlq = add_to_dlq
    await Cleaner(sm).run(CleanerOptions(stale_time=dt.timedelta(minutes=30)))

    assert (await sm.task_state.get_task(task.id)).status == TaskStatus.STALLED
    assert adds == Counter({task.id: 1})
    assert [t.id for t in await sm.dead_queue.get_by_ids([str(task.id)])] == [task.id]


# ── cron dispatch: the run commits first, the reschedule follows ─────────────────


def _cron_entry() -> CronDAGEntry:
    return CronDAGEntry(
        name="hourly",
        cron_expr="0 * * * *",
        dag_spec=DAGTaskSpec(name="work", version=0, queue="default"),
        concurrency_policy=ConcurrencyPolicy.SKIP_IF_RUNNING,
    )


@pytest.mark.asyncio
async def test_cron_dispatch_submits_the_run_and_reschedules_the_entry(sm):
    entry = _cron_entry()
    run_at = dt.datetime(2026, 1, 1, 12, tzinfo=dt.UTC)
    await sm.cron_dag_scheduler.add(entry, run_at)

    await sm.dispatch_cron_dag(entry, run_at)

    active = await sm.cron_dag_scheduler.get_active_run(entry.id)
    assert active is not None
    root = await sm.task_state.get_task(ULID.from_str(active))
    assert root.status == TaskStatus.SUBMITTED
    assert root.cron_id == entry.id
    assert (
        await sm.task_submit.get_next_task(["default"], pop_timeout=1) is not None
    )  # queued after the commit
    assert await sm.cron_dag_scheduler.get_next_run_at(entry.id) == dt.datetime(2026, 1, 1, 13, tzinfo=dt.UTC)


@pytest.mark.asyncio
async def test_cron_dispatch_crashing_before_the_reschedule_fires_again_not_never(sm):
    """A crash after the run committed leaves the entry due: the occurrence repeats, the schedule survives."""
    entry = _cron_entry()
    run_at = dt.datetime(2026, 1, 1, 12, tzinfo=dt.UTC)
    await sm.cron_dag_scheduler.add(entry, run_at)

    def crash(*args: Any, **kwargs: Any) -> Any:
        raise ConnectionError("cron store lost")

    sm.cron_dag_scheduler.pipeline = crash
    with pytest.raises(ConnectionError):
        await sm.dispatch_cron_dag(entry, run_at)

    assert await sm.cron_dag_scheduler.get_next_run_at(entry.id) == run_at  # still due
    assert await sm.task_submit.get_next_task(["default"], pop_timeout=1) is not None  # the run exists


@pytest.mark.asyncio
async def test_a_task_spawned_just_before_a_cancel_is_in_the_run_the_cancel_lists(sm, monkeypatch):
    """
    The spawn committed before the cancel marked the run; its queue entry follows the commit.

    The cancel lists the run's tasks after marking it, so the task must already be one of
    them when its record commits: its run membership goes with the record, not with the
    queue entry written after. Otherwise the cancel misses it and a worker runs it.
    """
    (root,) = parse_mermaid_dag('flowchart TD\n    A["work"]')
    dag_run_id, _ = await sm.submit_dag(root, name="t")
    late = Task(id=ULID(), name="next", version=0, queue="default", dag_run_id=dag_run_id)
    real = sm.task_submit.enqueue
    cancelled: list[Any] = []

    async def _cancel_lands_before_the_entry(task: Task) -> None:
        if task.id == late.id and not cancelled:
            cancelled.append(await sm.request_dag_cancellation(dag_run_id))
        await real(task)

    monkeypatch.setattr(sm.task_submit, "enqueue", _cancel_lands_before_the_entry)
    await sm.spawn([late.model_copy(deep=True)], register=False)
    monkeypatch.undo()

    assert cancelled
    assert cancelled[0] is not None
    assert late.id in {r.task_id for r in cancelled[0].tasks if r.status == "cancelled"}
    assert (await _stored(sm, late.id)).status == TaskStatus.CANCELLED
    while (popped := await _pop(sm)) is not None:  # leftover entries: each claim fails
        popped.set_status(TaskStatus.STARTED)
        assert not await sm.claim_task(popped)
    assert CALLS["next"] == 0
