import asyncio
import datetime as dt
import os
import shutil
from collections.abc import Callable, Sequence

import pytest
import pytest_asyncio
from redis.exceptions import ResponseError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker
from ulid import ULID

from jobbers.adapters._shared import SharedTaskAdapterMixin
from jobbers.adapters.redis import (
    RedisCancellationBus,
    RedisCronDAGScheduler,
    RedisDeadQueue,
    RedisRoutingNotifications,
    RedisTaskScheduler,
    RedisTaskState,
    RedisTaskSubmit,
)
from jobbers.adapters.redis_json import RedisJSONTaskState, RedisJSONTaskSubmit
from jobbers.adapters.sql import (
    SQLCronDAGScheduler,
    SQLDeadQueue,
    SQLRoutingBackend,
    SQLTaskScheduler,
    SQLTaskState,
    SQLTaskSubmit,
)
from jobbers.constants import DEFAULT_QUEUE
from jobbers.migrations import schema as sql_schema
from jobbers.migrations.runner import run_migrations
from jobbers.models.cron_dag import CronDAGEntry
from jobbers.models.dag import DAGRunDetail, DagRunStatus, ScopeCloseResult
from jobbers.models.queue_config import QueueConfig
from jobbers.models.saga import PendingSagaWrite, SagaWrite
from jobbers.models.task import Task, stored_task_matches
from jobbers.models.task_status import TaskStatus
from jobbers.state_manager import StateManager
from jobbers.utils.sql_engine import create_sql_engine
from tests._redis_helpers import real_redis_connection

# Opt-in: run the SQL tests on this database instead of a SQLite file (see session_factory).
_TEST_SQL_URL = os.environ.get("JOBBERS_TEST_SQL_URL")


@pytest.fixture(autouse=True)
def _no_continuation_retry_delay(monkeypatch):
    """Keep the inline post-processing retry, but without its real waits between attempts."""
    monkeypatch.setattr("jobbers.task_processor.CONTINUATION_RETRY_DELAYS", (0.0,))


@pytest.fixture(autouse=True)
def _reset_app_runtime():
    """Runners install a process-wide app runtime; don't let it leak between tests."""
    from jobbers.apps.loader import set_current_runtime

    set_current_runtime(None)
    yield
    set_current_runtime(None)


@pytest_asyncio.fixture(autouse=True)
async def redis():
    """Fixture to reset the tasks in the real Redis before each test."""
    async with real_redis_connection() as r:
        state = RedisJSONTaskState(r)
        try:
            await state.ensure_index()
        except ResponseError as exc:  # pragma: no cover
            pytest.skip(f"Redis Stack (RediSearch) not available: {exc}")
        yield r


@pytest.fixture(params=["redis_json", "redis"], ids=["redis_json", "redis"])
def task_adapter(redis, request):
    """Fixture providing a (state, submit) pair parametrized over both Redis implementations."""
    if request.param == "redis":
        state = RedisTaskState(redis)
        return state, RedisTaskSubmit(redis, state)
    state_json = RedisJSONTaskState(redis)
    return state_json, RedisJSONTaskSubmit(redis, state_json)


@pytest_asyncio.fixture
async def routing_backend(session_factory):
    """SQLRoutingBackend backed by the file-backed SQLite session factory."""
    return SQLRoutingBackend(session_factory)


class DummyTaskState:
    """
    In-memory TaskStateProtocol stub: the unstaged half of ``AtomicDummyTaskState``.

    StateManager requires an atomic task state, so it is not used on its own there; the
    DLQ and scheduler adapters in the fixtures take it as their task reader. Heartbeat
    tracking is in-memory so that get_stale_tasks() can return results without a real
    Redis sorted set.
    """

    TASKS_BY_QUEUE = SharedTaskAdapterMixin.TASKS_BY_QUEUE
    TASK_DETAILS = SharedTaskAdapterMixin.TASK_DETAILS
    HEARTBEAT_SCORES = SharedTaskAdapterMixin.HEARTBEAT_SCORES
    TASK_BY_TYPE_IDX = SharedTaskAdapterMixin.TASK_BY_TYPE_IDX
    QUEUE_RATE_LIMITER = SharedTaskAdapterMixin.QUEUE_RATE_LIMITER
    DLQ_MISSING_DATA = SharedTaskAdapterMixin.DLQ_MISSING_DATA

    def __init__(self) -> None:
        self._store: dict[ULID, Task] = {}
        self._heartbeats: dict[ULID, float] = {}
        self._cancelling: set[ULID] = set()
        self._cancel_requests: set[ULID] = set()
        self._saga_writes: dict[tuple[SagaWrite, ULID], PendingSagaWrite] = {}
        # (dag_run_id, task_id, closed) for every register_dag_run_task call.
        self.registered_dag_run_tasks: list[tuple[ULID, ULID, bool]] = []
        # Every scope operation, in call order (see the scope methods below).
        self.scope_calls: list[tuple[object, ...]] = []

    # ── TaskStateProtocol: reads ──────────────────────────────────────────────

    async def get_task(self, task_id: ULID) -> Task | None:
        return self._store.get(task_id)

    async def get_tasks_bulk(self, task_ids: list[ULID]) -> list[Task | None]:
        return [self._store.get(tid) for tid in task_ids]

    async def task_exists(self, task_id: ULID) -> bool:
        return task_id in self._store

    async def get_unqueued_submitted_tasks(self, queues: object, submitted_before: dt.datetime) -> list[Task]:
        # The dummy keeps no queue membership of its own; the real backends are tested in
        # test_task_state_common.py and test_unclaimed_tasks.py.
        return []

    async def get_frozen_continuations(self, completed_before: dt.datetime) -> list[Task]:
        return [
            t
            for t in self._store.values()
            if t.dag_run_id is not None
            and t.status == TaskStatus.COMPLETED
            and t.continuation_pending
            and t.completed_at is not None
            and t.completed_at < completed_before
        ]

    async def get_active_tasks(self, queues: object) -> list[Task]:
        return [t for tid, t in self._store.items() if tid in self._heartbeats]

    async def get_stale_tasks(self, queues: object, stale_time: dt.timedelta):  # type: ignore[return]
        cutoff = (dt.datetime.now(dt.UTC) - stale_time).timestamp()
        for task_id, score in list(self._heartbeats.items()):
            if score < cutoff:
                task = self._store.get(task_id)
                if task is not None:
                    # Real backends always deserialize a fresh object per read, decoupled
                    # from whatever the caller does to it afterward -- yield a copy here
                    # too, so mutating the snapshot (e.g. clean()'s task.set_status(STALLED))
                    # doesn't corrupt the "stored" object a later CAS check reads against.
                    yield task.model_copy(deep=True)

    async def get_all_tasks(self, pagination: object) -> list[Task]:
        raise NotImplementedError("DummyTaskState.get_all_tasks")

    async def update_task_heartbeat(self, task: Task) -> None:
        assert task.heartbeat_at is not None
        self._heartbeats[task.id] = task.heartbeat_at.timestamp()

    async def refresh_task_heartbeat(self, task: Task) -> None:
        assert task.heartbeat_at is not None
        if task.id in self._heartbeats:
            self._heartbeats[task.id] = task.heartbeat_at.timestamp()

    async def remove_task_heartbeat(self, task: Task) -> None:
        self._heartbeats.pop(task.id, None)
        self._cancel_requests.discard(task.id)

    async def request_task_cancel(self, task: Task) -> bool:
        if task.id not in self._heartbeats:
            return False
        self._cancel_requests.add(task.id)
        return True

    async def get_cancel_requests(
        self, task_ids: Sequence[ULID], dag_run_ids: Sequence[ULID]
    ) -> tuple[set[ULID], set[ULID]]:
        return set(task_ids) & self._cancel_requests, set(dag_run_ids) & self._cancelling

    async def clear_saga_write(self, write: PendingSagaWrite) -> None:
        if self._saga_writes.get((write.kind, write.task_id)) == write:
            del self._saga_writes[(write.kind, write.task_id)]

    async def get_saga_writes(
        self, kind: SagaWrite, recorded_before: dt.datetime, limit: int = 500
    ) -> list[PendingSagaWrite]:
        old = [w for (k, _), w in self._saga_writes.items() if k == kind and w.recorded_at < recorded_before]
        return sorted(old, key=lambda w: w.recorded_at)[:limit]

    async def init_fan_in(
        self, dag_run_id: ULID, fan_in_key: str, predecessor_ids: object, ttl: int | None = None
    ) -> None:
        pass

    async def fan_in_complete(self, dag_run_id: ULID, fan_in_key: str, task_id: ULID) -> int:
        raise NotImplementedError("DummyTaskState.fan_in_complete")

    async def get_fan_in_members(self, dag_run_id: ULID, fan_in_key: str) -> list[ULID]:
        raise NotImplementedError("DummyTaskState.get_fan_in_members")

    async def get_fan_in_remaining(self, dag_run_id: ULID, fan_in_key: str) -> int | None:
        raise NotImplementedError("DummyTaskState.get_fan_in_remaining")

    async def get_dag_runs(self, pagination: object) -> object:
        raise NotImplementedError("DummyTaskState.get_dag_runs")

    async def get_dag_run(self, dag_run_id: ULID) -> DAGRunDetail | None:
        """Derive run detail from _store rather than tracking a separate index."""
        task_ids = [tid for tid, t in self._store.items() if t.dag_run_id == dag_run_id]
        if not task_ids:
            return None
        return DAGRunDetail(
            dag_run_id=dag_run_id,
            name=str(dag_run_id),
            status=DagRunStatus.RUNNING,
            submitted_at=dt.datetime.now(dt.UTC),
            task_ids=task_ids,
        )

    async def clean_dag_runs(
        self, now: object, max_age: object, *, include_in_progress: bool = False
    ) -> None:
        raise NotImplementedError("DummyTaskState.clean_dag_runs")

    async def close_dag_run_task(self, dag_run_id: ULID, task_id: ULID) -> int:
        raise NotImplementedError("DummyTaskState.close_dag_run_task")

    async def register_dag_run_task(self, dag_run_id: ULID, task_id: ULID, *, closed: bool) -> None:
        """Record direct run membership so _stage_terminal_record's bookkeeping is assertable."""
        self.registered_dag_run_tasks.append((dag_run_id, task_id, closed))

    async def record_dag_run_task_terminal(self, dag_run_id: ULID, task_id: ULID, outcome: object) -> None:
        """No-op: saga-mode tests exercising this only assert on the task-save sequence."""

    async def mark_dag_run_cancelling(self, dag_run_id: ULID) -> bool:
        if await self.get_dag_run(dag_run_id) is None:
            return False
        self._cancelling.add(dag_run_id)
        return True

    async def is_dag_run_cancelling(self, dag_run_id: ULID) -> bool:
        return dag_run_id in self._cancelling

    async def clear_dag_run_cancellation(self, dag_run_id: ULID) -> None:
        self._cancelling.discard(dag_run_id)

    async def forget_dag_run_task_outcomes(self, dag_run_id: ULID, task_ids: list[ULID]) -> None:
        """No-op: saga-mode tests exercising this only assert on the task-save/enqueue sequence."""

    async def dag_run_fan_in_alive(self, dag_run_id: ULID) -> bool:
        raise NotImplementedError("DummyTaskState.dag_run_fan_in_alive")

    async def refresh_dag_run_fan_in_ttl(self, dag_run_id: ULID, ttl: int | None = None) -> None:
        """No-op: saga-mode tests exercising this only assert on the task-save/enqueue sequence."""

    async def discard_dag_run_fan_ins(self, dag_run_id: ULID) -> None:
        """No-op: init_fan_in records nothing here."""

    # Arm-instance scopes: recorded, not modelled. Scope semantics (counts, terminals,
    # cascade) are covered against the real adapters in test_task_state_common.py; an
    # orchestration test only needs to see that the calls were made.
    async def init_fanout(self, dag_run_id: ULID, fanout: object, ttl: int | None = None) -> None:
        self.scope_calls.append(("init_fanout", dag_run_id, fanout))

    async def register_scope_tasks(
        self,
        dag_run_id: ULID,
        scope_id: ULID,
        task_ids: list[ULID],
        *,
        registrant: ULID | None,
    ) -> None:
        self.scope_calls.append(("register", scope_id, list(task_ids), registrant))

    async def close_scope_task(
        self, dag_run_id: ULID, scope_id: ULID, task_id: ULID, *, terminal_id: ULID | None
    ) -> ScopeCloseResult:
        self.scope_calls.append(("close", scope_id, task_id, terminal_id))
        return ScopeCloseResult(remaining=1)

    async def get_fanout_terminals(self, dag_run_id: ULID, fanout_id: ULID) -> list[ULID]:
        return []

    async def get_scope_fanout(self, dag_run_id: ULID, scope_id: ULID) -> tuple[ULID, int] | None:
        return None

    async def reopen_scope_task(self, dag_run_id: ULID, scope_id: ULID, task_id: ULID) -> None:
        self.scope_calls.append(("reopen", scope_id, task_id))

    async def ensure_index(self) -> None:
        raise NotImplementedError("DummyTaskState.ensure_index")

    async def drop_stale_indexes(self) -> list[str]:
        raise NotImplementedError("DummyTaskState.drop_stale_indexes")

    async def clean_terminal_tasks(self, now: object, max_age: object) -> None:
        raise NotImplementedError("DummyTaskState.clean_terminal_tasks")

    # ── TaskStateProtocol: write ──────────────────────────────────────────────

    async def save_task(self, task: Task) -> Task:
        self._store[task.id] = task
        return task

    async def delete_tasks_if(self, task_ids: list[ULID], deletable: Callable[[Task], bool]) -> list[Task]:
        deleted = [t for t in (self._store.get(i) for i in task_ids) if t is not None and deletable(t)]
        for task in deleted:
            self._store.pop(task.id, None)
            self._heartbeats.pop(task.id, None)
        return deleted

    def __getattr__(self, name: str) -> object:
        raise NotImplementedError(f"DummyTaskState.{name} is not implemented")


class AtomicDummyTaskState(DummyTaskState):
    """
    AtomicTaskStateProtocol + AtomicDagRunProtocol stub: pipeline staging on top of DummyTaskState.

    Pipeline-staged writes also update the in-memory _store so assertions against
    _store still work even when operations went through a pipeline. Its queue writes go
    to the Redis pipeline; ``DummyTaskSubmit`` shares its key only when given it, so a
    fixture chooses whether the queue joins the transaction.
    """

    def __init__(self, data_store: object) -> None:
        super().__init__()
        self._data_store = data_store

    # ── AtomicTaskStateProtocol: backend identity + pipeline ──────────────────

    @property
    def backend_key(self) -> str:
        return str(id(self._data_store))

    def pipeline(self, transaction: bool = True) -> object:
        return self._data_store.pipeline(transaction=transaction)  # type: ignore[union-attr]

    # ── AtomicTaskStateProtocol: pipeline-staged writes ──────────────────────

    async def read_for_watch(self, pipe: object, task_id: ULID) -> Task | None:
        return self._store.get(task_id)

    def stage_save(self, pipe: object, task: Task) -> None:
        self._store[task.id] = task

    def stage_requeue(self, pipe: object, task: Task) -> None:
        assert task.submitted_at
        pipe.zadd(self.TASKS_BY_QUEUE(queue=task.queue), {bytes(task.id): task.submitted_at.timestamp()})  # type: ignore[union-attr]
        self._store[task.id] = task

    def stage_submit_task(self, pipe: object, task: Task) -> None:
        assert task.submitted_at
        pipe.zadd(self.TASKS_BY_QUEUE(queue=task.queue), {bytes(task.id): task.submitted_at.timestamp()})  # type: ignore[union-attr]
        self._store[task.id] = task

    def stage_register_dag_run(self, pipe: object, task: Task) -> None:
        """Membership goes with the record; this stub does not track it on submit."""

    def stage_remove_from_queue(self, pipe: object, task: Task) -> None:
        pipe.zrem(self.TASKS_BY_QUEUE(queue=task.queue), bytes(task.id))  # type: ignore[union-attr]
        pipe.srem(self.TASK_BY_TYPE_IDX(name=task.name), bytes(task.id))  # type: ignore[union-attr]

    def stage_set_heartbeat(self, pipe: object, task: Task) -> None:
        assert task.heartbeat_at is not None
        pipe.zadd(  # type: ignore[union-attr]
            self.HEARTBEAT_SCORES(queue=task.queue), {bytes(task.id): task.heartbeat_at.timestamp()}
        )
        self._heartbeats[task.id] = task.heartbeat_at.timestamp()

    def stage_remove_heartbeat(self, pipe: object, task: Task) -> None:
        pipe.zrem(self.HEARTBEAT_SCORES(queue=task.queue), bytes(task.id))  # type: ignore[union-attr]
        self._heartbeats.pop(task.id, None)
        self._cancel_requests.discard(task.id)

    def stage_record_saga_write(self, pipe: object, write: PendingSagaWrite) -> None:
        self._saga_writes[(write.kind, write.task_id)] = write

    def stage_reopen_scope_task(self, pipe: object, dag_run_id: ULID, scope_id: ULID, task_id: ULID) -> None:
        self.scope_calls.append(("reopen", scope_id, task_id))

    def stage_forget_dag_run_task_outcomes(
        self, pipe: object, dag_run_id: ULID, task_ids: list[ULID]
    ) -> None:
        """No-op, as ``forget_dag_run_task_outcomes``."""

    def stage_record_dag_run_task_terminal(
        self, pipe: object, dag_run_id: ULID, task_id: ULID, outcome: object
    ) -> None:
        """No-op, as ``record_dag_run_task_terminal``."""

    def stage_close_dag_run_task(self, pipe: object, dag_run_id: ULID, task_id: ULID) -> None:
        raise NotImplementedError("AtomicDummyTaskState.stage_close_dag_run_task")

    async def atomic_save_if_status(
        self,
        task: Task,
        expected: object,
        stage_extra: object,
        *,
        require: object = None,
        with_heartbeat: bool = False,
        unless_cancelling: ULID | None = None,
    ) -> bool:
        return (
            await self.atomic_save_if_status_results(
                task, expected, stage_extra, require=require, unless_cancelling=unless_cancelling
            )
            is not None
        )

    async def atomic_save_if_status_results(
        self,
        task: Task,
        expected: object,
        stage_extra: object,
        *,
        require: object = None,
        with_heartbeat: bool = False,
        unless_cancelling: ULID | None = None,
    ) -> list[object] | None:
        current = self._store.get(task.id)
        if not stored_task_matches(current, expected, require):  # type: ignore[arg-type]
            return None
        if unless_cancelling is not None and await self.is_dag_run_cancelling(unless_cancelling):
            return None
        pipe = self._data_store.pipeline(transaction=True)  # type: ignore[union-attr]
        self.stage_save(pipe, task)
        stage_extra(pipe)  # type: ignore[operator]
        return await pipe.execute()

    def stage_init_fan_in(
        self, pipe: object, dag_run_id: ULID, fan_in_key: str, predecessor_ids: object, ttl: int | None = None
    ) -> None:
        pass

    async def stage_init_fanout(
        self, pipe: object, dag_run_id: ULID, fanout: object, ttl: int | None = None
    ) -> None:
        self.scope_calls.append(("init_fanout", dag_run_id, fanout))

    async def transact_on_records(self, task_ids: list[ULID], plan: object, *, runs: object = ()) -> bool:
        cancelling = frozenset([r for r in runs if await self.is_dag_run_cancelling(r)])  # type: ignore[attr-defined]
        stage = plan([self._store.get(t) for t in task_ids], cancelling)  # type: ignore[operator]
        if stage is None:
            return False
        pipe = self._data_store.pipeline(transaction=True)  # type: ignore[union-attr]
        await stage(pipe)
        await pipe.execute()
        return True

    async def stage_register_scope_tasks(
        self, pipe: object, dag_run_id: ULID, scope_id: ULID, task_ids: list[ULID], *, registrant: ULID | None
    ) -> None:
        await self.register_scope_tasks(dag_run_id, scope_id, task_ids, registrant=registrant)

    def stage_register_dag_run_task(
        self, pipe: object, dag_run_id: ULID, task_id: ULID, *, closed: bool
    ) -> None:
        """Record membership as the unstaged call does, so either mode is assertable the same way."""
        self.registered_dag_run_tasks.append((dag_run_id, task_id, closed))


class DummyTaskSubmit:
    """
    TaskSubmitProtocol stub that shares the _store dict with a DummyTaskState.

    submit_task/enqueue write into the shared store so that get_task() on the paired
    DummyTaskState immediately reflects submitted tasks. Queue membership is tracked
    separately in ``queued`` so saga-mode tests can assert a task was actually
    enqueued, not just that its blob was saved. Given the task state's *backend_key*, its
    writes are staged into the task state's transaction; otherwise they run after it.
    """

    def __init__(self, store: dict, backend_key: str = "dummy-task-submit") -> None:
        self._store = store
        self._backend_key = backend_key
        self.queued: set[ULID] = set()

    @property
    def backend_key(self) -> str:
        return self._backend_key

    async def submit_task(self, task: Task) -> bool:
        self._store[task.id] = task
        self.queued.add(task.id)
        return True

    async def enqueue(self, task: Task) -> None:
        """Saga-safe re-enqueue: record queue membership without touching the blob store."""
        self.queued.add(task.id)

    async def submit_rate_limited_task(self, task: Task, queue_config: object) -> bool:
        raise NotImplementedError("DummyTaskSubmit.submit_rate_limited_task")

    async def clean_rate_limiter(self, queues: object, now: object, rate_limit_age: object) -> None:
        pass

    async def get_next_task(self, queues: object, pop_timeout: float = 0) -> Task | None:
        raise NotImplementedError("DummyTaskSubmit.get_next_task")

    def __getattr__(self, name: str) -> object:
        raise NotImplementedError(f"DummyTaskSubmit.{name} is not implemented")


class DummyDeadQueue:
    """
    Non-atomic DeadQueueProtocol stub for saga-mode StateManager tests.

    Does NOT implement AtomicDeadQueueProtocol, so StateManager sets _atomic_dlq=None
    when this is the dead queue.  All operations are purely in-memory.
    """

    def __init__(self) -> None:
        self._entries: dict[str, Task] = {}

    async def add_to_dlq(self, task: Task, failed_at: dt.datetime) -> None:
        self._entries[str(task.id)] = task

    async def remove_from_dlq(self, task_id: object, queue: str, name: str) -> None:
        self._entries.pop(str(task_id), None)

    async def get_by_ids(self, task_ids: list[str]) -> list[Task]:
        return [self._entries[tid] for tid in task_ids if tid in self._entries]

    async def get_by_filter(
        self,
        queue: str | None = None,
        task_name: str | None = None,
        task_version: int | None = None,
        limit: int = 100,
    ) -> list[Task]:
        results = list(self._entries.values())
        if queue is not None:
            results = [t for t in results if t.queue == queue]
        if task_name is not None:
            results = [t for t in results if t.name == task_name]
        if task_version is not None:
            results = [t for t in results if t.version == task_version]
        return results[:limit]

    async def get_history(self, task_id: str) -> list[dict]:
        task = self._entries.get(task_id)
        if task is None:
            return []
        return [{"attempt": i, "error": e} for i, e in enumerate(task.errors or [])]

    async def remove_many(self, task_ids: list[str]) -> None:
        for tid in task_ids:
            self._entries.pop(tid, None)

    async def clean(self, earlier_than: dt.datetime) -> None:
        pass

    async def ensure_index(self) -> None:
        pass

    async def drop_stale_indexes(self) -> list[str]:
        return []


class DummyTaskScheduler:
    """
    Non-atomic TaskSchedulerProtocol stub for saga-mode StateManager tests.

    Does NOT implement AtomicTaskSchedulerProtocol, so StateManager sets
    _atomic_scheduler=None when this is the task scheduler.  All operations
    are purely in-memory.
    """

    def __init__(self) -> None:
        self._entries: dict[ULID, tuple[Task, dt.datetime]] = {}

    async def add(self, task: Task, run_at: dt.datetime) -> None:
        self._entries[task.id] = (task, run_at)

    async def remove(self, task_id: ULID, queue: str) -> None:
        self._entries.pop(task_id, None)

    async def get_run_at(self, task_id: ULID) -> dt.datetime | None:
        entry = self._entries.get(task_id)
        return entry[1] if entry else None

    async def next_due(self, queues: object, now: dt.datetime | None = None) -> Task | None:
        now = now or dt.datetime.now(dt.UTC)
        for task_id, (task, run_at) in list(self._entries.items()):
            if run_at <= now:
                del self._entries[task_id]
                return task
        return None

    async def next_due_bulk(
        self, queues: object, limit: int = 10, now: dt.datetime | None = None
    ) -> list[tuple[Task, dt.datetime]]:
        now = now or dt.datetime.now(dt.UTC)
        results = []
        for task_id, (task, run_at) in list(self._entries.items()):
            if run_at <= now:
                del self._entries[task_id]
                results.append((task, run_at))
                if len(results) >= limit:
                    break
        return results

    async def get_by_filter(
        self,
        queue: str | None = None,
        task_name: str | None = None,
        task_version: int | None = None,
        limit: int = 10,
        start_after: str | None = None,
    ) -> list[tuple[Task, dt.datetime]]:
        results = [
            (t, run_at)
            for t, run_at in self._entries.values()
            if (queue is None or t.queue == queue)
            and (task_name is None or t.name == task_name)
            and (task_version is None or t.version == task_version)
        ]
        return results[:limit]

    async def scheduled_queues(self) -> set[str]:
        return {t.queue for t, _ in self._entries.values()}


class DummyCronDAGScheduler:
    """
    Non-atomic CronDAGSchedulerProtocol stub for saga-mode StateManager tests.

    Does NOT implement AtomicCronDAGSchedulerProtocol, so StateManager sets
    _atomic_cron=None when this is the cron scheduler.  All operations are
    purely in-memory.
    """

    def __init__(self) -> None:
        self._entries: dict[ULID, tuple[CronDAGEntry, dt.datetime | None]] = {}
        self._active_runs: dict[ULID, str] = {}
        self._dispatch_locks: dict[ULID, dt.datetime] = {}

    async def add(self, entry: CronDAGEntry, next_run_at: dt.datetime) -> None:
        self._entries[entry.id] = (entry, next_run_at)

    async def remove(self, entry_id: ULID) -> None:
        self._entries.pop(entry_id, None)

    async def get(self, entry_id: ULID) -> CronDAGEntry | None:
        pair = self._entries.get(entry_id)
        return pair[0] if pair else None

    async def get_next_run_at(self, entry_id: ULID) -> dt.datetime | None:
        pair = self._entries.get(entry_id)
        return pair[1] if pair else None

    async def next_due_bulk(
        self, limit: int = 10, now: dt.datetime | None = None
    ) -> list[tuple[CronDAGEntry, dt.datetime]]:
        now = now or dt.datetime.now(dt.UTC)
        results = []
        for entry_id, (entry, run_at) in list(self._entries.items()):
            if run_at is not None and run_at <= now:
                self._entries[entry_id] = (entry, None)
                results.append((entry, run_at))
                if len(results) >= limit:
                    break
        return results

    async def reschedule(self, entry_id: ULID, next_run_at: dt.datetime) -> None:
        pair = self._entries.get(entry_id)
        if pair:
            self._entries[entry_id] = (pair[0], next_run_at)

    async def list(
        self, offset: int = 0, limit: int = 50
    ) -> tuple[list[tuple[CronDAGEntry, dt.datetime | None]], int]:
        items = [(e, r) for e, r in self._entries.values() if r is not None]
        total = len(items)
        return items[offset : offset + limit], total

    async def set_active_run(self, cron_id: ULID, task_id: ULID, ttl: int = 86400, nx: bool = False) -> bool:
        if nx and cron_id in self._active_runs:
            return False
        self._active_runs[cron_id] = str(task_id)
        return True

    async def get_active_run(self, cron_id: ULID) -> str | None:
        return self._active_runs.get(cron_id)

    async def clear_active_run(self, cron_id: ULID) -> None:
        self._active_runs.pop(cron_id, None)

    async def try_acquire_dispatch_lock(self, cron_id: ULID, ttl: int = 60) -> bool:
        now = dt.datetime.now(dt.UTC)
        expires_at = self._dispatch_locks.get(cron_id)
        if expires_at is not None and expires_at > now:
            return False
        self._dispatch_locks[cron_id] = now + dt.timedelta(seconds=ttl)
        return True

    async def release_dispatch_lock(self, cron_id: ULID) -> None:
        self._dispatch_locks.pop(cron_id, None)


def _make_state_manager(
    redis: object,
    routing: object,
    task_state: object,
    task_submit: object,
    dead_queue: object,
    task_scheduler: object,
    cron_dag_scheduler: object,
    force_saga: bool = False,
) -> StateManager:
    sm = StateManager(
        routing,
        task_state=task_state,
        task_submit=task_submit,
        dead_queue=dead_queue,
        task_scheduler=task_scheduler,
        cron_dag_scheduler=cron_dag_scheduler,
        cancellation_bus=RedisCancellationBus(redis),
        routing_notifications=RedisRoutingNotifications(redis),
        force_saga=force_saga,
    )
    sm.get_queue_config = sm.routing.get_queue_config
    sm.get_queues = sm.routing.get_queues
    sm.get_all_queues = sm.routing.get_all_queues
    return sm


@pytest.fixture
def dummy_task_adapter(redis: object) -> AtomicDummyTaskState:
    """Fixture providing a fresh AtomicDummyTaskState backed by the test Redis for each test."""
    return AtomicDummyTaskState(redis)


@pytest_asyncio.fixture
async def state_manager(redis, dummy_routing_backend):
    """StateManager backed by AtomicDummyTaskState + DummyTaskSubmit + DummyRoutingBackend, every store shared."""
    task_state = AtomicDummyTaskState(redis)
    task_submit = DummyTaskSubmit(task_state._store, task_state.backend_key)
    return _make_state_manager(
        redis,
        dummy_routing_backend,
        task_state=task_state,
        task_submit=task_submit,
        dead_queue=RedisDeadQueue(redis, task_state),
        task_scheduler=RedisTaskScheduler(redis, task_state, dummy_routing_backend.get_all_queues),
        cron_dag_scheduler=RedisCronDAGScheduler(redis),
    )


@pytest_asyncio.fixture
async def state_manager_real_ta(redis, dummy_routing_backend):
    """StateManager backed by RedisTaskState/RedisTaskSubmit + DummyRoutingBackend for tests that exercise the full adapter call path."""
    task_state = RedisTaskState(redis)
    task_submit = RedisTaskSubmit(redis, task_state)
    sm = StateManager(
        dummy_routing_backend,
        task_state=task_state,
        task_submit=task_submit,
        dead_queue=RedisDeadQueue(redis, task_state),
        task_scheduler=RedisTaskScheduler(redis, task_state, dummy_routing_backend.get_all_queues),
        cron_dag_scheduler=RedisCronDAGScheduler(redis),
        cancellation_bus=RedisCancellationBus(redis),
        routing_notifications=RedisRoutingNotifications(redis),
    )
    sm.get_queue_config = sm.routing.get_queue_config
    sm.get_queues = sm.routing.get_queues
    sm.get_all_queues = sm.routing.get_all_queues
    return sm


@pytest_asyncio.fixture
async def state_manager_sql(redis, dummy_routing_backend, session_factory):
    """
    StateManager backed by the SQL adapters over file-backed SQLite.

    The SQL counterpart of ``state_manager_real_ta``: real row locks, real transactions,
    real scope tables. Every store is SQL, so it runs in atomic pipeline mode, as an
    all-SQL deployment does. The cancellation bus and routing notifications stay on
    the real Redis; there are no SQL implementations of those.
    """
    task_state = SQLTaskState(session_factory)
    sm = StateManager(
        dummy_routing_backend,
        task_state=task_state,
        task_submit=SQLTaskSubmit(session_factory),
        dead_queue=SQLDeadQueue(session_factory),
        task_scheduler=SQLTaskScheduler(session_factory, dummy_routing_backend.get_all_queues),
        cron_dag_scheduler=SQLCronDAGScheduler(session_factory),
        cancellation_bus=RedisCancellationBus(redis),
        routing_notifications=RedisRoutingNotifications(redis),
    )
    sm.get_queue_config = sm.routing.get_queue_config
    sm.get_queues = sm.routing.get_queues
    sm.get_all_queues = sm.routing.get_all_queues
    return sm


@pytest_asyncio.fixture
async def saga_state_manager(redis, dummy_routing_backend):
    """
    StateManager with ``force_saga=True``: every store but the task state written after its commit.

    The task state's own writes are still one transaction; the queue (DummyTaskSubmit's
    ``enqueue``), DLQ, scheduler and cron writes run after it, exercising every saga-mode
    path. The DLQ, scheduler, and cron adapters are still backed by real Redis so that
    add/remove helpers in tests work as expected.
    """
    task_state = AtomicDummyTaskState(redis)
    task_submit = DummyTaskSubmit(task_state._store, task_state.backend_key)
    return _make_state_manager(
        redis,
        dummy_routing_backend,
        task_state=task_state,
        task_submit=task_submit,
        dead_queue=RedisDeadQueue(redis, task_state),
        task_scheduler=RedisTaskScheduler(redis, task_state, dummy_routing_backend.get_all_queues),
        cron_dag_scheduler=RedisCronDAGScheduler(redis),
        force_saga=True,
    )


@pytest_asyncio.fixture
async def cron_saga_state_manager(redis, dummy_routing_backend):
    """
    StateManager with AtomicDummyTaskState + DummyCronDAGScheduler.

    _atomic_cron is None (DummyCronDAGScheduler is non-atomic) while
    _atomic_state is not None.  This exercises the non-pipeline cron dispatch
    and complete_task paths (a cron root task's active-run clear run after the commit
    in complete_task and the ``else`` branch in dispatch_cron_dag).
    """
    task_state = AtomicDummyTaskState(redis)
    task_submit = DummyTaskSubmit(task_state._store, task_state.backend_key)
    cron = DummyCronDAGScheduler()
    return _make_state_manager(
        redis,
        dummy_routing_backend,
        task_state=task_state,
        task_submit=task_submit,
        dead_queue=RedisDeadQueue(redis, task_state),
        task_scheduler=RedisTaskScheduler(redis, task_state, dummy_routing_backend.get_all_queues),
        cron_dag_scheduler=cron,
    )


class DummyRoutingBackend:
    """
    In-memory RoutingBackendProtocol stub for orchestration tests.

    All protocol methods are implemented with plain dicts. Intended for
    StateManager / task-route tests that need a routing backend without
    depending on a real database or Redis.
    """

    def __init__(self) -> None:
        self._queues: dict[str, QueueConfig] = {}
        self._roles: dict[str, set[str]] = {}

    async def drop_stale_indexes(self) -> list[str]:
        return []

    # ── Queue CRUD ────────────────────────────────────────────────────────────

    async def get_queue_config(self, queue: str) -> QueueConfig | None:
        return self._queues.get(queue)

    async def save_queue_config(self, queue_config: QueueConfig) -> None:
        self._queues[queue_config.name] = queue_config

    async def create_queue_config(self, queue_config: QueueConfig) -> bool:
        if queue_config.name in self._queues:
            return False
        self._queues[queue_config.name] = queue_config
        return True

    async def delete_queue(self, queue_name: str) -> list[str]:
        self._queues.pop(queue_name, None)
        affected = []
        for role, queues in self._roles.items():
            if queue_name in queues:
                queues.discard(queue_name)
                affected.append(role)
        return affected

    async def get_all_queues(self) -> list[str]:
        return sorted(self._queues)

    # ── Role CRUD ─────────────────────────────────────────────────────────────

    async def get_queues(self, role: str) -> set[str]:
        return set(self._roles.get(role, set()))

    async def save_role(self, role: str, queues_set: set[str]) -> None:
        self._roles[role] = set(queues_set)

    async def create_role(self, role: str, queues_set: set[str]) -> bool:
        if role in self._roles:
            return False
        self._roles[role] = set(queues_set)
        return True

    async def get_all_roles(self) -> list[str]:
        return sorted(self._roles)

    async def delete_role(self, role: str) -> None:
        self._roles.pop(role, None)

    # ── Role discovery ────────────────────────────────────────────────────────

    async def get_roles_for_queue(self, queue_name: str) -> list[str]:
        return [role for role, queues in self._roles.items() if queue_name in queues]


@pytest.fixture
def dummy_routing_backend() -> DummyRoutingBackend:
    """
    Fixture providing a fresh DummyRoutingBackend for each test.

    It holds the ``default`` queue, as every deployment on a writable backend does once
    a Manager or Worker has started (``StateManager.ensure_default_queue``).
    """
    backend = DummyRoutingBackend()
    backend._queues[DEFAULT_QUEUE] = QueueConfig(name=DEFAULT_QUEUE)
    return backend


@pytest.fixture(scope="session")
def _sqlite_schema_template(tmp_path_factory):
    """
    Build a SQLite file with the schema applied, once per session.

    Applying the schema costs about 60 ms; copying this file about 4 ms, and the SQL
    tests number in the hundreds.
    """
    path = tmp_path_factory.mktemp("sql-template") / "jobbers.db"

    async def _build() -> None:
        engine = create_sql_engine(f"sqlite+aiosqlite:///{path}")
        await run_migrations(engine)
        await engine.dispose()

    asyncio.run(_build())
    return path


# Empties every table in one round trip, children first. DELETE, not TRUNCATE: a test
# leaves a few rows, and TRUNCATE's per-table locks and file swaps cost about 270 ms a
# test on Postgres against about 4 ms for this. No table has an auto-increment id to reset.
_EMPTY_TABLES = (
    "DO $$ BEGIN "
    + " ".join(f'DELETE FROM "{t.name}";' for t in reversed(sql_schema.metadata.sorted_tables))
    + " END $$"
)


@pytest.fixture(scope="session")
def _test_sql_schema():
    """
    Rebuild the schema of ``JOBBERS_TEST_SQL_URL``'s database once per session; None without it.

    Each test then empties the tables (``session_factory``) instead of dropping and
    re-creating them, which cost tens of DDL statements a test on Postgres.
    """
    if not _TEST_SQL_URL:
        return None

    async def _build() -> None:
        engine = create_sql_engine(_TEST_SQL_URL)
        async with engine.begin() as conn:
            await conn.run_sync(sql_schema.metadata.drop_all)
        await run_migrations(engine)
        await engine.dispose()

    asyncio.run(_build())
    return _TEST_SQL_URL


@pytest_asyncio.fixture
async def session_factory(tmp_path, _sqlite_schema_template, _test_sql_schema):
    """
    SQLite async_sessionmaker with schema applied, on a file of its own.

    A file, not ``:memory:``: an in-memory database lives on one connection, which every
    session shares, so two sessions open at once (the Cleaner's concurrent detectors, a
    worker's concurrent tasks) would share one transaction, or, with the explicit ``BEGIN``
    ``create_sql_engine`` sends, collide. A file gives each session its own connection, as
    a deployment does.

    Set ``JOBBERS_TEST_SQL_URL`` to run every SQL test on another database instead, such as
    Postgres, whose row locks (``FOR UPDATE``) SQLite does not have: e.g.
    ``postgresql+asyncpg://jobbers:jobbers@localhost:5432/jobbers_test``. Every table in it
    is emptied before each test; the schema is built once per session (``_test_sql_schema``).
    """
    if _test_sql_schema:
        # A database of its own (never a deployment's): emptied for each test.
        engine = create_sql_engine(_test_sql_schema)
        async with engine.begin() as conn:
            await conn.execute(text(_EMPTY_TABLES))
    else:
        # A copy of the session's template, so each test still has a file of its own.
        db_file = tmp_path / "jobbers.db"
        shutil.copyfile(_sqlite_schema_template, db_file)
        engine = create_sql_engine(f"sqlite+aiosqlite:///{db_file}")

    factory = async_sessionmaker(engine, expire_on_commit=False)
    yield factory
    await engine.dispose()
