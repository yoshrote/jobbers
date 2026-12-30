"""
Shared base classes for Redis-backed task adapters.

``SharedTaskAdapterMixin`` is an internal ABC that implements the ``TaskStateProtocol``
and ``AtomicTaskStateProtocol`` logic identical across the plain-Redis and RedisJSON
backends. It is not part of the public adapter API.

The two backends store a run's name/status metadata in different native shapes (a hash,
a JSON document), so the reads of it (``get_dag_runs``, ``get_dag_run``) live per
backend. The writes are shared here, with the backend's shape supplied as a small hook
or Lua snippet: ``_stage_seed_run_meta``, ``_WRITE_RUN_COUNTS_LUA`` (spliced into the
outcomes script), ``_COMPLETE_RUN_LUA`` (the close script), and ``_lua_store_blob`` /
``_lua_seed_run_meta`` (the submit scripts).

``_SharedRedisTaskSubmitBase`` is an internal base that implements ``TaskSubmitProtocol``
(submit_task, submit_rate_limited_task, get_next_task) for both Redis backends, over the
paired task state on the same client.

Concrete adapters inherit ``SharedTaskAdapterMixin`` and implement:
  - Storage primitives: ``_load_raw``, ``_load_raw_watch``, ``_stage_store``,
    ``_stage_load``
  - Serialization: ``pack``, ``unpack``
  - Run metadata: ``_stage_seed_run_meta``, ``_lua_store_blob``, ``_lua_seed_run_meta``,
    ``_WRITE_RUN_COUNTS_LUA``, ``_COMPLETE_RUN_LUA``
  - Backend-specific queries: ``ensure_index``, ``get_all_tasks``, ``get_dag_runs``,
    ``get_dag_run``
"""

from __future__ import annotations

import datetime as dt
import json
import logging
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any, cast

from opentelemetry import metrics
from redis.exceptions import WatchError
from ulid import ULID

from jobbers.models.dag import ScopeCloseResult, dag_run_in_progress
from jobbers.models.saga import PendingSagaWrite, SagaWrite
from jobbers.models.task import TaskAlreadyExistsError, stored_task_matches
from jobbers.models.task_status import TaskStatus

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence

    from redis.asyncio.client import Pipeline, Redis

    from jobbers.models.dag import DAGRunDetail, DagRunOutcome, DAGRunPagination, DAGRunSummary, FanoutInit
    from jobbers.models.queue_config import QueueConfig
    from jobbers.models.task import Task, TaskPagination
    from jobbers.protocols import TransactionHandle

logger = logging.getLogger(__name__)
tasks_missing_data = metrics.get_meter(__name__).create_counter("tasks_missing_data", unit="1")

# Fan-in and scope tracking lives as long as its run: clean_dag_runs deletes it with the
# run's index, so it needs no expiry of its own. ``fan_in_ttl`` is an opt-in bound on top.
# "No expiry" (ttl=None) is written as an effectively infinite TTL rather than as a
# persistent key, so one extend-only rule covers a run that mixes finite and unset ttls:
# EXPIRE NX would put a finite TTL on a persistent key, shrinking it.
_NO_EXPIRY_SECONDS = 100 * 365 * 86400
# Task keys handled per batch by clean_terminal_tasks: one bulk read, one guarded delete.
_SCAN_BATCH = 200


def _dag_run_is_stale(
    entries: Sequence[tuple[Task | None, bool]], cutoff: dt.datetime, include_in_progress: bool
) -> bool:
    """
    Whether a run whose members read as *entries* (task or None, pending?) may be swept.

    Kept while a pending task is in flight (``dag_run_in_progress``) or any task finished
    at or after *cutoff*; ``include_in_progress`` sweeps by submission age alone.
    """
    if include_in_progress:
        return True
    if dag_run_in_progress(t.status if t else None for t, pending in entries if pending):
        return False
    return not any(
        t is not None and t.completed_at is not None and t.completed_at >= cutoff for t, _ in entries
    )


def _stage_extend_expiry(pipe: Any, keys: list[str], ttl: int | None, *, first_set: bool) -> None:
    """
    Stage an extend-only expiry of *ttl* seconds (None: no expiry) on each of *keys*.

    With *first_set*, a key with no expiry yet gets one (NX); GT then only ever extends,
    so a shorter ttl from a later fan-out or refresh never cuts short an earlier one's.
    """
    seconds = _NO_EXPIRY_SECONDS if ttl is None else ttl
    for key in keys:
        if first_set:
            pipe.expire(key, seconds, nx=True)
        pipe.expire(key, seconds, gt=True)


class SharedTaskAdapterMixin(ABC):
    """ABC mixin implementing all TaskStateProtocol/AtomicTaskStateProtocol logic identical across backends."""

    # -- key helpers (both implementations use the same Redis key names) ----
    TASKS_BY_QUEUE = "task-queues:{queue}".format
    TASK_DETAILS = "task:{task_id}".format
    HEARTBEAT_SCORES = "task-heartbeats:{queue}".format
    TASK_BY_TYPE_IDX = "task-type-idx:{name}".format
    # Sorted set per queue of the tasks stored SUBMITTED, scored by submitted_at. Every
    # SUBMITTED task should also be in its queue; one that is not was popped by a worker
    # that died before claiming it (or saved by a saga path that died before enqueueing).
    # get_unqueued_submitted_tasks finds those for the Cleaner. Kept by stage_save, the
    # submit scripts (as their last KEY) and every delete.
    TASK_SUBMITTED_IDX = "task-submitted-idx:{queue}".format
    # DAG tasks whose continuation is pending, scored by completed_at: the frozen-continuation
    # check reads this, not every run's pending set. Written by stage_save, the one write that
    # sets or clears the flag; a member whose record no longer qualifies (deleted, cleared by a
    # path that does not index) is skipped and dropped by the reader.
    CONTINUATION_PENDING_IDX = "continuation-pending-idx"
    # Ids of running tasks a user asked to cancel: part of the heartbeat lease, written only
    # while the task holds one (request_task_cancel) and removed with it.
    CANCEL_REQUESTS = "task-cancel-requests"
    # Saga writes recorded with the commit they follow, per kind: task id -> token and times.
    # Holds only writes not yet run or not yet cleared, so the Cleaner reads it whole.
    SAGA_WRITES = "saga-writes:{kind}".format
    QUEUE_RATE_LIMITER = "rate-limiter:{queue}".format
    DLQ_MISSING_DATA = "dlq-missing-data"
    # Per-DAG-run structures — flat key count regardless of task count or fan-out nesting depth.
    DAG_RUNS = "dag-runs"
    DAG_RUN_META = "dag-run:{dag_run_id}:meta".format
    DAG_RUN_PENDING = "dag-run:{dag_run_id}:pending".format  # Set: task IDs submitted, not yet closed.
    DAG_RUN_CLOSED = "dag-run:{dag_run_id}:closed".format  # Set: task IDs that have closed.
    # Hash: "remaining:{fan_in_key}" -> int countdown,
    #       "pending:{fan_in_key}:{predecessor_id}" -> "1" (one field per uncompleted predecessor).
    DAG_RUN_FANIN = "dag-run:{dag_run_id}:fanin".format
    # Hash: "{fan_in_key}" -> JSON list of permanent predecessor ULID strings.
    DAG_RUN_FANIN_MEMBERS = "dag-run:{dag_run_id}:fanin-members".format
    # Arm-instance scopes (TaskStateProtocol's scope operations), also flat per run:
    # Set "{scope}|{task}": tasks pending in a scope.
    DAG_RUN_SCOPE_PENDING = "dag-run:{dag_run_id}:scope-pending".format
    # Hash "{scope}" -> int: pending count per scope.
    DAG_RUN_SCOPE_COUNT = "dag-run:{dag_run_id}:scope-count".format
    # Hash "{scope}" -> "{fanout}|{item_index:010d}": which fan-out item a scope is.
    DAG_RUN_SCOPE_META = "dag-run:{dag_run_id}:scope-meta".format
    # Set "{scope}|{task}": tasks that registered a successor in their scope (not terminals).
    DAG_RUN_SCOPE_MARKED = "dag-run:{dag_run_id}:scope-marked".format
    # Set "{fanout}|{item_index:010d}|{task}": recorded terminals. The
    # member encoding sorts lexicographically into item order, then id order (ULID strings
    # sort by mint order), which is the collector's parent order.
    DAG_RUN_SCOPE_TERMINALS = "dag-run:{dag_run_id}:scope-terminals".format
    # Hash "{fanout}" -> int: open instances per fan-out.
    DAG_RUN_FANOUTS = "dag-run:{dag_run_id}:fanouts".format
    # Per-task run outcomes: Set of task ids whose recorded outcome is failed (a stuck
    # status) or completed. The run's ``failed``/``completed`` counts are these sets'
    # sizes, kept in its meta record by the outcomes script in the same script call.
    DAG_RUN_FAILED_TASKS = "dag-run:{dag_run_id}:failed-tasks".format
    DAG_RUN_COMPLETED_TASKS = "dag-run:{dag_run_id}:completed-tasks".format
    # String: when cancellation was requested. A key of its own, not a meta field, so a
    # spawn can WATCH it (``transact_on_records``) without retrying on every outcome
    # write, each of which rewrites the meta record's counts.
    DAG_RUN_CANCELLING = "dag-run:{dag_run_id}:cancelling".format

    # Record or forget per-task run outcomes; the backend's script (Redis hash or JSON
    # meta) then rewrites the run's counts and status. KEYS: meta, failed set, completed
    # set. ARGV[1]: 'failed', 'completed' or 'forget'; ARGV[2..]: task ids. A call that
    # changes no set leaves the meta record alone, so recording an outcome twice is a
    # no-op. Returns 0 if the run's meta record is missing (swept), 1 otherwise. Never
    # itself produces 'complete': the close that empties the pending set writes that.
    # The meta write is the backend's (_WRITE_RUN_COUNTS_LUA), spliced in at __WRITE_COUNTS__.
    _OUTCOMES_TEMPLATE = """
        if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
        local mode = ARGV[1]
        local changed = 0
        for i = 2, #ARGV do
            local id = ARGV[i]
            if mode == 'failed' then
                changed = changed + redis.call('SADD', KEYS[2], id) + redis.call('SREM', KEYS[3], id)
            elseif mode == 'completed' then
                changed = changed + redis.call('SADD', KEYS[3], id) + redis.call('SREM', KEYS[2], id)
            else
                changed = changed + redis.call('SREM', KEYS[2], id) + redis.call('SREM', KEYS[3], id)
            end
        end
        if changed == 0 then return 1 end
        local failed = redis.call('SCARD', KEYS[2])
        local completed = redis.call('SCARD', KEYS[3])
        local status = 'running'
        if failed > 0 then
            if completed > 0 then status = 'partial_failure' else status = 'failed' end
        end
        __WRITE_COUNTS__
        return 1
    """
    _WRITE_RUN_COUNTS_LUA: str

    # Atomically remove task_id from the run's pending set, record it as closed, and
    # return the remaining pending count. Returns {removed=0, remaining=-1} if the ID
    # was not pending (already closed, or the run's pending key expired/was swept).
    # KEYS: pending, closed, meta, failed outcomes. The close that empties the pending set
    # also marks the run complete when it recorded no failure, in the same script, so no
    # crash can leave a run with nothing pending still reporting 'running'. The meta write
    # is the backend's (_COMPLETE_RUN_LUA), spliced in at __COMPLETE_RUN__.
    _CLOSE_DAG_RUN_TASK_TEMPLATE = """
        local removed = redis.call('SREM', KEYS[1], ARGV[1])
        if removed == 0 then
            return {0, -1}
        end
        redis.call('SADD', KEYS[2], ARGV[1])
        local remaining = redis.call('SCARD', KEYS[1])
        if remaining == 0 and redis.call('SCARD', KEYS[4]) == 0
            and redis.call('EXISTS', KEYS[3]) == 1 then
            __COMPLETE_RUN__
        end
        return {removed, remaining}
    """

    # Lua that sets the run's meta record (KEYS[3]) to status 'complete'.
    _COMPLETE_RUN_LUA: str

    # Atomically close one predecessor for one fan_in_key within the run's shared fan-in
    # Hash. HDEL on the per-predecessor "pending" field mirrors the old per-collector
    # Set's SREM-on-a-member exactly: it returns 0 (and hence the {0, -1} sentinel) both
    # when this ID was never a registered predecessor and when it already closed.
    _FAN_IN_HASH_SCRIPT = """
        local pending_field = 'pending:' .. ARGV[1] .. ':' .. ARGV[2]
        if redis.call('HDEL', KEYS[1], pending_field) == 0 then
            return {0, -1}
        end
        local remaining_field = 'remaining:' .. ARGV[1]
        local remaining = redis.call('HINCRBY', KEYS[1], remaining_field, -1)
        return {1, remaining}
    """

    # Register tasks pending in one scope. KEYS: pending, count, marked.
    # ARGV: scope, registrant ('' for none), task ids...
    # SADD's 0/1 is what keeps the count right: a task already pending is not counted
    # twice, and one that closed and is registered again is.
    _REGISTER_SCOPE_TASKS_SCRIPT = """
        local scope = ARGV[1]
        for i = 3, #ARGV do
            local member = scope .. '|' .. ARGV[i]
            if redis.call('SADD', KEYS[1], member) == 1 then
                redis.call('HINCRBY', KEYS[2], scope, 1)
            end
        end
        if ARGV[2] ~= '' then
            redis.call('SADD', KEYS[3], scope .. '|' .. ARGV[2])
        end
        return 1
    """

    # Close one task in its scope and cascade. KEYS: pending, count, meta, marked,
    # terminals, fanouts. ARGV: scope, task, terminal id ('' = never a terminal).
    # Returns -1 (not pending), the scope's remaining count (> 0), 0 (scope closed, its
    # fan-out still has open instances), or the fan-out id as a string when this close
    # finished the fan-out's last open instance.
    _CLOSE_SCOPE_TASK_SCRIPT = """
        local scope = ARGV[1]
        local member = scope .. '|' .. ARGV[2]
        if redis.call('SREM', KEYS[1], member) == 0 then
            return -1
        end
        local meta = redis.call('HGET', KEYS[3], scope)
        local registrant = redis.call('SREM', KEYS[4], member)
        if registrant == 0 and ARGV[3] ~= '' and meta then
            redis.call('SADD', KEYS[5], meta .. '|' .. ARGV[3])
        end
        local left = redis.call('HINCRBY', KEYS[2], scope, -1)
        if left > 0 or not meta then
            return left
        end
        local fanout = string.match(meta, '^([^|]+)|')
        if redis.call('HINCRBY', KEYS[6], fanout, -1) > 0 then
            return 0
        end
        return fanout
    """

    # Record a cancel request only while the task holds its heartbeat lease.
    _REQUEST_CANCEL_SCRIPT = """
        if redis.call('ZSCORE', KEYS[1], ARGV[1]) then
            redis.call('SADD', KEYS[2], ARGV[1])
            return 1
        end
        return 0
    """
    # Clear a saga write only if it is still the one recorded.
    _CLEAR_SAGA_WRITE_SCRIPT = """
        if redis.call('HGET', KEYS[1], ARGV[1]) == ARGV[2] then
            return redis.call('HDEL', KEYS[1], ARGV[1])
        end
        return 0
    """

    def __init__(self, data_store: Redis) -> None:
        self.data_store: Redis = data_store
        self._request_cancel_script = self.data_store.register_script(self._REQUEST_CANCEL_SCRIPT)
        self._clear_saga_write_script = self.data_store.register_script(self._CLEAR_SAGA_WRITE_SCRIPT)
        self._close_dag_run_task_source = self._CLOSE_DAG_RUN_TASK_TEMPLATE.replace(
            "__COMPLETE_RUN__", self._COMPLETE_RUN_LUA
        )
        self._close_dag_run_task_script = self.data_store.register_script(self._close_dag_run_task_source)
        self._fan_in_hash_script = self.data_store.register_script(self._FAN_IN_HASH_SCRIPT)
        self._register_scope_tasks_script = self.data_store.register_script(self._REGISTER_SCOPE_TASKS_SCRIPT)
        self._close_scope_task_script = self.data_store.register_script(self._CLOSE_SCOPE_TASK_SCRIPT)
        self._outcomes_source = self._OUTCOMES_TEMPLATE.replace(
            "__WRITE_COUNTS__", self._WRITE_RUN_COUNTS_LUA
        )
        self._outcomes_script = self.data_store.register_script(self._outcomes_source)

    @property
    def backend_key(self) -> str:
        """Stable identifier for the backend instance — same object → same key."""
        return str(id(self.data_store))

    def stage_register_dag_run(self, pipe: TransactionHandle, task: Task) -> None:
        """Stage DAG run index + metadata registration onto pipe if the task belongs to a DAG run."""
        if task.dag_run_id is None or task.submitted_at is None:
            return
        p: Any = pipe
        p.zadd(self.DAG_RUNS, {bytes(task.dag_run_id): task.submitted_at.timestamp()}, nx=True)
        p.sadd(self.DAG_RUN_PENDING(dag_run_id=task.dag_run_id), bytes(task.id))
        self._stage_seed_run_meta(p, task)

    @abstractmethod
    def _stage_seed_run_meta(self, p: Any, task: Task) -> None:
        """Create the run's meta record if it has none (backend's native shape)."""

    @staticmethod
    @abstractmethod
    def _lua_store_blob(key: str, value: str) -> str:
        """Lua writing the task blob *value* under *key*, for the submit scripts."""

    @staticmethod
    @abstractmethod
    def _lua_seed_run_meta(key: str, name: str) -> str:
        """Lua creating the run meta record *key*, named *name*, if it has none, for the submit scripts."""

    def pipeline(self, transaction: bool = True) -> Pipeline:
        """Return a Redis pipeline for atomic staging (satisfies AtomicTaskStateProtocol)."""
        return self.data_store.pipeline(transaction=transaction)

    # ---------------------------------------------------------------------------
    # Abstract primitives — subclasses must implement these
    # ---------------------------------------------------------------------------

    @abstractmethod
    def pack(self, task: Task) -> str | bytes:
        """Serialize a task to the backend's wire format."""

    @abstractmethod
    def unpack(self, task_id: ULID, data: Any) -> Task:
        """Deserialize a task from the backend's wire format."""

    @abstractmethod
    async def _load_raw(self, key: str) -> Any:
        """Fetch raw task data by string key."""

    @abstractmethod
    async def _load_raw_watch(self, pipe: Pipeline, key: str) -> Any:
        """Fetch raw task data via an active WATCH pipeline (Redis-specific)."""

    @abstractmethod
    def _stage_store(self, pipe: Pipeline, key: str, task: Task) -> None:
        """Stage the backend's write command for task data onto pipe (Redis-specific)."""

    @abstractmethod
    def _stage_load(self, pipe: Pipeline, key: str) -> None:
        """Stage the backend's read command for task data onto pipe (Redis-specific)."""

    @abstractmethod
    async def ensure_index(self) -> None:
        """Create or update any backend search index."""

    @abstractmethod
    async def get_all_tasks(self, pagination: TaskPagination) -> list[Task]:
        """Return a page of tasks matching the pagination filters."""

    # DAG-run reads — backend-specific because RedisTaskState and RedisJSONTaskState
    # store run name/status/counters in different native shapes (a flat-field Hash vs.
    # a JSON document per run).
    @abstractmethod
    async def get_dag_runs(self, pagination: DAGRunPagination) -> tuple[list[DAGRunSummary], int]:
        """Return a paginated list of DAG runs ordered by submission time (oldest first)."""

    @abstractmethod
    async def get_dag_run(self, dag_run_id: ULID) -> DAGRunDetail | None:
        """Return details for a DAG run, or None if not registered."""

    def _outcome_keys(self, dag_run_id: ULID) -> list[str]:
        return [
            self.DAG_RUN_META(dag_run_id=dag_run_id),
            self.DAG_RUN_FAILED_TASKS(dag_run_id=dag_run_id),
            self.DAG_RUN_COMPLETED_TASKS(dag_run_id=dag_run_id),
        ]

    async def record_dag_run_task_terminal(
        self, dag_run_id: ULID, task_id: ULID, outcome: DagRunOutcome
    ) -> None:
        """Record *task_id*'s outcome in its run, replacing any earlier one, and recompute the run's status."""
        await self._outcomes_script(keys=self._outcome_keys(dag_run_id), args=[outcome, str(task_id)])

    def stage_record_dag_run_task_terminal(
        self, pipe: TransactionHandle, dag_run_id: ULID, task_id: ULID, outcome: DagRunOutcome
    ) -> None:
        """
        Stage ``record_dag_run_task_terminal`` onto *pipe* (no execute).

        Synchronous, so it can be staged from an ``atomic_save_if_status`` callback: the
        script goes as a plain EVAL, which queues on a MULTI pipeline without the
        NOSCRIPT handling a registered script's EVALSHA needs.
        """
        p: Any = pipe
        p.eval(self._outcomes_source, 3, *self._outcome_keys(dag_run_id), outcome, str(task_id))

    async def forget_dag_run_task_outcomes(self, dag_run_id: ULID, task_ids: list[ULID]) -> None:
        """Drop the recorded outcomes of tasks about to run again, and recompute the run's status."""
        if task_ids:
            await self._outcomes_script(
                keys=self._outcome_keys(dag_run_id), args=["forget", *(str(t) for t in task_ids)]
            )

    def stage_forget_dag_run_task_outcomes(
        self, pipe: TransactionHandle, dag_run_id: ULID, task_ids: list[ULID]
    ) -> None:
        """Stage ``forget_dag_run_task_outcomes`` onto *pipe* (no execute)."""
        if task_ids:
            p: Any = pipe
            p.eval(
                self._outcomes_source,
                3,
                *self._outcome_keys(dag_run_id),
                "forget",
                *(str(t) for t in task_ids),
            )

    # KEYS: run index, the run's cancel flag. ARGV: run id, now. Sets the flag only for a run
    # still in the index, so a run swept between a cancel's look and its mark gets no flag
    # (the sweep walks only the index, so nothing would ever remove it).
    _MARK_CANCELLING_LUA = """
if not redis.call('ZSCORE', KEYS[1], ARGV[1]) then
    return 0
end
redis.call('SET', KEYS[2], ARGV[2], 'NX')
return 1
"""

    async def mark_dag_run_cancelling(self, dag_run_id: ULID) -> bool:
        """Record that cancellation was requested for this run, if it exists (see protocol)."""
        now = dt.datetime.now(dt.UTC).timestamp()
        marked = await self.data_store.eval(
            self._MARK_CANCELLING_LUA,
            2,
            self.DAG_RUNS,
            self.DAG_RUN_CANCELLING(dag_run_id=dag_run_id),
            bytes(dag_run_id),
            str(now),
        )
        return bool(marked)

    async def is_dag_run_cancelling(self, dag_run_id: ULID) -> bool:
        """Cheap check: has cancellation been requested for this run."""
        return bool(await self.data_store.exists(self.DAG_RUN_CANCELLING(dag_run_id=dag_run_id)))

    async def clear_dag_run_cancellation(self, dag_run_id: ULID) -> None:
        """Clear a previously-set cancellation marker. No-op if it wasn't set."""
        await self.data_store.delete(self.DAG_RUN_CANCELLING(dag_run_id=dag_run_id))

    # ---------------------------------------------------------------------------
    # Shared implementations (identical across all backends)
    # ---------------------------------------------------------------------------

    def stage_save(self, pipe: TransactionHandle, task: Task) -> None:
        """Queue task-details write + type-index update onto pipe (no execute)."""
        p: Any = pipe
        self._stage_store(p, self.TASK_DETAILS(task_id=task.id), task)
        if task.status in TaskStatus.active_statuses():
            p.sadd(self.TASK_BY_TYPE_IDX(name=task.name), bytes(task.id))
        else:
            p.srem(self.TASK_BY_TYPE_IDX(name=task.name), bytes(task.id))
        if task.status == TaskStatus.SUBMITTED and task.submitted_at is not None:
            p.zadd(self.TASK_SUBMITTED_IDX(queue=task.queue), {bytes(task.id): task.submitted_at.timestamp()})
        else:
            p.zrem(self.TASK_SUBMITTED_IDX(queue=task.queue), bytes(task.id))
        if task.continuation_pending and task.dag_run_id is not None and task.completed_at is not None:
            p.zadd(self.CONTINUATION_PENDING_IDX, {bytes(task.id): task.completed_at.timestamp()})
        else:
            p.zrem(self.CONTINUATION_PENDING_IDX, bytes(task.id))

    async def get_task(self, task_id: ULID) -> Task | None:
        raw_data = await self._load_raw(self.TASK_DETAILS(task_id=task_id))
        if not raw_data:
            return None
        task = self.unpack(task_id, raw_data)
        heartbeat_score: float | None = await self.data_store.zscore(
            self.HEARTBEAT_SCORES(queue=task.queue), bytes(task_id)
        )
        # The heartbeat is the lease in the heartbeat set, never the copy a record write
        # carried: a finished task's record would otherwise show its last beat.
        task.heartbeat_at = (
            None if heartbeat_score is None else dt.datetime.fromtimestamp(heartbeat_score, dt.UTC)
        )
        return task

    async def _load_raw_watch_many(self, pipe: Pipeline, keys: list[str]) -> list[Any]:
        """Read several records under WATCH; backends override this with one round trip."""
        return [await self._load_raw_watch(pipe, key) for key in keys]

    async def read_many_for_watch(self, pipe: TransactionHandle, task_ids: list[ULID]) -> list[Task | None]:
        """Read the tasks via a WATCH pipeline, in the order given (one round trip on both backends)."""
        raws = await self._load_raw_watch_many(pipe, [self.TASK_DETAILS(task_id=t) for t in task_ids])  # type: ignore[arg-type]
        return [self.unpack(t, raw) if raw else None for t, raw in zip(task_ids, raws, strict=True)]

    async def read_for_watch(self, pipe: TransactionHandle, task_id: ULID) -> Task | None:
        """Read task data via a WATCH pipeline."""
        raw_data = await self._load_raw_watch(pipe, self.TASK_DETAILS(task_id=task_id))  # type: ignore[arg-type]
        if not raw_data:
            return None
        return self.unpack(task_id, raw_data)

    async def atomic_save_if_status(
        self,
        task: Task,
        expected: TaskStatus | None,
        stage_extra: Callable[[TransactionHandle], None],
        *,
        require: Callable[[Task], bool] | None = None,
        with_heartbeat: bool = False,
        unless_cancelling: ULID | None = None,
    ) -> bool:
        """
        Save *task* only if its stored status is still ``expected``, with extra staged ops.

        Reads the stored task under WATCH; if its status matches ``expected`` (and
        ``require``, if given, accepts the stored task), stages the caller-supplied
        ``task`` save and calls stage_extra(pipe) (e.g. a dead-letter add) before
        committing both atomically. Retries on WatchError.
        """
        return (
            await self.atomic_save_if_status_results(
                task,
                expected,
                stage_extra,
                require=require,
                with_heartbeat=with_heartbeat,
                unless_cancelling=unless_cancelling,
            )
            is not None
        )

    async def atomic_save_if_status_results(
        self,
        task: Task,
        expected: TaskStatus | None,
        stage_extra: Callable[[TransactionHandle], None],
        *,
        require: Callable[[Task], bool] | None = None,
        with_heartbeat: bool = False,
        unless_cancelling: ULID | None = None,
    ) -> list[Any] | None:
        """``atomic_save_if_status``, returning the transaction's results (save first), or None if not applied."""
        heartbeats = self.HEARTBEAT_SCORES(queue=task.queue)
        flag = None if unless_cancelling is None else self.DAG_RUN_CANCELLING(dag_run_id=unless_cancelling)

        async def plan(pipe: Pipeline) -> Callable[[Pipeline], None] | None:
            current = await self.read_for_watch(pipe, task.id)
            if current is not None and with_heartbeat:
                score: float | None = await pipe.zscore(heartbeats, bytes(task.id))
                current.heartbeat_at = None if score is None else dt.datetime.fromtimestamp(score, dt.UTC)
            if not stored_task_matches(current, expected, require):
                return None
            if flag is not None and await pipe.exists(flag):
                return None

            def stage(p: Pipeline) -> None:
                self.stage_save(p, task)
                stage_extra(p)

            return stage

        keys = [self.TASK_DETAILS(task_id=task.id)]
        if with_heartbeat:
            keys.append(heartbeats)
        if flag is not None:
            keys.append(flag)
        return await self._watched_transaction(keys, plan)

    async def transact_on_records(
        self,
        task_ids: list[ULID],
        plan: Callable[
            [list[Task | None], frozenset[ULID]], Callable[[TransactionHandle], Awaitable[None]] | None
        ],
        *,
        runs: Sequence[ULID] = (),
    ) -> bool:
        """WATCH the records and the runs' cancel flags, read them, and stage *plan*'s writes after MULTI (see protocol)."""
        flags = {r: self.DAG_RUN_CANCELLING(dag_run_id=r) for r in runs}

        async def watched(pipe: Pipeline) -> Callable[[Pipeline], Awaitable[None]] | None:
            stored = await self.read_many_for_watch(pipe, task_ids)
            cancelling = frozenset([r for r, key in flags.items() if await pipe.exists(key)])
            return plan(stored, cancelling)

        keys = [self.TASK_DETAILS(task_id=t) for t in task_ids] + list(flags.values())
        return await self._watched_transaction(keys, watched) is not None

    async def _watched_transaction(
        self,
        keys: list[str],
        plan: Callable[[Pipeline], Awaitable[Callable[[Pipeline], Awaitable[None] | None] | None]],
    ) -> list[Any] | None:
        """
        Run an optimistic WATCH/MULTI/EXEC transaction over *keys*, retrying on ``WatchError``.

        ``plan(pipe)`` reads under WATCH (``read_for_watch``) and returns either None, to
        abandon the transaction, or a function (sync, or async for a staged script) that
        stages its writes once MULTI has begun. A concurrent write to any watched key between the read and the EXEC makes
        the whole attempt rerun from the read, so every check ``plan`` makes holds at
        commit. Returns the EXEC results, or None if ``plan`` abandoned.
        """
        while True:
            async with self.data_store.pipeline() as pipe:
                await pipe.watch(*keys)
                stage = await plan(pipe)
                if stage is None:
                    await pipe.unwatch()  # type: ignore[no-untyped-call]
                    return None
                pipe.multi()  # type: ignore[no-untyped-call]
                staged = stage(pipe)
                if staged is not None:
                    await staged
                try:
                    return await pipe.execute()
                except WatchError:
                    continue

    async def _fetch_task_data_bulk(self, task_ids: list[ULID]) -> list[Any]:
        pipe = self.data_store.pipeline(transaction=False)
        for task_id in task_ids:
            self._stage_load(pipe, self.TASK_DETAILS(task_id=task_id))
        return await pipe.execute()

    def _decode_task(self, task_id: ULID, raw: Any) -> Task:
        return self.unpack(task_id, raw)

    async def clean_dag_runs(
        self, now: dt.datetime, max_age: dt.timedelta, *, include_in_progress: bool = False
    ) -> list[tuple[ULID, str]]:
        """
        Delete each idle DAG run whose last task finished more than ``max_age`` ago, whole.

        A run goes as a unit: its index entry, metadata, fan-in and scope tracking, and
        every member task's record (blob, heartbeat, type-index and queue entries). The
        members are the run's pending and closed tasks plus every fan-out's collector,
        read from the fan-out hash (a fan-out's id is its collector's id): a collector is
        saved ``UNSUBMITTED`` when its fan-out dispatches and joins the run's sets only
        when it is submitted, so a run that ages out with an arm still failed would
        otherwise leave that record behind for good.
        ``clean_terminal_tasks`` leaves DAG tasks alone for exactly this reason, so a
        parent's results outlive the joins that read them and a stuck task outlives the
        resume that needs it.

        A run is kept, however old, while a pending task is in flight (see
        ``dag_run_in_progress``), and until ``max_age`` has passed since its last task
        finished, so a long run is not deleted the moment it goes idle and a failed run's
        resume window starts at the failure. ``include_in_progress`` drops both checks and
        goes by submission age alone, for developer environments. Returns the scheduled
        tasks deleted (see ``TaskStateProtocol.clean_dag_runs``).
        """
        cutoff = now - max_age
        aged = cast(
            "list[bytes]",
            await self.data_store.zrange(self.DAG_RUNS, "-inf", cutoff.timestamp(), byscore=True),
        )
        run_ids: list[tuple[bytes, ULID]] = []
        malformed: list[bytes] = []
        for raw in aged:
            try:
                run_ids.append((raw, ULID.from_bytes(raw)))
            except ValueError:
                malformed.append(raw)

        stale: list[tuple[bytes, ULID]] = []
        if run_ids:
            read = self.data_store.pipeline(transaction=False)
            for _, dag_run_id in run_ids:
                read.smembers(self.DAG_RUN_PENDING(dag_run_id=dag_run_id))
                read.smembers(self.DAG_RUN_CLOSED(dag_run_id=dag_run_id))
                read.hkeys(self.DAG_RUN_FANOUTS(dag_run_id=dag_run_id))
            sets = await read.execute()
            members: list[tuple[ULID, ULID, bool]] = []  # (run, task, pending)
            for n, (_, dag_run_id) in enumerate(run_ids):
                pending_ids = {ULID.from_bytes(b) for b in sets[3 * n]}
                closed_ids = {ULID.from_bytes(b) for b in sets[3 * n + 1]}
                # An unreleased collector is in neither set; it counts as not pending.
                collector_ids = {
                    ULID.from_str(k.decode() if isinstance(k, bytes) else k) for k in sets[3 * n + 2]
                }
                members.extend((dag_run_id, t, True) for t in pending_ids)
                members.extend((dag_run_id, t, False) for t in (closed_ids | collector_ids) - pending_ids)
            raws = await self._fetch_task_data_bulk([task_id for _, task_id, _ in members]) if members else []
            by_run: dict[ULID, list[tuple[Task | None, bool]]] = {}
            for (dag_run_id, task_id, pending), raw in zip(members, raws, strict=True):
                by_run.setdefault(dag_run_id, []).append(
                    (self._decode_task(task_id, raw) if raw else None, pending)
                )
            for raw_id, dag_run_id in run_ids:
                if _dag_run_is_stale(by_run.get(dag_run_id, []), cutoff, include_in_progress):
                    stale.append((raw_id, dag_run_id))

        if not stale and not malformed:
            return []
        if malformed:
            await self.data_store.zrem(self.DAG_RUNS, *malformed)
        scheduled: list[tuple[ULID, str]] = []
        for raw_id, dag_run_id in stale:
            scheduled.extend(await self._sweep_dag_run(raw_id, dag_run_id, cutoff, include_in_progress))
        return scheduled

    async def _sweep_dag_run(
        self, raw_id: bytes, dag_run_id: ULID, cutoff: dt.datetime, include_in_progress: bool
    ) -> list[tuple[ULID, str]]:
        """
        Delete one run judged stale, if it still is under WATCH; return its scheduled tasks deleted.

        The bulk read that picked the run was taken outside any guard, so a resume (or a
        claim) committing after it would otherwise have its requeued tasks deleted with
        the run. This WATCHes the run's member sets, reads them, WATCHes every member's
        record, reads those, and decides again: a write to any of them before the EXEC
        reruns the decision from a fresh read, and a run no longer stale is kept.
        """
        set_keys = [
            self.DAG_RUN_PENDING(dag_run_id=dag_run_id),
            self.DAG_RUN_CLOSED(dag_run_id=dag_run_id),
            self.DAG_RUN_FANOUTS(dag_run_id=dag_run_id),
        ]
        scheduled: list[tuple[ULID, str]] = []

        async def plan(pipe: Pipeline) -> Callable[[Pipeline], None] | None:
            pending_ids = {ULID.from_bytes(b) for b in await pipe.smembers(set_keys[0])}
            closed_ids = {ULID.from_bytes(b) for b in await pipe.smembers(set_keys[1])}
            collector_ids = {
                ULID.from_str(k.decode() if isinstance(k, bytes) else k)
                for k in await pipe.hkeys(set_keys[2])
            }
            ids = [*pending_ids, *((closed_ids | collector_ids) - pending_ids)]
            if ids:
                await pipe.watch(*(self.TASK_DETAILS(task_id=t) for t in ids))
            read = await self.read_many_for_watch(pipe, ids) if ids else []
            entries = [(t, task_id in pending_ids) for task_id, t in zip(ids, read, strict=True)]
            if not _dag_run_is_stale(entries, cutoff, include_in_progress):
                return None
            tasks = [t for t in read if t is not None]
            scheduled[:] = [(t.id, t.queue) for t in tasks if t.status == TaskStatus.SCHEDULED]
            return lambda p: self._stage_delete_dag_run(p, raw_id, dag_run_id, tasks)

        if await self._watched_transaction(set_keys, plan) is None:
            return []
        return scheduled

    def _stage_delete_dag_run(
        self, pipe: Pipeline, raw_id: bytes, dag_run_id: ULID, tasks: list[Task]
    ) -> None:
        """Stage the deletion of a run and every member task's record and index entries."""
        pipe.zrem(self.DAG_RUNS, raw_id)
        pipe.delete(
            self.DAG_RUN_PENDING(dag_run_id=dag_run_id),
            self.DAG_RUN_CLOSED(dag_run_id=dag_run_id),
            self.DAG_RUN_FANIN(dag_run_id=dag_run_id),
            self.DAG_RUN_FANIN_MEMBERS(dag_run_id=dag_run_id),
            *self._scope_keys(dag_run_id),
            self.DAG_RUN_META(dag_run_id=dag_run_id),
            self.DAG_RUN_FAILED_TASKS(dag_run_id=dag_run_id),
            self.DAG_RUN_COMPLETED_TASKS(dag_run_id=dag_run_id),
            self.DAG_RUN_CANCELLING(dag_run_id=dag_run_id),
        )
        for task in tasks:
            self._stage_delete_task_record(pipe, task)

    def _stage_delete_task_record(self, pipe: Pipeline, task: Task) -> None:
        """
        Stage the deletion of *task*'s record and every index entry it has.

        Only ``delete_tasks_if`` and the run sweep call it, each after judging the record
        under WATCH (``tests/test_transitions.py`` enforces that).
        """
        pipe.delete(self.TASK_DETAILS(task_id=task.id))
        pipe.zrem(self.HEARTBEAT_SCORES(queue=task.queue), bytes(task.id))
        pipe.srem(self.CANCEL_REQUESTS, bytes(task.id))
        pipe.srem(self.TASK_BY_TYPE_IDX(name=task.name), bytes(task.id))
        pipe.zrem(self.TASK_SUBMITTED_IDX(queue=task.queue), bytes(task.id))
        # A deleted task must not be popped: its queue entry goes too (reachable when a
        # still-queued task is deleted, as the developer in-progress sweep does).
        pipe.zrem(self.TASKS_BY_QUEUE(queue=task.queue), bytes(task.id))

    async def delete_tasks_if(
        self, task_ids: Sequence[ULID], deletable: Callable[[Task], bool]
    ) -> list[Task]:
        """Delete each task whose record, read under WATCH, satisfies *deletable* (see ``TaskStateProtocol``)."""
        ids = list(dict.fromkeys(task_ids))
        if not ids:
            return []
        deleted: list[Task] = []

        async def plan(pipe: Pipeline) -> Callable[[Pipeline], None] | None:
            read = await self.read_many_for_watch(pipe, ids)
            deleted[:] = [t for t in read if t is not None and deletable(t)]
            if not deleted:
                return None

            def stage(p: Pipeline) -> None:
                for task in deleted:
                    self._stage_delete_task_record(p, task)

            return stage

        await self._watched_transaction([self.TASK_DETAILS(task_id=t) for t in ids], plan)
        return deleted

    async def clean_terminal_tasks(self, now: dt.datetime, max_age: dt.timedelta) -> None:
        """
        Delete standalone terminal tasks that finished before ``now - max_age``.

        DAG tasks are skipped: they are deleted with their run by ``clean_dag_runs``.
        Keys are scanned in batches: each batch is read in one round trip to find the
        candidates, and those are deleted through ``delete_tasks_if``, which judges them
        again under WATCH, so a task requeued after the read (a DLQ resubmit) is kept.
        """
        cutoff = now - max_age
        terminal_statuses = TaskStatus.terminal_statuses()

        def deletable(task: Task) -> bool:
            return (
                task.status in terminal_statuses
                and task.dag_run_id is None  # deleted with its run by clean_dag_runs
                and task.completed_at is not None
                and task.completed_at < cutoff
            )

        batch: list[ULID] = []
        async for raw_key in self.data_store.scan_iter("task:*", count=_SCAN_BATCH):
            key_str = raw_key.decode() if isinstance(raw_key, bytes) else raw_key
            try:
                batch.append(ULID.from_str(key_str.removeprefix("task:")))
            except ValueError:
                continue
            if len(batch) >= _SCAN_BATCH:
                await self._clean_terminal_batch(batch, deletable)
                batch = []
        if batch:
            await self._clean_terminal_batch(batch, deletable)

    async def _clean_terminal_batch(self, task_ids: list[ULID], deletable: Callable[[Task], bool]) -> None:
        raws = await self._fetch_task_data_bulk(task_ids)
        candidates = [
            task_id
            for task_id, raw in zip(task_ids, raws, strict=True)
            if raw and deletable(self._decode_task(task_id, raw))
        ]
        await self.delete_tasks_if(candidates, deletable)

    def stage_requeue(self, pipe: TransactionHandle, task: Task) -> None:
        """
        Queue ZADD task-queue + save-task commands onto pipe (no execute).

        A DAG task's recorded outcome is dropped in the same transaction: a task going
        back on its queue is running again, whatever path sent it (a resume, a DLQ
        resubmit, a retry), so the failure it was counted for no longer stands.
        """
        assert task.submitted_at  # noqa: S101
        p: Any = pipe
        p.zadd(self.TASKS_BY_QUEUE(queue=task.queue), {bytes(task.id): task.submitted_at.timestamp()})
        self.stage_save(pipe, task)
        if task.dag_run_id is not None:
            self.stage_forget_dag_run_task_outcomes(pipe, task.dag_run_id, [task.id])

    def stage_submit_task(self, pipe: TransactionHandle, task: Task) -> None:
        """Queue ZADD + save-task onto pipe for initial submission (no execute)."""
        assert task.submitted_at  # noqa: S101
        p: Any = pipe
        p.zadd(self.TASKS_BY_QUEUE(queue=task.queue), {bytes(task.id): task.submitted_at.timestamp()})
        self.stage_save(pipe, task)
        self.stage_register_dag_run(pipe, task)

    async def save_task(self, task: Task) -> None:
        """Save task state to the Redis data store."""
        pipe = self.data_store.pipeline(transaction=True)
        self.stage_save(pipe, task)
        await pipe.execute()

    def stage_remove_from_queue(self, pipe: TransactionHandle, task: Task) -> None:
        """Queue ZREM task-queue + SREM type-index commands onto pipe (no execute)."""
        p: Any = pipe
        p.zrem(self.TASKS_BY_QUEUE(queue=task.queue), bytes(task.id))
        p.srem(self.TASK_BY_TYPE_IDX(name=task.name), bytes(task.id))
        p.zrem(self.TASK_SUBMITTED_IDX(queue=task.queue), bytes(task.id))

    def stage_set_heartbeat(self, pipe: TransactionHandle, task: Task) -> None:
        """Queue ZADD heartbeat-scores onto pipe: the claim's lease, with no cancel request (no execute)."""
        assert task.heartbeat_at  # noqa: S101
        p: Any = pipe
        p.zadd(self.HEARTBEAT_SCORES(queue=task.queue), {bytes(task.id): task.heartbeat_at.timestamp()})
        p.srem(self.CANCEL_REQUESTS, bytes(task.id))

    async def refresh_task_heartbeat(self, task: Task) -> None:
        """Move the task's heartbeat score if it has one (ZADD XX): a beat never creates the lease."""
        assert task.heartbeat_at  # noqa: S101
        await self.data_store.zadd(
            self.HEARTBEAT_SCORES(queue=task.queue), {bytes(task.id): task.heartbeat_at.timestamp()}, xx=True
        )

    def stage_remove_heartbeat(self, pipe: TransactionHandle, task: Task) -> None:
        """Queue ZREM heartbeat-scores, and the lease's cancel request, onto pipe (no execute)."""
        p: Any = pipe
        p.zrem(self.HEARTBEAT_SCORES(queue=task.queue), bytes(task.id))
        p.srem(self.CANCEL_REQUESTS, bytes(task.id))

    async def update_task_heartbeat(self, task: Task) -> None:
        """Update the heartbeat for a task."""
        assert task.heartbeat_at  # noqa: S101
        pipe = self.data_store.pipeline(transaction=True)
        pipe.zadd(self.HEARTBEAT_SCORES(queue=task.queue), {bytes(task.id): task.heartbeat_at.timestamp()})
        await pipe.execute()

    async def remove_task_heartbeat(self, task: Task) -> None:
        """Remove a task from the heartbeat sorted set, with any cancel request on its lease."""
        pipe = self.data_store.pipeline(transaction=True)
        self.stage_remove_heartbeat(pipe, task)
        await pipe.execute()

    async def request_task_cancel(self, task: Task) -> bool:
        """Record a cancel request on the task's heartbeat lease, if it holds one."""
        found = await self._request_cancel_script(
            keys=[self.HEARTBEAT_SCORES(queue=task.queue), self.CANCEL_REQUESTS], args=[bytes(task.id)]
        )
        return bool(found)

    async def get_cancel_requests(
        self, task_ids: Sequence[ULID], dag_run_ids: Sequence[ULID]
    ) -> tuple[set[ULID], set[ULID]]:
        """SMISMEMBER the cancel requests and EXISTS each run's cancel flag, in one round trip."""
        if not task_ids and not dag_run_ids:
            return set(), set()
        pipe = self.data_store.pipeline(transaction=False)
        if task_ids:
            pipe.smismember(self.CANCEL_REQUESTS, [bytes(t) for t in task_ids])
        for run in dag_run_ids:
            pipe.exists(self.DAG_RUN_CANCELLING(dag_run_id=run))
        replies = list(await pipe.execute())
        requested = set()
        if task_ids:
            requested = {t for t, hit in zip(task_ids, replies.pop(0), strict=True) if hit}
        cancelling = {r for r, hit in zip(dag_run_ids, replies, strict=True) if hit}
        return requested, cancelling

    def stage_record_saga_write(self, pipe: TransactionHandle, write: PendingSagaWrite) -> None:
        """Queue HSET saga-writes:{kind} onto pipe (no execute)."""
        p: Any = pipe
        p.hset(self.SAGA_WRITES(kind=write.kind.value), str(write.task_id), write.dumps())

    async def clear_saga_write(self, write: PendingSagaWrite) -> None:
        """HDEL the write's record if it is still the one stored."""
        await self._clear_saga_write_script(
            keys=[self.SAGA_WRITES(kind=write.kind.value)], args=[str(write.task_id), write.dumps()]
        )

    async def get_saga_writes(
        self, kind: SagaWrite, recorded_before: dt.datetime, limit: int = 500
    ) -> list[PendingSagaWrite]:
        """HGETALL the kind's records (only unfinished writes) and keep the old ones."""
        raw = cast("dict[bytes, bytes]", await self.data_store.hgetall(self.SAGA_WRITES(kind=kind.value)))
        writes = [
            PendingSagaWrite.loads(kind, ULID.from_str(k.decode() if isinstance(k, bytes) else k), v)
            for k, v in raw.items()
        ]
        old = sorted((w for w in writes if w.recorded_at < recorded_before), key=lambda w: w.recorded_at)
        return old[:limit]

    async def get_tasks_bulk(self, task_ids: list[ULID]) -> list[Task | None]:
        """Fetch multiple tasks in 2 batched round-trips instead of 2N individual calls."""
        if not task_ids:
            return []
        raws = await self._fetch_task_data_bulk(task_ids)
        tasks = [
            None if raw is None else self._decode_task(task_id, raw)
            for task_id, raw in zip(task_ids, raws, strict=True)
        ]
        await self._with_heartbeats([t for t in tasks if t is not None])
        return tasks

    async def _with_heartbeats(self, tasks: list[Task]) -> list[Task]:
        """
        Set each task's ``heartbeat_at`` from the heartbeat set, in one round trip.

        The lease lives only there: a record never carries it, so any read that reports
        a heartbeat (a single read, a bulk read, a listing) takes it from the set.
        """
        if not tasks:
            return tasks
        pipe = self.data_store.pipeline(transaction=False)
        for task in tasks:
            pipe.zscore(self.HEARTBEAT_SCORES(queue=task.queue), bytes(task.id))
        scores = await pipe.execute()
        for task, score in zip(tasks, scores, strict=True):
            task.heartbeat_at = None if score is None else dt.datetime.fromtimestamp(score, dt.UTC)
        return tasks

    async def get_active_tasks(self, queues: set[str]) -> list[Task]:
        """Return all tasks currently present in any heartbeat sorted set."""
        task_id_bytes: set[bytes] = set()
        for queue in queues:
            members = cast(
                "list[bytes]", await self.data_store.zrange(self.HEARTBEAT_SCORES(queue=queue), 0, -1)
            )
            task_id_bytes.update(members)
        if not task_id_bytes:
            return []
        fetched = await self.get_tasks_bulk([ULID.from_bytes(b) for b in task_id_bytes])
        return [t for t in fetched if t is not None]

    async def get_frozen_continuations(self, completed_before: dt.datetime) -> list[Task]:
        """
        Return DAG tasks whose post-processing never finished (see TaskStateProtocol).

        Candidates come from ``CONTINUATION_PENDING_IDX``, scored by ``completed_at``, so a
        pass reads only tasks flagged before the cutoff, never the retained history. Each is
        checked against its record, which decides; a member whose record is gone or no
        longer flagged is dropped from the index.
        """
        raw_ids = cast(
            "list[bytes]",
            await self.data_store.zrange(
                self.CONTINUATION_PENDING_IDX, "-inf", f"({completed_before.timestamp()}", byscore=True
            ),
        )
        frozen: list[Task] = []
        for start in range(0, len(raw_ids), 500):
            ids = [ULID.from_bytes(b) for b in raw_ids[start : start + 500]]
            stale: list[bytes] = []
            for task_id, raw in zip(ids, await self._fetch_task_data_bulk(ids), strict=True):
                task = self._decode_task(task_id, raw) if raw else None
                if task is None or not task.continuation_pending or task.dag_run_id is None:
                    stale.append(bytes(task_id))
                elif (
                    task.status == TaskStatus.COMPLETED
                    and task.completed_at is not None
                    and task.completed_at < completed_before
                ):
                    frozen.append(task)
            if stale:
                await self.data_store.zrem(self.CONTINUATION_PENDING_IDX, *stale)
        return frozen

    # KEYS: submitted index, queue. ARGV: cutoff. The SUBMITTED tasks submitted before the
    # cutoff that are not in the queue. Server-side, so the cost is the number of old
    # SUBMITTED tasks, not the whole backlog, and one round trip per queue.
    _UNQUEUED_SUBMITTED_SCRIPT = """
        local out = {}
        for _, id in ipairs(redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', '(' .. ARGV[1])) do
            if redis.call('ZSCORE', KEYS[2], id) == false then
                table.insert(out, id)
            end
        end
        return out
    """

    async def get_unqueued_submitted_tasks(
        self, queues: set[str], submitted_before: dt.datetime
    ) -> list[Task]:
        """Read the submitted index (see ``TASK_SUBMITTED_IDX``) against each queue."""
        ids: list[ULID] = []
        for queue in sorted(queues):
            found = cast(
                "list[bytes]",
                await self.data_store.eval(
                    self._UNQUEUED_SUBMITTED_SCRIPT,
                    2,
                    self.TASK_SUBMITTED_IDX(queue=queue),
                    self.TASKS_BY_QUEUE(queue=queue),
                    submitted_before.timestamp(),
                ),
            )
            ids.extend(ULID.from_bytes(b) for b in found)
        # The index is only a lead: the record decides.
        return [
            t
            for t in await self.get_tasks_bulk(ids)
            if t is not None
            and t.status == TaskStatus.SUBMITTED
            and t.submitted_at is not None
            and t.submitted_at < submitted_before
        ]

    async def get_stale_tasks(self, queues: set[str], stale_time: dt.timedelta) -> AsyncGenerator[Task, None]:
        """Get tasks that have not had a heartbeat update in the stale time."""
        now = dt.datetime.now(dt.UTC)
        cutoff_time = now - stale_time
        stale_task_ids: set[bytes] = set()
        for queue in queues:
            task_ids = cast(
                "list[bytes]",
                await self.data_store.zrange(
                    self.HEARTBEAT_SCORES(queue=queue), 0, cutoff_time.timestamp(), byscore=True
                ),
            )
            stale_task_ids.update(task_ids)
        fetched = await self.get_tasks_bulk([ULID.from_bytes(b) for b in stale_task_ids])
        for task in fetched:
            if task is not None:
                yield task

    def stage_init_fan_in(
        self,
        pipe: TransactionHandle,
        dag_run_id: ULID,
        fan_in_key: str,
        predecessor_ids: set[ULID],
        ttl: int | None = None,
    ) -> None:
        """Queue fan-in initialisation commands onto *pipe* without executing."""
        p: Any = pipe
        fanin_key = self.DAG_RUN_FANIN(dag_run_id=dag_run_id)
        members_key = self.DAG_RUN_FANIN_MEMBERS(dag_run_id=dag_run_id)
        pending_fields: dict[str, str] = {f"remaining:{fan_in_key}": str(len(predecessor_ids))}
        for pid in predecessor_ids:
            pending_fields[f"pending:{fan_in_key}:{pid}"] = "1"
        p.hset(fanin_key, mapping=pending_fields)
        # Both hashes are shared by every collector registered under this dag_run_id, so
        # the expiry only ever extends: a later collector's shorter ttl must never shrink
        # it out from under an earlier, still-pending collector (plain EXPIRE would).
        _stage_extend_expiry(p, [fanin_key], ttl, first_set=True)
        p.hset(members_key, fan_in_key, json.dumps([str(pid) for pid in predecessor_ids]))
        # Members data must outlive the countdown by a margin so get_fan_in_members
        # can still succeed even if read right as the countdown key expires.
        _stage_extend_expiry(p, [members_key], None if ttl is None else ttl * 2, first_set=True)

    async def init_fan_in(
        self, dag_run_id: ULID, fan_in_key: str, predecessor_ids: set[ULID], ttl: int | None = None
    ) -> None:
        """Pre-populate a fan-in countdown and its permanent member list."""
        pipe = self.data_store.pipeline(transaction=True)
        self.stage_init_fan_in(pipe, dag_run_id, fan_in_key, predecessor_ids, ttl)
        await pipe.execute()

    async def fan_in_complete(self, dag_run_id: ULID, fan_in_key: str, task_id: ULID) -> int:
        """Atomically close *task_id* for *fan_in_key* and return the remaining count."""
        results: list[int] = await self._fan_in_hash_script(
            keys=[self.DAG_RUN_FANIN(dag_run_id=dag_run_id)],
            args=[fan_in_key.encode(), str(task_id).encode()],
        )
        return int(results[1])

    async def get_fan_in_remaining(self, dag_run_id: ULID, fan_in_key: str) -> int | None:
        """Read the join's countdown without changing it (see TaskStateProtocol)."""
        raw = await self.data_store.hget(self.DAG_RUN_FANIN(dag_run_id=dag_run_id), f"remaining:{fan_in_key}")
        return None if raw is None else int(raw)

    async def get_fan_in_members(self, dag_run_id: ULID, fan_in_key: str) -> list[ULID]:
        """Return the permanent list of predecessor IDs for a fan-in collector."""
        raw = await self.data_store.hget(self.DAG_RUN_FANIN_MEMBERS(dag_run_id=dag_run_id), fan_in_key)
        if raw is None:
            return []
        decoded = raw.decode() if isinstance(raw, bytes) else raw
        return [ULID.from_str(s) for s in json.loads(decoded)]

    async def dag_run_fan_in_alive(self, dag_run_id: ULID) -> bool:
        """
        Whether this run's fan-in or scope tracking is still present (not swept or TTL-expired).

        One DAG_RUN_FANIN hash covers every explicit join in the run, and one
        DAG_RUN_SCOPE_META hash every fan-out arm instance, so two EXISTS checks answer
        "has this run's tracking expired" whatever its shape. A run whose fan-outs have no
        join has scope tracking only. Used by StateManager.can_resume_dag_run to detect a
        run whose tracking is gone before attempting to resume it. With no ``fan_in_ttl``
        (the default) tracking only goes with the run's index, which get_dag_run already
        reports; this check matters when a run opted into a ttl.
        """
        return bool(
            await self.data_store.exists(
                self.DAG_RUN_FANIN(dag_run_id=dag_run_id), self.DAG_RUN_SCOPE_META(dag_run_id=dag_run_id)
            )
        )

    async def discard_dag_run_fan_ins(self, dag_run_id: ULID) -> None:
        """Delete the run's fan-in countdown and member hashes (see ``TaskStateProtocol``)."""
        await self.data_store.delete(
            self.DAG_RUN_FANIN(dag_run_id=dag_run_id), self.DAG_RUN_FANIN_MEMBERS(dag_run_id=dag_run_id)
        )

    async def refresh_dag_run_fan_in_ttl(self, dag_run_id: ULID, ttl: int | None = None) -> None:
        """
        Extend (never shrink) this run's fan-in tracking TTL ahead of a resume.

        ``ttl=None`` lifts any opt-in expiry, leaving the tracking to the Cleaner. No-op if
        the keys don't exist -- EXPIRE on a missing key is a harmless 0-return.
        """
        pipe = self.data_store.pipeline(transaction=False)
        _stage_extend_expiry(
            pipe,
            [self.DAG_RUN_FANIN(dag_run_id=dag_run_id), *self._scope_keys(dag_run_id)],
            ttl,
            first_set=False,
        )
        _stage_extend_expiry(
            pipe,
            [self.DAG_RUN_FANIN_MEMBERS(dag_run_id=dag_run_id)],
            None if ttl is None else ttl * 2,
            first_set=False,
        )
        await pipe.execute()

    # -- arm-instance scopes ---------------------------------------------------

    def _scope_keys(self, dag_run_id: ULID) -> list[str]:
        """Every per-run scope key, for TTL handling and cleanup."""
        return [
            self.DAG_RUN_SCOPE_PENDING(dag_run_id=dag_run_id),
            self.DAG_RUN_SCOPE_COUNT(dag_run_id=dag_run_id),
            self.DAG_RUN_SCOPE_META(dag_run_id=dag_run_id),
            self.DAG_RUN_SCOPE_MARKED(dag_run_id=dag_run_id),
            self.DAG_RUN_SCOPE_TERMINALS(dag_run_id=dag_run_id),
            self.DAG_RUN_FANOUTS(dag_run_id=dag_run_id),
        ]

    def _register_keys(self, dag_run_id: ULID) -> list[str]:
        return [
            self.DAG_RUN_SCOPE_PENDING(dag_run_id=dag_run_id),
            self.DAG_RUN_SCOPE_COUNT(dag_run_id=dag_run_id),
            self.DAG_RUN_SCOPE_MARKED(dag_run_id=dag_run_id),
        ]

    async def init_fanout(self, dag_run_id: ULID, fanout: FanoutInit, ttl: int | None = None) -> None:
        """Record a dispatching fan-out and its instance scopes in one transaction (see TaskStateProtocol)."""
        pipe: Any = self.data_store.pipeline(transaction=True)
        await self.stage_init_fanout(pipe, dag_run_id, fanout, ttl)
        await pipe.execute()

    async def stage_init_fanout(
        self, pipe: TransactionHandle, dag_run_id: ULID, fanout: FanoutInit, ttl: int | None = None
    ) -> None:
        """Stage ``init_fanout``'s writes onto *pipe* (see AtomicTaskStateProtocol)."""
        p: Any = pipe
        fanout_id = str(fanout.fanout_id)
        if fanout.instances:
            p.hset(self.DAG_RUN_FANOUTS(dag_run_id=dag_run_id), fanout_id, len(fanout.instances))
            p.hset(
                self.DAG_RUN_SCOPE_META(dag_run_id=dag_run_id),
                mapping={str(i.scope_id): f"{fanout_id}|{i.item_index:010d}" for i in fanout.instances},
            )
        for inst in fanout.instances:
            await self._register_scope_tasks_script(
                keys=self._register_keys(dag_run_id),
                args=[str(inst.scope_id), "", str(inst.root_task_id)],
                client=p,
            )
        if fanout.parent_scope_id is not None:
            await self._register_scope_tasks_script(
                keys=self._register_keys(dag_run_id),
                args=[str(fanout.parent_scope_id), str(fanout.registrant), fanout_id],
                client=p,
            )
        # Extend-only, as for fan-in: a later fan-out's shorter ttl cannot cut short an earlier one's.
        _stage_extend_expiry(p, self._scope_keys(dag_run_id), ttl, first_set=True)

    async def register_scope_tasks(
        self,
        dag_run_id: ULID,
        scope_id: ULID,
        task_ids: list[ULID],
        *,
        registrant: ULID | None,
    ) -> None:
        """Mark *task_ids* pending in *scope_id* before they are submitted (see TaskStateProtocol)."""
        if not task_ids and registrant is None:
            return
        await self._register_scope_tasks_script(
            keys=self._register_keys(dag_run_id),
            args=[
                str(scope_id),
                str(registrant) if registrant is not None else "",
                *(str(t) for t in task_ids),
            ],
        )

    async def stage_register_scope_tasks(
        self,
        pipe: TransactionHandle,
        dag_run_id: ULID,
        scope_id: ULID,
        task_ids: list[ULID],
        *,
        registrant: ULID | None,
    ) -> None:
        """Stage ``register_scope_tasks``' script onto *pipe* (see AtomicTaskStateProtocol)."""
        if not task_ids and registrant is None:
            return
        await self._register_scope_tasks_script(
            keys=self._register_keys(dag_run_id),
            args=[
                str(scope_id),
                str(registrant) if registrant is not None else "",
                *(str(t) for t in task_ids),
            ],
            client=cast("Any", pipe),
        )

    async def close_scope_task(
        self, dag_run_id: ULID, scope_id: ULID, task_id: ULID, *, terminal_id: ULID | None
    ) -> ScopeCloseResult:
        """Close *task_id* in its scope and cascade to its fan-out (see TaskStateProtocol)."""
        raw = await self._close_scope_task_script(
            keys=[
                self.DAG_RUN_SCOPE_PENDING(dag_run_id=dag_run_id),
                self.DAG_RUN_SCOPE_COUNT(dag_run_id=dag_run_id),
                self.DAG_RUN_SCOPE_META(dag_run_id=dag_run_id),
                self.DAG_RUN_SCOPE_MARKED(dag_run_id=dag_run_id),
                self.DAG_RUN_SCOPE_TERMINALS(dag_run_id=dag_run_id),
                self.DAG_RUN_FANOUTS(dag_run_id=dag_run_id),
            ],
            args=[str(scope_id), str(task_id), str(terminal_id) if terminal_id is not None else ""],
        )
        if isinstance(raw, bytes | str):
            fanout = raw.decode() if isinstance(raw, bytes) else raw
            return ScopeCloseResult(remaining=0, completed_fanout=ULID.from_str(fanout))
        return ScopeCloseResult(remaining=int(raw))

    async def get_fanout_terminals(self, dag_run_id: ULID, fanout_id: ULID) -> list[ULID]:
        """Return the fan-out's terminals, in item order then id order (see TaskStateProtocol)."""
        raw = cast(
            "set[bytes]", await self.data_store.smembers(self.DAG_RUN_SCOPE_TERMINALS(dag_run_id=dag_run_id))
        )
        prefix = f"{fanout_id}|"
        entries = sorted(m.decode() for m in raw if m.decode().startswith(prefix))
        return [ULID.from_str(e.split("|")[2]) for e in entries]

    async def get_scope_fanout(self, dag_run_id: ULID, scope_id: ULID) -> tuple[ULID, int] | None:
        """Return the scope's fan-out and its open-instance count (see TaskStateProtocol)."""
        meta = await self.data_store.hget(self.DAG_RUN_SCOPE_META(dag_run_id=dag_run_id), str(scope_id))
        if meta is None:
            return None
        fanout = (meta.decode() if isinstance(meta, bytes) else meta).split("|", 1)[0]
        count = await self.data_store.hget(self.DAG_RUN_FANOUTS(dag_run_id=dag_run_id), fanout)
        return ULID.from_str(fanout), int(count) if count is not None else 0

    async def reopen_scope_task(self, dag_run_id: ULID, scope_id: ULID, task_id: ULID) -> None:
        """Clear the stuck task's registrant mark ahead of a resume (see TaskStateProtocol)."""
        await self.data_store.srem(self.DAG_RUN_SCOPE_MARKED(dag_run_id=dag_run_id), f"{scope_id}|{task_id}")

    def stage_reopen_scope_task(
        self, pipe: TransactionHandle, dag_run_id: ULID, scope_id: ULID, task_id: ULID
    ) -> None:
        """Stage ``reopen_scope_task`` onto *pipe* (no execute)."""
        p: Any = pipe
        p.srem(self.DAG_RUN_SCOPE_MARKED(dag_run_id=dag_run_id), f"{scope_id}|{task_id}")

    async def register_dag_run_task(self, dag_run_id: ULID, task_id: ULID, *, closed: bool) -> None:
        """Add task_id straight to the run's pending or closed set (see TaskStateProtocol)."""
        key = (
            self.DAG_RUN_CLOSED(dag_run_id=dag_run_id)
            if closed
            else self.DAG_RUN_PENDING(dag_run_id=dag_run_id)
        )
        await self.data_store.sadd(key, bytes(task_id))

    def stage_register_dag_run_task(
        self, pipe: TransactionHandle, dag_run_id: ULID, task_id: ULID, *, closed: bool
    ) -> None:
        """Stage register_dag_run_task's SADD onto pipe (part of AtomicTaskStateProtocol)."""
        key = (
            self.DAG_RUN_CLOSED(dag_run_id=dag_run_id)
            if closed
            else self.DAG_RUN_PENDING(dag_run_id=dag_run_id)
        )
        p: Any = pipe
        p.sadd(key, bytes(task_id))

    async def close_dag_run_task(self, dag_run_id: ULID, task_id: ULID) -> int:
        """Atomically move task_id from the DAG run's pending set to closed; return the remaining count."""
        results: list[int] = await self._close_dag_run_task_script(
            keys=self._close_keys(dag_run_id), args=[bytes(task_id)]
        )
        return int(results[1])

    def _close_keys(self, dag_run_id: ULID) -> list[str]:
        return [
            self.DAG_RUN_PENDING(dag_run_id=dag_run_id),
            self.DAG_RUN_CLOSED(dag_run_id=dag_run_id),
            self.DAG_RUN_META(dag_run_id=dag_run_id),
            self.DAG_RUN_FAILED_TASKS(dag_run_id=dag_run_id),
        ]

    def stage_close_dag_run_task(self, pipe: TransactionHandle, dag_run_id: ULID, task_id: ULID) -> None:
        """
        Stage close_dag_run_task's script onto pipe (part of AtomicDagRunProtocol).

        Synchronous, so it can be staged from an ``atomic_save_if_status`` callback: an
        EVAL of the script source queues on the pipeline (a registered script object's
        call is a coroutine). The [removed, remaining] result is in the list returned by
        the eventual ``pipe.execute()``.
        """
        p: Any = pipe
        keys = self._close_keys(dag_run_id)
        p.eval(self._close_dag_run_task_source, len(keys), *keys, bytes(task_id))

    async def task_exists(self, task_id: ULID) -> bool:
        does_exists: int = await self.data_store.exists(self.TASK_DETAILS(task_id=task_id))
        return does_exists == 1

    async def _add_task_to_results(self, task_id: ULID, results: list[Task]) -> list[Task]:
        task = await self.get_task(task_id)
        if task:
            results.append(task)
        return results


# Atomically create and enqueue a new task (no rate limiting). The blob write and the
# run-meta seed are the paired task state's (_lua_store_blob, _lua_seed_run_meta). A task
# whose record already exists is left exactly as it is: returns 2 and writes nothing.
# KEYS[1] = task-queues:{queue}
# KEYS[2] = task:{task_id}
# KEYS[3] = task-type-idx:{name}
# KEYS[4] = dag-runs
# KEYS[5] = dag-run:{dag_run_id}:pending (placeholder key when task has no DAG run)
# KEYS[6] = dag-run:{dag_run_id}:meta (placeholder key when task has no DAG run)
# KEYS[7] = task-submitted-idx:{queue} (last KEY: the scripts read it as KEYS[#KEYS])
# ARGV[1] = submitted_at timestamp
# ARGV[2] = task_id bytes
# ARGV[3] = '1' to SADD the type index, '0' to SREM
# ARGV[4] = encoded task blob
# ARGV[5] = dag_run_id bytes (empty string if task is not part of a DAG run)
# ARGV[6] = dag_run_name (empty string if task is not part of a DAG run)
# Returns: 1 if created and enqueued, 2 if the task already exists
_SUBMIT_TEMPLATE = """
    if redis.call('EXISTS', KEYS[2]) == 1 then
        return 2
    end
    redis.call('ZADD', KEYS[1], ARGV[1], ARGV[2])
    __STORE_BLOB__
    redis.call('ZADD', KEYS[#KEYS], ARGV[1], ARGV[2])
    if ARGV[3] == '1' then
        redis.call('SADD', KEYS[3], ARGV[2])
    else
        redis.call('SREM', KEYS[3], ARGV[2])
    end
    if ARGV[5] ~= '' then
        redis.call('ZADD', KEYS[4], 'NX', ARGV[1], ARGV[5])
        redis.call('SADD', KEYS[5], ARGV[2])
        __SEED_RUN_META__
    end
    return 1
"""

# Atomically check the rate limit and enqueue.
# KEYS[1] = rate-limiter:{queue}
# KEYS[2] = task-queues:{queue}
# KEYS[3] = task:{task_id}
# KEYS[4] = task-type-idx:{name}
# KEYS[5] = dag-runs
# KEYS[6] = dag-run:{dag_run_id}:pending (placeholder key when task has no DAG run)
# KEYS[7] = dag-run:{dag_run_id}:meta (placeholder key when task has no DAG run)
# KEYS[8] = task-submitted-idx:{queue} (last KEY: the scripts read it as KEYS[#KEYS])
# ARGV[1] = earliest_time
# ARGV[2] = rate_numerator
# ARGV[3] = submitted_at timestamp
# ARGV[4] = task_id bytes
# ARGV[5] = '1'/'0' for type index
# ARGV[6] = encoded task blob
# ARGV[7] = dag_run_id bytes (empty string if task is not part of a DAG run)
# ARGV[8] = dag_run_name (empty string if task is not part of a DAG run)
# Returns: 1 if created and enqueued, 0 if rate-limited, 2 if the task already exists
# (nothing written, like _SUBMIT_TEMPLATE)
_SUBMIT_RATE_LIMITED_TEMPLATE = """
    if redis.call('EXISTS', KEYS[3]) == 1 then
        return 2
    end
    local numerator = tonumber(ARGV[2])
    redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', ARGV[1])
    -- An id whose record was deleted (cleanup_on) may still hold its slot in the window:
    -- it does not take a second one.
    local tracked = redis.call('ZSCORE', KEYS[1], ARGV[4]) ~= false
    if not tracked and (numerator == 0 or redis.call('ZCARD', KEYS[1]) >= numerator) then
        redis.call('SREM', KEYS[4], ARGV[4])
        return 0
    end
    redis.call('ZADD', KEYS[1], ARGV[3], ARGV[4])
    redis.call('ZADD', KEYS[2], ARGV[3], ARGV[4])
    __STORE_BLOB__
    redis.call('ZADD', KEYS[#KEYS], ARGV[3], ARGV[4])
    if ARGV[5] == '1' then
        redis.call('SADD', KEYS[4], ARGV[4])
    else
        redis.call('SREM', KEYS[4], ARGV[4])
    end
    if ARGV[7] ~= '' then
        redis.call('ZADD', KEYS[5], 'NX', ARGV[3], ARGV[7])
        redis.call('SADD', KEYS[6], ARGV[4])
        __SEED_RUN_META__
    end
    return 1
"""


class _SharedRedisTaskSubmitBase:
    """
    Shared TaskSubmitProtocol implementation for both Redis backends.

    Built over its paired task state on the same client: the submit scripts are
    ``_SUBMIT_TEMPLATE`` and ``_SUBMIT_RATE_LIMITED_TEMPLATE`` with the state's blob write
    and run-meta seed spliced in, and records are encoded and read through the state.
    """

    # Key constants — identical to SharedTaskAdapterMixin's constants.
    TASKS_BY_QUEUE = "task-queues:{queue}".format
    TASK_DETAILS = "task:{task_id}".format
    TASK_BY_TYPE_IDX = "task-type-idx:{name}".format
    TASK_SUBMITTED_IDX = "task-submitted-idx:{queue}".format  # see SharedTaskAdapterMixin
    QUEUE_RATE_LIMITER = "rate-limiter:{queue}".format
    DAG_RUNS = "dag-runs"
    DAG_RUN_PENDING = "dag-run:{dag_run_id}:pending".format
    # Identical key pattern on both Redis backends (flat Hash vs. JSON doc, same name).
    DAG_RUN_META = "dag-run:{dag_run_id}:meta".format
    DLQ_MISSING_DATA = "dlq-missing-data"

    def __init__(self, data_store: Redis, state: SharedTaskAdapterMixin) -> None:
        self._data_store = data_store
        self._state = state
        self._submit_source = _SUBMIT_TEMPLATE.replace(
            "__STORE_BLOB__", state._lua_store_blob("KEYS[2]", "ARGV[4]")
        ).replace("__SEED_RUN_META__", state._lua_seed_run_meta("KEYS[6]", "ARGV[6]"))
        self._submit_rate_limited_source = _SUBMIT_RATE_LIMITED_TEMPLATE.replace(
            "__STORE_BLOB__", state._lua_store_blob("KEYS[3]", "ARGV[6]")
        ).replace("__SEED_RUN_META__", state._lua_seed_run_meta("KEYS[7]", "ARGV[8]"))

    @property
    def backend_key(self) -> str:
        """Same key as the task state on this client (``SharedTaskAdapterMixin.backend_key``)."""
        return str(id(self._data_store))

    def _run_keys(self, task: Task) -> list[str]:
        """Return the run's pending and meta keys (placeholders outside a run), then the submitted index."""
        dag_run_id = task.dag_run_id if task.dag_run_id is not None else ""
        return [
            self.DAG_RUN_PENDING(dag_run_id=dag_run_id),
            self.DAG_RUN_META(dag_run_id=dag_run_id),
            # Always the last KEY, so each script finds it as KEYS[#KEYS].
            self.TASK_SUBMITTED_IDX(queue=task.queue),
        ]

    async def enqueue(self, task: Task) -> None:
        """
        Add an already-persisted task's ID to its queue (saga-safe re-enqueue).

        Writes the queue entry only (the ZADD), without rewriting the blob and without
        ``submit_task()``'s "skip the ZADD if the blob already exists" guard (which is
        what makes ``submit_task()`` unsafe to call for a task whose blob was just saved,
        or that was already submitted once before, e.g. a requeue). The record and the
        task's DAG-run membership are task-state data, committed before this by the
        caller's transaction (``UnitOfWork.submit``), so a cancel
        listing the run's tasks in between already finds the task.
        """
        assert task.submitted_at  # noqa: S101
        await self._data_store.zadd(
            self.TASKS_BY_QUEUE(queue=task.queue), {bytes(task.id): task.submitted_at.timestamp()}
        )

    async def submit_task(self, task: Task) -> bool:
        """
        Atomically create and enqueue a new task with no rate limiting. Status must already be SUBMITTED.

        Raises TaskAlreadyExistsError, having written nothing, if the task's record exists.
        """
        assert task.submitted_at  # noqa: S101
        is_active = "1" if task.status in TaskStatus.active_statuses() else "0"
        dag_run_id_bytes = bytes(task.dag_run_id) if task.dag_run_id is not None else b""
        extra_keys = self._run_keys(task)
        result: int = await cast(
            "Awaitable[int]",
            self._data_store.eval(
                self._submit_source,
                4 + len(extra_keys),
                self.TASKS_BY_QUEUE(queue=task.queue),
                self.TASK_DETAILS(task_id=task.id),
                self.TASK_BY_TYPE_IDX(name=task.name),
                self.DAG_RUNS,
                *extra_keys,
                task.submitted_at.timestamp(),
                bytes(task.id),
                is_active,
                self._state.pack(task),
                dag_run_id_bytes,
                task.dag_run_name or "",
            ),
        )
        if result == 2:
            raise TaskAlreadyExistsError(task.id)
        return result == 1

    async def submit_rate_limited_task(self, task: Task, queue_config: QueueConfig) -> bool:
        """
        Atomically check the rate limit and create and enqueue the task if there is room.

        Raises TaskAlreadyExistsError, having written nothing, if the task's record exists.
        """
        assert task.submitted_at  # noqa: S101
        now = dt.datetime.now(dt.UTC)
        earliest_time = now - dt.timedelta(seconds=queue_config.period_in_seconds() or 0)
        is_active = "1" if task.status in TaskStatus.active_statuses() else "0"
        dag_run_id_bytes = bytes(task.dag_run_id) if task.dag_run_id is not None else b""
        extra_keys = self._run_keys(task)
        result: int = await cast(
            "Awaitable[int]",
            self._data_store.eval(
                self._submit_rate_limited_source,
                5 + len(extra_keys),
                self.QUEUE_RATE_LIMITER(queue=task.queue),
                self.TASKS_BY_QUEUE(queue=task.queue),
                self.TASK_DETAILS(task_id=task.id),
                self.TASK_BY_TYPE_IDX(name=task.name),
                self.DAG_RUNS,
                *extra_keys,
                earliest_time.timestamp(),
                queue_config.rate_numerator or 0,
                task.submitted_at.timestamp(),
                bytes(task.id),
                is_active,
                self._state.pack(task),
                dag_run_id_bytes,
                task.dag_run_name or "",
            ),
        )
        if result == 2:
            raise TaskAlreadyExistsError(task.id)
        return result == 1

    async def clean_rate_limiter(
        self, queues: set[str], now: dt.datetime, rate_limit_age: dt.timedelta
    ) -> None:
        earliest_time = now - rate_limit_age
        pipe = self._data_store.pipeline(transaction=True)
        for queue in queues:
            pipe.zremrangebyscore(self.QUEUE_RATE_LIMITER(queue=queue), min=0, max=earliest_time.timestamp())
        await pipe.execute()

    async def get_next_task(self, queues: Sequence[str], pop_timeout: float = 0) -> Task | None:
        """
        Get the next task from the given queues, tried in the order given.

        Within a queue, tasks come out in score order, lowest first: the score is the
        submission time, so the oldest task goes first. Across queues, ``BZPOPMIN`` pops
        from the first non-empty key in ``queues``' order, which the caller sets
        (``SubmissionRateLimiter.concurrency_limits``: priority, then turns). Waits at most
        ``pop_timeout`` seconds (``BZPOPMIN``'s own 0 would mean forever; here it means a
        single non-blocking try).
        """
        task_queues = [self.TASKS_BY_QUEUE(queue=queue) for queue in queues]
        while pop_result := await self._pop(task_queues, pop_timeout):
            queue_name, task_id_bytes, _ = pop_result
            logger.debug("Popped task %s from %s", task_id_bytes, queue_name)
            task = await self._state.get_task(ULID.from_bytes(task_id_bytes))
            if task:
                return task
            logger.error(
                "Task %s popped from queue but data not found; adding to %s",
                task_id_bytes,
                self.DLQ_MISSING_DATA,
            )
            tasks_missing_data.add(1)
            now = dt.datetime.now(dt.UTC)
            await self._data_store.zadd(self.DLQ_MISSING_DATA, {task_id_bytes: now.timestamp()})
        logger.debug("task query timed out")
        return None

    async def _pop(self, keys: list[str], pop_timeout: float) -> tuple[bytes, bytes, float] | None:
        """One pop across *keys* in order: ``BZPOPMIN`` for up to *pop_timeout*, or one non-blocking try."""
        if not keys:
            return None
        if pop_timeout > 0:
            return cast(
                "tuple[bytes, bytes, float] | None",
                await self._data_store.bzpopmin(keys, timeout=pop_timeout),
            )
        for key in keys:
            popped = cast("list[tuple[bytes, float]]", await self._data_store.zpopmin(key))
            if popped:
                member, score = popped[0]
                return key.encode(), member, score
        return None
