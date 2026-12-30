"""
Protocol definitions for all pluggable adapters.

Routing:
- `RoutingBackendReadOnlyError` — raised by read-only backends on write operations.
- `QueueConfigProtocol` — interface for queue/role configuration and refresh-tag management.
- `RoutingBackendProtocol` — interface all routing backends must implement.
- `CancellationBusProtocol` — pub/sub channel for in-flight task cancellation signals.
- `RoutingNotificationProtocol` — config version key and per-role queue-config refresh signals.

Task storage / dead-letter queue (split-store protocols):
- `TaskStateProtocol` — task blob persistence, heartbeats, fan-in sets, DAG run index.
- `TaskSubmitProtocol` — composite submit/pop operations requiring co-located state and queue.
- `TaskQueueProtocol` — active queue membership and rate limiting.
- `TaskSchedulerProtocol` — scheduled/delayed task queue.
- `CronDAGSchedulerProtocol` — recurring cron-scheduled DAG entries.
- `TransactionHandle` — opaque write batch accepted by all Atomic protocol stage_* methods.
- `AtomicTaskStateProtocol` — extends TaskStateProtocol with pipeline staging methods.
- `AtomicTaskSchedulerProtocol` — extends TaskSchedulerProtocol with pipeline staging.
- `AtomicDeadQueueProtocol` — extends DeadQueueProtocol with pipeline staging.
- `AtomicCronDAGSchedulerProtocol` — extends CronDAGSchedulerProtocol with pipeline staging.
- `AtomicDagRunProtocol` — optional additive capability: fold DAG-run-terminal
  bookkeeping into the same pipeline as close_dag_run_task (Redis/RedisJSON only).
- `DeadQueueProtocol` — interface all dead-letter queue implementations must implement.
"""

from __future__ import annotations

from enum import StrEnum
from typing import TYPE_CHECKING, NamedTuple, runtime_checkable

from typing_extensions import Protocol

if TYPE_CHECKING:
    import datetime as dt
    from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Sequence
    from typing import Any

    from ulid import ULID

    from jobbers.models.cron_dag import CronDAGEntry
    from jobbers.models.dag import (
        DAGRunDetail,
        DagRunOutcome,
        DAGRunPagination,
        DAGRunSummary,
        FanoutInit,
        ScopeCloseResult,
    )
    from jobbers.models.queue_config import QueueConfig
    from jobbers.models.saga import PendingSagaWrite, SagaWrite
    from jobbers.models.task import Task, TaskPagination
    from jobbers.models.task_status import TaskStatus


class TransactionHandle(Protocol):  # pragma: no cover
    """
    Opaque write batch: a Redis pipeline or a SQL transaction batch.

    Created by an adapter's ``pipeline()`` method; passed to ``stage_*`` methods;
    committed by calling ``execute()``.  Redis ``Pipeline`` already satisfies this
    protocol structurally — no changes to Redis adapters are needed at the call site.
    """

    async def execute(self) -> list[object]: ...


class RoutingBackendReadOnlyError(Exception):
    """Raised when a write operation is attempted on a read-only routing backend."""


@runtime_checkable
class QueueConfigProtocol(Protocol):
    """Interface for queue/role configuration."""

    async def get_queue_config(self, queue: str) -> QueueConfig | None: ...
    async def save_queue_config(self, queue_config: QueueConfig) -> None: ...
    async def create_queue_config(self, queue_config: QueueConfig) -> bool: ...
    async def delete_queue(self, queue_name: str) -> list[str]: ...
    async def get_all_queues(self) -> list[str]: ...
    async def get_queues(self, role: str) -> set[str]: ...
    async def save_role(self, role: str, queues_set: set[str]) -> None: ...
    async def create_role(self, role: str, queues_set: set[str]) -> bool: ...
    async def get_all_roles(self) -> list[str]: ...
    async def delete_role(self, role: str) -> None: ...
    async def get_queue_limits(self, queues_set: set[str]) -> dict[str, int | None]: ...
    async def get_roles_for_queue(self, queue_name: str) -> list[str]: ...


@runtime_checkable
class RoutingBackendProtocol(Protocol):
    """Interface all routing backends must implement."""

    # Queue CRUD
    async def get_queue_config(self, queue: str) -> QueueConfig | None: ...
    async def save_queue_config(self, queue_config: QueueConfig) -> None: ...
    async def create_queue_config(self, queue_config: QueueConfig) -> bool: ...
    async def delete_queue(self, queue_name: str) -> list[str]: ...
    async def get_all_queues(self) -> list[str]: ...

    # Role CRUD
    async def get_queues(self, role: str) -> set[str]: ...
    async def save_role(self, role: str, queues_set: set[str]) -> None: ...
    async def create_role(self, role: str, queues_set: set[str]) -> bool: ...
    async def get_all_roles(self) -> list[str]: ...
    async def delete_role(self, role: str) -> None: ...

    # Role discovery for change notification
    async def get_roles_for_queue(self, queue_name: str) -> list[str]: ...

    # Lifecycle
    async def drop_stale_indexes(self) -> list[str]: ...


class CancellationKind(StrEnum):
    """Discriminator for a CancellationMessage: cancel a task, a whole DAG run, or abort a stale-marked task."""

    TASK = "task"
    DAG = "dag"
    STALE = "stale"


class CancellationMessage(NamedTuple):
    """A parsed cancellation-bus message: cancel one task, cancel every task in a DAG run, or abort a task the Cleaner already marked STALLED."""

    kind: CancellationKind
    id: ULID


class CancellationBusProtocol(Protocol):  # pragma: no cover
    """Pub/sub channel for in-flight task, DAG-run, and stale-task cancellation signals."""

    async def publish_cancellation(self, task_id: ULID) -> None: ...
    async def publish_dag_cancellation(self, dag_run_id: ULID) -> None: ...
    async def publish_stale_cancellation(self, task_id: ULID) -> None: ...
    def listen_cancellations(self) -> AsyncIterator[CancellationMessage]: ...


class RoutingNotificationProtocol(Protocol):  # pragma: no cover
    """Config version key, per-role refresh tags, and pub/sub change signals."""

    async def get_config_version(self) -> ULID | None: ...
    async def bump_config_version(self) -> ULID: ...
    async def get_refresh_tag(self, role: str) -> ULID: ...
    async def bump_refresh_tag(self, role: str) -> str: ...
    async def poll_refresh_signal(self, role: str) -> ULID: ...


class DeadQueueProtocol(Protocol):  # pragma: no cover
    """Interface for dead letter queue operations."""

    async def ensure_index(self) -> None: ...
    async def drop_stale_indexes(self) -> list[str]: ...
    async def add_to_dlq(self, task: Task, failed_at: dt.datetime) -> None: ...
    async def remove_from_dlq(self, task_id: ULID, queue: str, name: str) -> None: ...
    def stage_add(self, pipe: TransactionHandle, task: Task, failed_at: dt.datetime) -> None: ...
    def stage_remove(self, pipe: TransactionHandle, task_id: ULID, queue: str, name: str) -> None: ...
    async def get_history(self, task_id: str) -> list[dict[str, Any]]: ...
    async def get_by_ids(self, task_ids: list[str]) -> list[Task]: ...
    async def get_by_filter(
        self,
        queue: str | None,
        task_name: str | None,
        task_version: int | None,
        limit: int,
    ) -> list[Task]: ...
    async def remove_many(self, task_ids: list[str]) -> None: ...
    async def clean(self, earlier_than: dt.datetime) -> None: ...
    async def clean_orphaned_entries(self) -> int: ...


# ---------------------------------------------------------------------------
# Split-store protocols — use these for new cross-datastore implementations.
# ---------------------------------------------------------------------------


class TaskSubmitProtocol(Protocol):  # pragma: no cover
    """
    Composite submit and pop operations that require co-located task state and queue.

    These three operations span both ``TaskStateProtocol`` (blob persistence) and
    ``TaskQueueProtocol`` (queue membership).  Redis adapters implement them via
    atomic Lua scripts; SQL adapters implement them with a transaction that writes
    to both the tasks and task_queue tables.

    ``StateManager`` uses this protocol for all submission and dequeue operations.
    When state and queue live on the same backend, the same adapter object satisfies
    both ``TaskStateProtocol`` and ``TaskSubmitProtocol``.  In a split-store
    deployment (e.g. SQL state + Redis queue), a separate adapter can be supplied.
    """

    @property
    def backend_key(self) -> str:
        """
        Stable string identifying the datastore connection (see ``TaskStateProtocol.backend_key``).

        Equal to the task state's key when both write through the same connection: only
        then does StateManager stage queue writes into the task state's transaction.
        Otherwise the task records are committed first and the queue written after.
        """
        ...

    async def submit_task(self, task: Task) -> bool:
        """Persist the task blob and enqueue it atomically.  Returns True on success."""
        ...

    async def enqueue(self, task: Task) -> None:
        """
        Add an already-persisted task's ID to its queue; saga-mode counterpart to submit_task().

        Assumes the caller already saved the task blob via ``TaskStateProtocol.save_task()``
        (the first step of the saga). Unlike ``submit_task()``, this does not (re)persist the
        blob and is not gated on the blob's absence, so it is safe to call both for a
        brand-new submission (immediately after saving) and for re-enqueueing a task that
        was already submitted before (e.g. requeue after cancellation, or DLQ resubmission).
        Used by ``StateManager`` only when the queue does not share the task state's
        transaction (another connection, or ``force_saga``); otherwise it stages the
        equivalent write via ``AtomicTaskStateProtocol.stage_submit_task``/``stage_requeue``.
        """
        ...

    async def submit_rate_limited_task(self, task: Task, queue_config: QueueConfig) -> bool:
        """Check the sliding rate-limit window and enqueue only if under the limit."""
        ...

    async def get_next_task(self, queues: Sequence[str], pop_timeout: float = 0) -> Task | None:
        """
        Pop the next task, trying ``queues`` in the order given, waiting at most ``pop_timeout`` seconds.

        The first queue with a task gives its oldest one. Returns None if none arrived in
        time; 0 does not wait. Never waits longer: the caller re-reads its queues (pauses,
        role membership, capacity) between calls, so an unbounded wait would hide them.
        """
        ...

    async def clean_rate_limiter(
        self, queues: set[str], now: dt.datetime, rate_limit_age: dt.timedelta
    ) -> None:
        """Remove rate-limiter sorted-set entries older than ``rate_limit_age``."""
        ...


@runtime_checkable
class TaskStateProtocol(Protocol):  # pragma: no cover
    """
    Task blob persistence: stores task state, heartbeats, fan-in sets, and DAG run index.

    Does not manage queue membership — that belongs to TaskQueueProtocol.
    """

    @property
    def backend_key(self) -> str:
        """
        Stable string identifying the backend instance (e.g. Redis URL or SQL DSN).

        Used by StateManager to detect same-backend mode and enable atomic pipelines.
        """
        ...

    # Task blob CRUD
    async def save_task(self, task: Task) -> None: ...
    async def get_task(self, task_id: ULID) -> Task | None: ...
    async def get_tasks_bulk(self, task_ids: list[ULID]) -> list[Task | None]:
        """
        Fetch several tasks at once: one entry per requested id, **in request order**.

        A missing task is ``None`` in its position. The order is relied on:
        ``Task.parent_results()`` follows it, and ``FromParent(many=True)`` lists values
        in that order, which is what keeps a collector's inputs in item order.
        """
        ...

    async def task_exists(self, task_id: ULID) -> bool: ...
    async def get_active_tasks(self, queues: set[str]) -> list[Task]: ...
    def get_stale_tasks(self, queues: set[str], stale_time: dt.timedelta) -> AsyncGenerator[Task, None]: ...
    async def get_frozen_continuations(self, completed_before: dt.datetime) -> list[Task]:
        """
        DAG tasks stored COMPLETED with ``continuation_pending`` set, completed before the cutoff.

        Such a task's function finished, but its post-processing never got as far as
        closing it out of its run, which clears the flag in the same transaction: its
        worker was killed, or lost, in between. The Cleaner marks them
        CONTINUATION_FAILED (``StateManager.clean(frozen_continuation_age=...)``).
        """
        ...

    async def get_unqueued_submitted_tasks(
        self, queues: set[str], submitted_before: dt.datetime
    ) -> list[Task]:
        """
        Tasks in *queues* stored SUBMITTED, submitted before the cutoff, that are in no queue.

        Every way into a queue stores SUBMITTED, and a task leaves its queue only when a
        worker pops it, which it then claims (SUBMITTED -> STARTED). A task stored
        SUBMITTED in no queue was popped by a worker that died before its claim (or saved
        by a saga path that died before enqueueing it): nothing would ever run it. The
        Cleaner puts them back (``StateManager.clean(unclaimed_task_age=...)``). The cutoff
        only keeps the scan small: a just-popped task about to be claimed can still be
        returned, which the claim's guard makes harmless (``StateManager.claim_task``).
        """
        ...

    async def get_all_tasks(self, pagination: TaskPagination) -> list[Task]: ...

    # Heartbeat
    async def update_task_heartbeat(self, task: Task) -> None:
        """Write *task*'s heartbeat as given, creating it if absent: for tests and tooling."""
        ...

    async def refresh_task_heartbeat(self, task: Task) -> None:
        """
        Move *task*'s heartbeat to ``task.heartbeat_at`` if it has one; never create one.

        The heartbeat is a lease: created by the claim, in the claim's own transaction
        (``AtomicTaskStateProtocol.stage_set_heartbeat``), and removed by the write that
        ends the attempt. A running task's beats only refresh it, so a beat that lands
        after the task left ``STARTED`` cannot leave an entry behind.
        """
        ...

    async def remove_task_heartbeat(self, task: Task) -> None: ...

    async def request_task_cancel(self, task: Task) -> bool:
        """
        Record a user's cancel request on *task*'s heartbeat lease; return whether it has one.

        The request lives exactly as long as the lease: it is written only while the task
        holds a heartbeat (in one step with that check), and removed with the heartbeat by
        the write that takes the task out of ``STARTED``. So it can neither outlive the
        attempt it was meant for nor reach the next one. The pub/sub broadcast is the fast
        path; this is what a worker that missed it finds (``get_cancel_requests``).
        """
        ...

    async def get_cancel_requests(
        self, task_ids: Sequence[ULID], dag_run_ids: Sequence[ULID]
    ) -> tuple[set[ULID], set[ULID]]:
        """
        Return which of *task_ids* hold a cancel request, and which of *dag_run_ids* are being cancelled.

        One round trip however many ids: a worker asks this for its running tasks every
        cancel-poll interval (``CancelRegistry.poll_stored_cancellations``).
        """
        ...

    async def clear_saga_write(self, write: PendingSagaWrite) -> None:
        """Remove *write*'s record, only if it is still the one stored (same token)."""
        ...

    async def get_saga_writes(
        self, kind: SagaWrite, recorded_before: dt.datetime, limit: int = 500
    ) -> list[PendingSagaWrite]:
        """
        Return recorded writes of *kind* older than the cutoff, oldest first.

        Only writes that never ran, or whose clear was lost, are still recorded, so this
        reads what a crash or a store error left behind, not history.
        """
        ...

    # Fan-in tracking (scoped per DAG run — consolidated into per-run structures on
    # Redis backends so key count stays flat regardless of collector/nesting count;
    # SQL backends accept dag_run_id for protocol parity but don't need it for routing)
    async def init_fan_in(
        self, dag_run_id: ULID, fan_in_key: str, predecessor_ids: set[ULID], ttl: int | None = None
    ) -> None: ...
    async def fan_in_complete(self, dag_run_id: ULID, fan_in_key: str, task_id: ULID) -> int: ...
    async def get_fan_in_members(self, dag_run_id: ULID, fan_in_key: str) -> list[ULID]: ...
    async def get_fan_in_remaining(self, dag_run_id: ULID, fan_in_key: str) -> int | None:
        """
        How many of the join's predecessors have not reported yet; None if it was never initialised.

        Read-only. Used when post-processing is redone: a predecessor that already reported
        gets -1 from ``fan_in_complete`` whether or not its join was then submitted, so the
        redo asks whether the join is due instead.
        """
        ...

    async def dag_run_fan_in_alive(self, dag_run_id: ULID) -> bool:
        """
        Whether this run's fan-in and arm-scope tracking is still present (not expired/swept).

        True if either kind of tracking exists: a run whose fan-outs have no explicit join
        records scopes but no fan-in sets, and is just as resumable.
        """
        ...

    async def refresh_dag_run_fan_in_ttl(self, dag_run_id: ULID, ttl: int | None = None) -> None:
        """Extend (never shrink) this run's fan-in and scope tracking TTL. No-op if it doesn't exist."""
        ...

    async def discard_dag_run_fan_ins(self, dag_run_id: ULID) -> None:
        """
        Delete every fan-in set of a run that never started: one whose root was refused.

        A DAG's fan-ins are written before its root is submitted, so a fast predecessor
        never reports into a set that does not exist yet. A root refused by its queue's
        rate limit leaves them behind in a run that never joins the run index, which is
        all the Cleaner sweeps (``clean_dag_runs``), so nothing else would delete them.
        Only for a run with nothing submitted: it deletes the sets whatever their state.
        """
        ...

    # Arm-instance scopes. Each fan-out arm instance is a scope (Task.scope_id); a fan-out
    # completes when every one of its instances has no pending task left, and its
    # collector's parents are the tasks that ended each instance (its "terminals"). Only
    # tasks *inside* a fan-out arm have a scope; the top level of a run is tracked by the
    # run's own pending set, so none of these are called with a None scope.
    async def init_fanout(self, dag_run_id: ULID, fanout: FanoutInit, ttl: int | None = None) -> None:
        """
        Record a dispatching fan-out: its open-instance count, and one scope per instance.

        Each instance starts with its root task pending. When ``fanout.parent_scope_id`` is
        set (a nested fan-out), the collector is also registered pending in that scope,
        with ``fanout.registrant`` marked as having a successor -- that is what keeps the
        enclosing arm open until this fan-out's collector has run. One transaction.
        """
        ...

    async def register_scope_tasks(
        self,
        dag_run_id: ULID,
        scope_id: ULID,
        task_ids: list[ULID],
        *,
        registrant: ULID | None,
    ) -> None:
        """
        Mark *task_ids* pending in *scope_id*. Called before they are submitted.

        *registrant* is the task that spawned them; it is marked as having a successor so
        that its own close does not record it as a terminal. ``None`` when nothing in the
        scope spawned them (a fan-out's arm roots).

        Idempotent per task while it is pending. A task that already closed in the scope
        is pending again.
        """
        ...

    async def close_scope_task(
        self, dag_run_id: ULID, scope_id: ULID, task_id: ULID, *, terminal_id: ULID | None
    ) -> ScopeCloseResult:
        """
        Close *task_id* in its scope, recording a terminal if it ended its path.

        The task is recorded as a terminal -- under *terminal_id*, usually its own id --
        unless it was marked as a registrant. ``terminal_id=None`` means it is never a
        terminal (a task feeding an explicit join). When the scope's pending count reaches
        zero, its fan-out's open-instance count drops; the close that takes that to zero
        reports the fan-out in ``completed_fanout``. Atomic, and idempotent: closing a task
        that is not pending reports ``remaining=-1`` and changes nothing.
        """
        ...

    async def get_fanout_terminals(self, dag_run_id: ULID, fanout_id: ULID) -> list[ULID]:
        """Return the fan-out's terminals in item order, then id order within an instance: the collector's parents."""
        ...

    async def get_scope_fanout(self, dag_run_id: ULID, scope_id: ULID) -> tuple[ULID, int] | None:
        """
        Return the fan-out *scope_id* is an arm instance of, and how many of its instances are still open.

        None for a scope that is not an arm instance of a recorded fan-out. Read-only. Used
        when post-processing is redone: closing a task a second time reports
        ``remaining=-1``, so a redo whose first attempt closed the fan-out's last instance
        but failed to submit the collector asks whether the fan-out is finished instead.
        """
        ...

    async def reopen_scope_task(self, dag_run_id: ULID, scope_id: ULID, task_id: ULID) -> None:
        """
        Prepare a stuck task in *scope_id* to be retried by a resume.

        Clears any registrant mark left from its failed attempt. The task itself never
        closed, so it is still pending.
        """
        ...

    # DAG run index
    async def register_dag_run_task(self, dag_run_id: ULID, task_id: ULID, *, closed: bool) -> None:
        """
        Add *task_id* to the run's membership index directly, as pending or already closed.

        Normally this happens as a side effect of enqueueing, so a task that is created
        already in a terminal status and never submitted (the router placeholder) would be
        absent from ``get_dag_run``'s task list -- and therefore invisible to
        ``can_resume_dag_run``, which is what makes a run resumable. This is how such a
        task joins the run.

        ``closed=False`` for a stuck status, matching where a real FAILED task ends up
        (``finalize_dag_run_task`` never closes one). ``closed=True`` for a non-stuck
        terminal status, matching a real completed task. Idempotent.
        """
        ...

    async def get_dag_runs(self, pagination: DAGRunPagination) -> tuple[list[DAGRunSummary], int]: ...
    async def get_dag_run(self, dag_run_id: ULID) -> DAGRunDetail | None: ...
    async def clean_dag_runs(
        self, now: dt.datetime, max_age: dt.timedelta, *, include_in_progress: bool = False
    ) -> list[tuple[ULID, str]]:
        """
        Delete runs submitted more than ``max_age`` ago, with all their tracking.

        Keeps a run that still has a task in flight (``dag_run_in_progress`` over its
        pending tasks' statuses) unless ``include_in_progress`` is set. Returns the id and
        queue of every ``SCHEDULED`` task deleted (only possible with
        ``include_in_progress``), whose scheduler entries live in another store and are
        the caller's to remove.
        """
        ...

    async def close_dag_run_task(self, dag_run_id: ULID, task_id: ULID) -> int:
        """
        Mark task_id resolved within dag_run_id's pending set; return the remaining count.

        Returns -1 if task_id was not pending (already closed, or the run's pending
        key/rows expired) — callers must treat -1 as "do not trigger the sweep",
        exactly like fan_in_complete's -1 sentinel.
        """
        ...

    # DAG run aggregate status — wholly additive to the pending/closed mechanism above;
    # neither of these reads or writes DAG_RUN_PENDING/DAG_RUN_CLOSED state.
    async def record_dag_run_task_terminal(
        self, dag_run_id: ULID, task_id: ULID, outcome: DagRunOutcome
    ) -> None:
        """
        Record *task_id*'s outcome in its run, replacing any earlier one, and recompute the run's status.

        Outcomes are kept per task, and the run's failed/completed counts are their
        totals, so recording the same outcome twice changes nothing. No-op if the run's
        record is missing.
        """
        ...

    async def forget_dag_run_task_outcomes(self, dag_run_id: ULID, task_ids: list[ULID]) -> None:
        """
        Drop the recorded outcomes of *task_ids* and recompute the run's status.

        For tasks about to run again. ``stage_requeue`` stages this for a DAG task on the
        atomic backends; saga paths call it themselves. No-op if none had an outcome or the
        run's record is missing.
        """
        ...

    # DAG run cancellation — a persisted marker, since "cancelling" can't be derived
    # from the completed/failed counters alone (a run can be cancelling with zero
    # failures recorded yet).
    async def mark_dag_run_cancelling(self, dag_run_id: ULID) -> bool:
        """
        Idempotently record that cancellation was requested for this run; return whether the run exists.

        Checks the run exists and marks it in one step, so a run deleted meanwhile (the
        Cleaner's sweep) gets no flag: nothing would remove one, since the sweep walks
        only existing runs.
        """
        ...

    async def is_dag_run_cancelling(self, dag_run_id: ULID) -> bool:
        """Cheap check: has cancellation been requested for this run? False if the run doesn't exist."""
        ...

    async def clear_dag_run_cancellation(self, dag_run_id: ULID) -> None:
        """
        Clear a previously-set cancellation marker (see "Resuming DAG runs" in docs/interacting-with-dags.md).

        Required before resuming a cancelled run: otherwise the resumed task's own
        descendants would be recorded CANCELLED as they are spawned and its retries
        turned into cancels. No-op if the run isn't cancelling.
        """
        ...

    # Lifecycle
    async def ensure_index(self) -> None: ...
    async def drop_stale_indexes(self) -> list[str]: ...
    async def delete_tasks_if(
        self, task_ids: Sequence[ULID], deletable: Callable[[Task], bool]
    ) -> list[Task]:
        """
        Delete each task whose *stored* record satisfies *deletable*; return the tasks deleted.

        The one way a task record is deleted. *deletable* is judged on records read under
        the delete's own guard (Redis WATCH, SQL row locks), so a write that lands after the
        caller decided -- a resume or DLQ resubmit requeueing the task -- is seen, and the
        task is kept. A deleted task's index entries (heartbeat, cancel request, type and
        submitted indexes, queue entry) go in the same transaction. Missing ids are skipped.
        """
        ...

    async def clean_terminal_tasks(self, now: dt.datetime, max_age: dt.timedelta) -> None: ...


@runtime_checkable
class TaskQueueProtocol(Protocol):  # pragma: no cover
    """
    Active queue membership: enqueue, dequeue, and rate limiting.

    Operates on task IDs and scores, not task blobs — the blob is the task_state's concern.
    """

    @property
    def backend_key(self) -> str: ...

    async def enqueue(self, task_id: ULID, queue: str, score: float) -> bool:
        """Enqueue task_id into queue with the given score.  Returns False if already queued (NX)."""
        ...

    async def get_next_task_id(
        self, queues: Sequence[str], pop_timeout: float = 0
    ) -> tuple[ULID, str] | None:
        """
        Blocking pop, trying ``queues`` in the order given.  Returns (task_id, queue_name) or None.

        Within a queue, the lowest score comes out first; across queues, the first in
        ``queues`` with a task wins.
        """
        ...

    async def remove_from_queue(self, task_id: ULID, queue: str) -> None: ...

    async def check_rate_limit_and_enqueue(
        self,
        task_id: ULID,
        queue: str,
        score: float,
        window_start: float,
        max_count: int,
    ) -> bool:
        """Atomically check the sliding window and enqueue if under limit.  Returns False if rate-limited."""
        ...

    async def clean(self, queues: set[str], now: dt.datetime, rate_limit_age: dt.timedelta) -> None: ...


@runtime_checkable
class TaskSchedulerProtocol(Protocol):  # pragma: no cover
    """Scheduled/delayed task queue — promotes tasks into active queues at their run_at time."""

    @property
    def backend_key(self) -> str: ...

    async def add(self, task: Task, run_at: dt.datetime) -> None: ...
    async def remove(self, task_id: ULID, queue: str) -> None: ...
    async def get_run_at(self, task_id: ULID) -> dt.datetime | None: ...
    async def next_due_bulk(
        self, n: int, queues: list[str] | None = None
    ) -> list[tuple[Task, dt.datetime]]: ...
    async def get_by_filter(
        self,
        queue: str | None,
        task_name: str | None,
        task_version: int | None,
        limit: int,
        start_after: str | None,
    ) -> list[tuple[Task, dt.datetime]]: ...

    async def recover_orphans(self, now: dt.datetime) -> None: ...

    async def scheduled_queues(self) -> set[str]:
        """
        Return every queue holding at least one scheduled task, configured or not.

        Unlike every other read here this does not go through ``get_all_queues``, so it
        also finds the scheduled work of a queue that was deleted: the Scheduler and
        ``/scheduled-tasks`` enumerate by configured queue and can no longer see it.
        """
        ...


# ---------------------------------------------------------------------------
# Atomic sub-protocols — extend the base protocols with transaction staging.
# The task state must implement AtomicTaskStateProtocol and AtomicDagRunProtocol:
# its own tables are always written in one transaction. Every other store (queue,
# scheduler, DLQ, cron) joins that transaction only when it shares the task state's
# datastore connection (equal backend_key); otherwise it is written after the commit.
# ---------------------------------------------------------------------------


@runtime_checkable
class AtomicTaskStateProtocol(TaskStateProtocol, Protocol):  # pragma: no cover
    """TaskStateProtocol + pipeline staging methods for same-backend atomic operations (Redis or SQL)."""

    def pipeline(self, transaction: bool = True) -> TransactionHandle: ...

    def stage_save(self, pipe: TransactionHandle, task: Task) -> None: ...
    def stage_requeue(self, pipe: TransactionHandle, task: Task) -> None:
        """Stage the save, the queue entry and the run-outcome forget (a task back in its queue runs again)."""
        ...

    def stage_submit_task(self, pipe: TransactionHandle, task: Task) -> None:
        """Stage the save, the queue entry and the DAG-run registration of a first submit."""
        ...

    def stage_remove_from_queue(self, pipe: TransactionHandle, task: Task) -> None: ...
    def stage_forget_dag_run_task_outcomes(
        self, pipe: TransactionHandle, dag_run_id: ULID, task_ids: list[ULID]
    ) -> None:
        """Stage ``forget_dag_run_task_outcomes`` onto *pipe* (no execute)."""
        ...

    def stage_set_heartbeat(self, pipe: TransactionHandle, task: Task) -> None:
        """Stage writing *task*'s heartbeat (``task.heartbeat_at``): the claim's lease."""
        ...

    def stage_remove_heartbeat(self, pipe: TransactionHandle, task: Task) -> None:
        """Stage removing *task*'s heartbeat lease, and with it any cancel request on it."""
        ...

    def stage_record_saga_write(self, pipe: TransactionHandle, write: PendingSagaWrite) -> None:
        """
        Stage recording *write*, replacing any earlier one of its kind for its task.

        ``UnitOfWork`` stages it with the task-state change a saga write follows, and
        clears it once the write ran; the Cleaner redoes one still recorded
        (``StateManager.clean(saga_write_age=...)``).
        """
        ...

    def stage_reopen_scope_task(
        self, pipe: TransactionHandle, dag_run_id: ULID, scope_id: ULID, task_id: ULID
    ) -> None:
        """Stage ``reopen_scope_task`` onto *pipe*, so a retry's reopen commits with its requeue."""
        ...

    def stage_init_fan_in(
        self,
        pipe: TransactionHandle,
        dag_run_id: ULID,
        fan_in_key: str,
        predecessor_ids: set[ULID],
        ttl: int | None = None,
    ) -> None: ...
    def stage_register_dag_run_task(
        self, pipe: TransactionHandle, dag_run_id: ULID, task_id: ULID, *, closed: bool
    ) -> None: ...
    def stage_register_dag_run(self, pipe: TransactionHandle, task: Task) -> None:
        """
        Stage a submitted task's DAG-run registration: the run's index entry and record, and its pending membership.

        A no-op for a task outside a run. Staged with the task's record whatever the
        queue: membership is task-state data, and a DAG cancel lists the run's tasks after
        marking it, so it must find every task whose record committed before the mark.
        ``stage_submit_task`` stages it too.
        """
        ...

    async def read_for_watch(self, pipe: TransactionHandle, task_id: ULID) -> Task | None: ...

    async def stage_init_fanout(
        self, pipe: TransactionHandle, dag_run_id: ULID, fanout: FanoutInit, ttl: int | None = None
    ) -> None:
        """Stage ``init_fanout`` onto *pipe*, so a fan-out is recorded in the same transaction as its arms."""
        ...

    async def transact_on_records(
        self,
        task_ids: list[ULID],
        plan: Callable[
            [list[Task | None], frozenset[ULID]], Callable[[TransactionHandle], Awaitable[None]] | None
        ],
        *,
        runs: Sequence[ULID] = (),
    ) -> bool:
        """
        Read *task_ids*' records and *runs*' cancel flags under a guard; commit *plan*'s writes only if none changed.

        ``plan(stored, cancelling)`` gets the records (None for an absent one), in order,
        and the runs among *runs* marked cancelling, and returns None to write nothing,
        or an async function that stages the writes into the transaction. Returns
        whether a transaction committed.

        This is the one primitive behind ``StateManager.spawn``: deciding from the stored
        state what to create, and creating it, are one step, so two writers of the same
        records (a first attempt and a resume's redo of the same post-processing) cannot
        both act on a read the other has made stale, and a cancel cannot land between a
        spawn's look at the run and its commit.

        Locking strategy: Redis WATCHes the records and each run's cancel flag and reruns
        ``plan`` from a fresh read when one changes before EXEC (``plan`` must therefore
        be safe to call again). SQL takes locks in the order every status change takes
        them, task rows before ``dag_runs`` (two transactions taking them in opposite
        orders deadlock): the present rows FOR UPDATE, in id order, then each run's
        ``dag_runs`` row, which carries the cancel flag and is the anchor that serialises
        two creators of a task that does not exist yet (an absent row cannot be locked);
        then it reads again each record that was absent, since a creator holding the
        anchor may have written it. (SQLite has no FOR UPDATE; its writers are
        serialised by the database lock.)
        """
        ...

    async def stage_register_scope_tasks(
        self,
        pipe: TransactionHandle,
        dag_run_id: ULID,
        scope_id: ULID,
        task_ids: list[ULID],
        *,
        registrant: ULID | None,
    ) -> None:
        """Stage ``register_scope_tasks`` into *pipe*'s transaction (see TaskStateProtocol)."""
        ...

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

        ``expected`` None means the task must not exist yet: the compare-and-set that
        creates one (``StateManager.create_task``). Two creators of one id race to exactly
        one write: Redis by WATCH, SQL by the primary key (an absent row cannot be locked).

        Reads the stored task under lock; if its status matches ``expected`` and
        ``require`` (if given) accepts the stored task, stages the caller-supplied
        ``task`` save and calls stage_extra(pipe) (e.g. a dead-letter add) before
        committing both atomically. Returns False -- nothing staged or committed --
        otherwise.

        ``with_heartbeat`` makes the stored task given to ``require`` carry its current
        heartbeat (``heartbeat_at``), and a heartbeat written between the read and the
        commit makes the write retry from the read, so a guard on the heartbeat holds at
        commit. SQL keeps the heartbeat in the task's row, so it always does; Redis keeps
        it in the queue's heartbeat set and watches that set only when asked, because then
        every heartbeat in the queue makes the transaction retry. Only the Cleaner's
        stall write asks.

        ``unless_cancelling`` names a DAG run whose cancel flag is read under the same
        guard: if the run is marked cancelling, nothing is written and False is
        returned. ``StateManager.transition`` passes it for every write that puts a DAG
        task back in its queue or the scheduler, so no such write can land behind a
        cancel that already listed the task. Redis WATCHes the run's flag key; SQL locks
        the run's ``dag_runs`` row after the task row, the order every status change
        takes them in.

        Locking strategy: WATCH/MULTI (Redis) or SELECT FOR UPDATE (SQL).
        """
        ...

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
        """
        ``atomic_save_if_status``, returning the transaction's per-op results, or None if not applied.

        The save's result comes first, then whatever ``stage_extra`` staged, in order:
        for a caller that needs a staged op's result (``finalize_dag_run_task`` reads its
        run's remaining pending count from the close it stages).
        """
        ...


@runtime_checkable
class AtomicTaskSchedulerProtocol(TaskSchedulerProtocol, Protocol):  # pragma: no cover
    """TaskSchedulerProtocol + pipeline staging for same-backend atomic operations."""

    def pipeline(self, transaction: bool = True) -> TransactionHandle: ...
    def stage_add(self, pipe: TransactionHandle, task: Task, run_at: dt.datetime) -> None: ...
    def stage_remove(self, pipe: TransactionHandle, task_id: ULID, queue: str) -> None: ...


@runtime_checkable
class AtomicDeadQueueProtocol(DeadQueueProtocol, Protocol):  # pragma: no cover
    """DeadQueueProtocol + a backend_key for same-backend detection."""

    @property
    def backend_key(self) -> str: ...

    def pipeline(self, transaction: bool = True) -> TransactionHandle: ...


@runtime_checkable
class AtomicDagRunTerminalProtocol(Protocol):  # pragma: no cover
    """
    Staging for the run's terminal counter write alone. Implemented by all three backends.

    Split out from AtomicDagRunProtocol because the two have different users. Folding
    *this* write into a caller's pipeline is about atomicity, not round trips: a
    placeholder that is registered into its run's pending set but whose terminal outcome
    never posted leaves the run reporting `running` with a stuck task in it. That matters
    on SQL exactly as much as on Redis, even though SQL has no round trip to save here
    (its record_dag_run_task_terminal is already a single UPDATE).

    AtomicDagRunProtocol additionally stages the pending -> closed *move*, which is where
    the round-trip saving and the sweep semantics live, and which only the Redis adapters
    implement.
    """

    def pipeline(self, transaction: bool = True) -> TransactionHandle: ...

    def stage_record_dag_run_task_terminal(
        self, pipe: TransactionHandle, dag_run_id: ULID, task_id: ULID, outcome: DagRunOutcome
    ) -> None:
        """
        Stage ``record_dag_run_task_terminal`` onto pipe (no execute).

        Synchronous, so a caller can stage it from an ``atomic_save_if_status`` callback
        and record a task's outcome in the same transaction as the status write that
        produced it: a write that loses its compare-and-set then records nothing.
        """
        ...


@runtime_checkable
class AtomicDagRunProtocol(AtomicDagRunTerminalProtocol, Protocol):  # pragma: no cover
    """
    Optional additive capability, checked independently of AtomicTaskStateProtocol.

    Lets StateManager fold record_dag_run_task_terminal + close_dag_run_task into a
    single pipelined round trip instead of two separate EVALSHA calls.

    Not part of AtomicTaskStateProtocol itself -- an adapter can be atomic-pipeline-
    eligible (stage_save, stage_requeue, etc.) without implementing this. All three
    task-state adapters implement it. The staged close's result must be
    ``[removed, remaining]`` (``[0, -1]`` when the task was not pending), which is what
    StateManager reads back from the transaction's result list.
    """

    def stage_close_dag_run_task(self, pipe: TransactionHandle, dag_run_id: ULID, task_id: ULID) -> None:
        """Stage close_dag_run_task's SREM/SADD/SCARD move onto pipe (see stage_record_dag_run_task_terminal)."""
        ...


class CronDAGSchedulerProtocol(Protocol):  # pragma: no cover
    """Interface for recurring cron-scheduled DAG entries."""

    async def add(self, entry: CronDAGEntry, next_run_at: dt.datetime) -> None: ...
    async def remove(self, cron_id: ULID) -> None: ...
    async def get(self, cron_id: ULID) -> CronDAGEntry | None: ...
    async def next_due_bulk(self, n: int) -> list[tuple[CronDAGEntry, dt.datetime]]: ...
    async def reschedule(self, cron_id: ULID, next_run_at: dt.datetime) -> None: ...
    async def get_active_run(self, cron_id: ULID) -> str | None: ...
    async def set_active_run(
        self, cron_id: ULID, task_id: ULID, ttl: int = 86400, nx: bool = False
    ) -> bool: ...
    async def clear_active_run(self, cron_id: ULID) -> None: ...
    async def get_next_run_at(self, cron_id: ULID) -> dt.datetime | None: ...
    async def list(
        self, offset: int = 0, limit: int = 50
    ) -> tuple[list[tuple[CronDAGEntry, dt.datetime]], int]: ...

    async def try_acquire_dispatch_lock(self, cron_id: ULID, ttl: int = 60) -> bool:
        """
        Atomically claim the right to dispatch this cron entry's current due run.

        Returns True if claimed, False if another dispatcher already holds it.
        Distinct from (and much shorter-lived than) the active-run marker set by
        ``set_active_run`` — this only guards the brief window of the dispatch
        operation itself (reschedule + fan-in init + submit), not how long the
        dispatched DAG run takes to execute. Guards against two scheduler instances
        racing to dispatch the same due occurrence (e.g. during a rolling restart);
        self-heals via TTL if a dispatcher crashes mid-operation without releasing it.
        """
        ...

    async def release_dispatch_lock(self, cron_id: ULID) -> None:
        """Release a dispatch lock held via try_acquire_dispatch_lock, if any."""
        ...


@runtime_checkable
class AtomicCronDAGSchedulerProtocol(CronDAGSchedulerProtocol, Protocol):  # pragma: no cover
    """
    CronDAGSchedulerProtocol + pipeline staging for same-backend atomic operations.

    ``backend_key`` allows ``StateManager`` to detect when the cron scheduler shares
    a backend with the task-state adapter and fold cron ops into the same pipeline.
    The three ``stage_*`` methods cover the two hot dispatch-path touch points:
    - ``dispatch_cron_dag``: ``stage_reschedule`` + ``stage_set_active_run`` (+ fan-in)
    - ``complete_task`` (a cron root task): ``stage_clear_active_run`` (+ task save)
    """

    @property
    def backend_key(self) -> str: ...

    def pipeline(self, transaction: bool = True) -> TransactionHandle: ...

    def stage_reschedule(self, pipe: TransactionHandle, cron_id: ULID, next_run_at: dt.datetime) -> None: ...

    def stage_set_active_run(
        self,
        pipe: TransactionHandle,
        cron_id: ULID,
        task_id: ULID,
        ttl: int = 86400,
        nx: bool = False,
    ) -> None: ...

    def stage_clear_active_run(self, pipe: TransactionHandle, cron_id: ULID) -> None: ...
