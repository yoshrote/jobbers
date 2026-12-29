from __future__ import annotations

import asyncio
import datetime as dt
import logging
import os
import time
from collections import defaultdict
from contextlib import contextmanager
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Any, TypeVar, cast

from croniter import croniter
from opentelemetry import metrics
from ulid import ULID

from jobbers import registry
from jobbers.constants import DEFAULT_QUEUE, DEFAULT_ROLE
from jobbers.models.cron_dag import ConcurrencyPolicy
from jobbers.models.dag import (
    DAGCancelResult,
    DAGCancelTaskResult,
    DAGResumePrecheck,
    DAGResumeReason,
    DAGResumeResult,
    FanInCallback,
    collect_fan_in_keys,
    collect_queues,
)
from jobbers.models.queue_config import QueueConfig
from jobbers.models.saga import PendingSagaWrite, SagaWrite
from jobbers.models.task import Task, TaskAlreadyExistsError, TaskPagination
from jobbers.models.task_config import DeadLetterPolicy
from jobbers.models.task_status import ALLOWED_TRANSITIONS, TaskStatus
from jobbers.protocols import CancellationKind, RoutingBackendReadOnlyError

if TYPE_CHECKING:
    from collections.abc import (
        Awaitable,
        Callable,
        Collection,
        Coroutine,
        Iterable,
        Iterator,
        Mapping,
        Sequence,
    )

    from jobbers.models.cron_dag import CronDAGEntry
    from jobbers.models.dag import (
        DAGNode,
        DAGRunDetail,
        DagRunOutcome,
        DAGRunPagination,
        DAGRunSummary,
        DAGTaskSpec,
        FanoutInit,
        ScopeCloseResult,
    )
    from jobbers.protocols import (
        AtomicCronDAGSchedulerProtocol,
        AtomicDagRunProtocol,
        AtomicDeadQueueProtocol,
        AtomicTaskSchedulerProtocol,
        AtomicTaskStateProtocol,
        CancellationBusProtocol,
        CronDAGSchedulerProtocol,
        DeadQueueProtocol,
        RoutingBackendProtocol,
        RoutingNotificationProtocol,
        TaskSchedulerProtocol,
        TaskStateProtocol,
        TaskSubmitProtocol,
        TransactionHandle,
    )

logger = logging.getLogger(__name__)
_T = TypeVar("_T")
meter = metrics.get_meter(__name__)
tasks_dead_lettered = meter.create_counter("tasks_dead_lettered", unit="1")
stale_cancellations_published = meter.create_counter("stale_cancellations_published", unit="1")
tasks_completed_after_stale = meter.create_counter("tasks_completed_after_stale", unit="1")
frozen_continuations_marked = meter.create_counter("frozen_continuations_marked", unit="1")
unclaimed_tasks_requeued = meter.create_counter("unclaimed_tasks_requeued", unit="1")
saga_writes_redone = meter.create_counter("saga_writes_redone", unit="1")
stored_cancels_found = meter.create_counter("stored_cancels_found", unit="1")
config_refreshes = meter.create_counter("config_refreshes", unit="1")

# How often a process re-checks the shared config version before trusting its cached
# queue config. Every process that reads queue config polls on this interval, so a
# capacity or rate-limit change made through one Manager reaches the others without a
# restart.
CONFIG_POLL_INTERVAL = float(os.environ.get("CONFIG_POLL_INTERVAL", "5.0"))


# Statuses a cancel handles itself, with no worker to signal.
# Stored statuses a cancel stops before any worker runs the task. A stored UNSUBMITTED task
# is not one: it is a fan-out's collector saved at dispatch, not queued, which the
# spawn-time cancel records CANCELLED if it comes due while its run is cancelling.
_UNSTARTED_STATUSES = frozenset({TaskStatus.SCHEDULED, TaskStatus.SUBMITTED})

# Rounds ``_cancel_unstarted`` re-reads a task whose status moved on under it.
_CANCEL_ATTEMPTS = 4


class _UnitOfWork:
    """
    The writes that accompany one change to task state: the one place each is routed.

    The task state's own writes (records, run membership and outcomes, scopes) are always
    staged into its transaction. A write to another store -- the queue, scheduler, DLQ,
    cron scheduler -- is staged there too when that store shares the task state's
    datastore connection (the ``_atomic_*`` attributes and ``_queue_shared``, decided by
    ``backend_key``), and otherwise runs after the commit, in the order added. Either way
    it happens only if the transaction commits (for ``transition``, only if the
    compare-and-set applied). That order is the one every write path relies on: the task
    record first, then the stores that point at it, so a crash in between leaves a record
    a resume or the Cleaner can act on.
    """

    def __init__(self, sm: StateManager) -> None:
        self._sm = sm
        self._staged: list[Callable[[TransactionHandle], None]] = []
        self._after: list[Callable[[], Awaitable[None]]] = []

    def _add(
        self,
        stage: Callable[[TransactionHandle], None] | None,
        after: Callable[[], Awaitable[None]],
        recorded: PendingSagaWrite | None = None,
    ) -> _UnitOfWork:
        """
        Stage *stage*, or run *after* once the transaction commits.

        A *recorded* write is one whose loss would strand its task (``SagaWrite``): when
        it runs after the commit, its record is staged into the transaction, and cleared
        once it ran. A crash or store error in between leaves the record, and the
        Cleaner redoes the write (``clean(saga_write_age=...)``).
        """
        if stage is not None:
            self._staged.append(stage)
            return self
        if recorded is None:
            self._after.append(after)
            return self
        state = self._sm._atomic_state
        self._staged.append(lambda pipe: state.stage_record_saga_write(pipe, recorded))

        async def _run_and_clear() -> None:
            await after()
            await self._sm._clear_saga_write(recorded)

        self._after.append(_run_and_clear)
        return self

    def dlq_add(self, task: Task, now: dt.datetime) -> _UnitOfWork:
        dlq = self._sm._atomic_dlq
        return self._add(
            (lambda pipe: dlq.stage_add(pipe, task, now)) if dlq is not None else None,
            lambda: self._sm.dead_queue.add_to_dlq(task, now),
            PendingSagaWrite.new(SagaWrite.DLQ_ADD, task.id, now),
        )

    def dlq_remove(self, task: Task) -> _UnitOfWork:
        dlq = self._sm._atomic_dlq
        return self._add(
            (lambda pipe: dlq.stage_remove(pipe, task.id, task.queue, task.name))
            if dlq is not None
            else None,
            lambda: self._sm.dead_queue.remove_from_dlq(task.id, task.queue, task.name),
        )

    def scheduler_add(self, task: Task, run_at: dt.datetime) -> _UnitOfWork:
        scheduler = self._sm._atomic_scheduler
        return self._add(
            (lambda pipe: scheduler.stage_add(pipe, task, run_at)) if scheduler is not None else None,
            lambda: self._sm.task_scheduler.add(task, run_at),
            PendingSagaWrite.new(SagaWrite.SCHEDULER_ADD, task.id, run_at),
        )

    def scheduler_remove(self, task: Task) -> _UnitOfWork:
        scheduler = self._sm._atomic_scheduler
        return self._add(
            (lambda pipe: scheduler.stage_remove(pipe, task.id, task.queue))
            if scheduler is not None
            else None,
            lambda: self._sm.task_scheduler.remove(task.id, task.queue),
        )

    def state(self, op: Callable[[TransactionHandle], None]) -> _UnitOfWork:
        """Stage a task-state write: always in the transaction."""
        self._staged.append(op)
        return self

    def save_record(self, task: Task) -> _UnitOfWork:
        state = self._sm._atomic_state
        return self.state(lambda pipe: state.stage_save(pipe, task))

    def submit(self, task: Task) -> _UnitOfWork:
        """
        Submit the task (already set ``SUBMITTED``): its record, run membership and queue entry.

        With a separate queue the record and its run membership are committed first,
        ``SUBMITTED`` in no queue, and the entry follows: a crash in between is a task the
        Cleaner's unclaimed-task check puts back. Membership is never left to follow the
        commit: a DAG cancel marks the run, then lists its tasks, and must find every task
        whose record committed before the mark.
        """
        state = self._sm._atomic_state
        if self._sm._queue_shared:
            return self.state(lambda pipe: state.stage_submit_task(pipe, task))
        self.save_record(task)
        self.state(lambda pipe: state.stage_register_dag_run(pipe, task))
        self._after.append(lambda: self._sm.task_submit.enqueue(task))
        return self

    def remove_from_queue(self, task: Task) -> _UnitOfWork:
        """
        Take the task's queue entry away, if the queue shares the transaction.

        Otherwise it is left: a queue entry left behind is harmless, because the worker
        that pops it fails its claim, a compare-and-set from ``SUBMITTED``, and drops it.
        """
        state = self._sm._atomic_state
        if self._sm._queue_shared:
            self.state(lambda pipe: state.stage_remove_from_queue(pipe, task))
        return self

    def heartbeat(self, task: Task) -> _UnitOfWork:
        """Create the task's heartbeat lease (``task.heartbeat_at``): the claim's."""
        state = self._sm._atomic_state
        return self.state(lambda pipe: state.stage_set_heartbeat(pipe, task))

    def remove_heartbeat(self, task: Task) -> _UnitOfWork:
        state = self._sm._atomic_state
        return self.state(lambda pipe: state.stage_remove_heartbeat(pipe, task))

    def requeue(self, task: Task, *, reopen_scope: bool = False) -> _UnitOfWork:
        """
        Put the task (already set ``SUBMITTED``) back on its queue, forgetting its run outcome.

        *reopen_scope* also clears the task's registrant mark in its fan-out arm scope. The
        reopen, the record and the outcome forget are one transaction; a separate queue's
        entry follows the commit, so no worker can pop the task before its reopen landed.
        """
        state = self._sm._atomic_state
        dag_run_id, scope_id = task.dag_run_id, task.scope_id
        if reopen_scope and dag_run_id is not None and scope_id is not None:
            self.state(lambda pipe: state.stage_reopen_scope_task(pipe, dag_run_id, scope_id, task.id))
        if self._sm._queue_shared:
            return self.state(lambda pipe: state.stage_requeue(pipe, task))
        self.save_record(task)
        if dag_run_id is not None:
            self.state(lambda pipe: state.stage_forget_dag_run_task_outcomes(pipe, dag_run_id, [task.id]))
        self._after.append(lambda: self._sm.task_submit.enqueue(task))
        return self

    def cron_dispatched(
        self, cron_id: ULID, next_run_at: dt.datetime, active_task_id: ULID | None
    ) -> _UnitOfWork:
        """
        Reschedule a cron entry and, for SKIP_IF_RUNNING (*active_task_id* set), mark its new run active.

        After the commit (a cron scheduler on another datastore), the two still commit
        together when that scheduler has transactions of its own.
        """
        from jobbers.protocols import AtomicCronDAGSchedulerProtocol

        cron = self._sm._atomic_cron
        scheduler = self._sm.cron_dag_scheduler

        def stage(pipe: TransactionHandle, target: AtomicCronDAGSchedulerProtocol) -> None:
            target.stage_reschedule(pipe, cron_id, next_run_at)
            if active_task_id is not None:
                target.stage_set_active_run(pipe, cron_id, active_task_id, nx=False)

        async def after() -> None:
            if isinstance(scheduler, AtomicCronDAGSchedulerProtocol):
                pipe = scheduler.pipeline(transaction=True)
                stage(pipe, scheduler)
                await pipe.execute()
                return
            await scheduler.reschedule(cron_id, next_run_at)
            if active_task_id is not None:
                await scheduler.set_active_run(cron_id, active_task_id, nx=False)

        return self._add((lambda pipe: stage(pipe, cron)) if cron is not None else None, after)

    def cron_clear_active_run(self, cron_id: ULID) -> _UnitOfWork:
        cron = self._sm._atomic_cron
        return self._add(
            (lambda pipe: cron.stage_clear_active_run(pipe, cron_id)) if cron is not None else None,
            lambda: self._sm.cron_dag_scheduler.clear_active_run(cron_id),
        )

    def stage(self, pipe: TransactionHandle) -> None:
        for op in self._staged:
            op(pipe)

    async def run_after(self) -> None:
        for op in self._after:
            await op()

    async def commit(self) -> None:
        """Commit the staged writes in one transaction, then run the rest (no status guard)."""
        pipe = self._sm._atomic_state.pipeline(transaction=True)
        self.stage(pipe)
        await pipe.execute()
        await self.run_after()


def _run_outcome(task: Task) -> DagRunOutcome:
    """Return the outcome a terminal DAG task counts as in its run: failed for a stuck status."""
    return "failed" if task.status in TaskStatus.stuck_statuses() else "completed"


def _same_submission(read: Task) -> Callable[[Task], bool]:
    """Guard a write on the stored task still carrying the ``submitted_at`` of *read*."""
    seen = read.submitted_at

    def _check(stored: Task) -> bool:
        return stored.submitted_at == seen

    return _check


# A write that takes a DAG task from one of these statuses into a queue or the scheduler
# puts work back into its run: a retry, a shutdown RESUBMIT, scheduler dispatch, the
# Cleaner's put-back of an unclaimed task. ``transition`` guards each on the run's cancel
# flag. (A resume or DLQ retry starts from a stuck status, and lifts the cancel first.)
_LIVE_STATUSES = frozenset({TaskStatus.STARTED, TaskStatus.SCHEDULED, TaskStatus.SUBMITTED})
_PUT_BACK_STATUSES = frozenset({TaskStatus.SUBMITTED, TaskStatus.SCHEDULED})


def _cancel_at_spawn(task: Task) -> None:
    """
    Mark a task CANCELLED as it is spawned, because its DAG run is being cancelled.

    It is recorded exactly as a cancel of a queued task would leave it: stuck, pending in
    its run (and its arm), so a resume puts it on its queue. It gets the submission time
    it would have had, which a requeue needs.
    """
    if task.submitted_at is None:
        task.submitted_at = dt.datetime.now(dt.UTC)
    task.errors.append("not started: its DAG run was being cancelled when it was spawned")
    task.set_status(TaskStatus.CANCELLED)


def _is_rate_limited(queue_config: QueueConfig | None) -> bool:
    """Whether a first submit to this queue (if it exists) goes through its rate limiter."""
    return queue_config is not None and queue_config.is_rate_limited()


def _dag_run_uses_fan_in(tasks: list[Task]) -> bool:
    """
    Whether a DAG run has fan-in or scope tracking that should already exist.

    Used by StateManager.can_resume_dag_run to decide whether missing tracking is
    actually a problem. EXISTS cannot tell "expired" from "never created", so the
    question is asked of the tasks instead, and only of evidence that tracking *was*
    created:

    - a ``FanInCallback`` -- an explicit join, whose set ``submit_dag`` (or the dispatch
      or routing that reached it) initialised;
    - a ``scope_id`` -- a task inside a fan-out arm, which exists only once its fan-out
      dispatched and recorded its scopes.

    A ``DynamicFanOutCallback`` on its own is deliberately not evidence. A dispatcher that
    is still stuck, or a per-item fan-out abandoned for a router placeholder, never
    dispatched, so it recorded nothing and the run is safely resumable: the re-driven
    fan-out creates its tracking then.
    """
    for t in tasks:
        if t.scope_id is not None:
            return True
        if any(isinstance(cb, FanInCallback) for cb in t.dag_callbacks):
            return True
    return False


class CancelReason(StrEnum):
    """Why a _CancelHandle's event was set: a user-initiated cancel, or the Cleaner marking the task STALLED."""

    USER = "user"
    STALE = "stale"


@dataclass
class _CancelHandle:
    """Per-in-flight-task cancel wait state, registered for the duration of TaskProcessor.run()."""

    event: asyncio.Event
    dag_run_id: ULID | None
    reason: CancelReason = CancelReason.USER
    # Set once the task's function is done (or, for a continuation redo, from the start):
    # from then on a user or DAG cancel is ignored, so post-processing always runs in
    # full. A STALE cancel (the Cleaner marked the task STALLED) still gets through.
    shielded: bool = False


class TaskException(Exception):
    "Top-level exception for stuff gone wrong."

    pass


class UserCancellationError(Exception):
    """Exception raised when a task is cancelled by user request."""

    pass


class StaleTaskCancelledError(Exception):
    """Raised when a worker is told to abort a task the Cleaner already marked STALLED."""

    pass


class TaskRateLimitedError(TaskException):
    """Raised by submit_task() when the queue's rate limiter rejects the submission."""

    pass


class RateLimitedMultiRootDAGError(TaskException):
    """
    Raised by submit_dag() for a DAG with several roots when any root's queue is rate-limited.

    The roots are submitted one at a time, so a rate limit could accept some and reject
    the rest: the accepted roots would run, and a join waiting on a rejected one would
    never fire. A DAG on a rate-limited queue needs a single root.
    """


class UnknownQueueError(TaskException):
    """
    Raised when a DAG names a queue that does not exist.

    Checked over the whole DAG, router candidates and fan-out arms included, before
    anything is written (``StateManager.check_dag_queues``). A task submitted to a
    missing queue would wait there forever: no role can poll a queue that does not
    exist, so nothing ever takes it.
    """


class StateManager:
    """Coordinator for managing task state across the job store."""

    def __init__(
        self,
        routing_backend: RoutingBackendProtocol,
        task_state: TaskStateProtocol,
        task_submit: TaskSubmitProtocol,
        *,
        dead_queue: DeadQueueProtocol,
        task_scheduler: TaskSchedulerProtocol,
        cron_dag_scheduler: CronDAGSchedulerProtocol,
        cancellation_bus: CancellationBusProtocol,
        routing_notifications: RoutingNotificationProtocol,
        force_saga: bool = False,
    ) -> None:
        self.routing: RoutingBackendProtocol = routing_backend
        self.cancellation_bus: CancellationBusProtocol = cancellation_bus
        self.routing_notifications: RoutingNotificationProtocol = routing_notifications
        self.task_state: TaskStateProtocol = task_state
        self.task_submit: TaskSubmitProtocol = task_submit
        self._queue_config_cache: dict[str, QueueConfig | None] = {}
        # Shared-config staleness tracking for refresh_config_if_stale(). _config_version is
        # the version these caches were populated against; _config_checked_at is a monotonic
        # clock reading of the last check, used to throttle the poll.
        self._config_version: ULID | None = None
        # Runs whose tracking version has been checked. A run's version never changes once
        # written, so one check per run per process is enough; bounded so a long-lived
        # worker does not grow it without limit.
        self._config_checked_at: float | None = None
        self.submission_limiter = SubmissionRateLimiter(self.get_queue_config)
        self.current_tasks_by_queue: dict[str, set[ULID]] = defaultdict(set)
        self._cancel_events: dict[ULID, _CancelHandle] = {}
        self.dead_queue: DeadQueueProtocol = dead_queue
        self.task_scheduler = task_scheduler
        self.cron_dag_scheduler = cron_dag_scheduler

        # The task state's own tables (records, run membership and outcomes, scopes,
        # fan-in) are always written in its own transaction, so it must support one.
        # Every other store -- queue, scheduler, DLQ, cron -- joins that transaction only
        # if it supports staging (its Atomic sub-protocol; the queue's writes are staged by
        # the task state itself) AND shares the task state's datastore connection (equal
        # backend_key): a Redis MULTI covers only the server its client talks to, and a
        # Redis pipeline and a SQL transaction cannot hold each other's writes at all.
        # Otherwise that store is written after the commit (saga coordination), as every
        # store is when force_saga=True.
        from jobbers.protocols import (  # local import avoids circular at module level
            AtomicCronDAGSchedulerProtocol,
            AtomicDagRunProtocol,
            AtomicDeadQueueProtocol,
            AtomicTaskSchedulerProtocol,
            AtomicTaskStateProtocol,
        )

        if not isinstance(task_state, AtomicTaskStateProtocol) or not isinstance(
            task_state, AtomicDagRunProtocol
        ):
            raise TypeError(
                f"{type(task_state).__name__} must implement AtomicTaskStateProtocol and "
                "AtomicDagRunProtocol: a task state's own writes are always one transaction"
            )
        self._atomic_state: AtomicTaskStateProtocol = task_state
        self._atomic_dag_run: AtomicDagRunProtocol = task_state
        state_key = None if force_saga else task_state.backend_key
        # Whether queue entries are staged into the task state's transaction.
        self._queue_shared: bool = state_key is not None and task_submit.backend_key == state_key
        self._atomic_scheduler: AtomicTaskSchedulerProtocol | None = (
            self.task_scheduler
            if isinstance(self.task_scheduler, AtomicTaskSchedulerProtocol)
            and state_key is not None
            and self.task_scheduler.backend_key == state_key
            else None
        )
        self._atomic_dlq: AtomicDeadQueueProtocol | None = (
            self.dead_queue
            if isinstance(self.dead_queue, AtomicDeadQueueProtocol)
            and state_key is not None
            and self.dead_queue.backend_key == state_key
            else None
        )
        self._atomic_cron: AtomicCronDAGSchedulerProtocol | None = (
            cron_dag_scheduler
            if isinstance(cron_dag_scheduler, AtomicCronDAGSchedulerProtocol)
            and state_key is not None
            and cron_dag_scheduler.backend_key == state_key
            else None
        )

    @property
    def active_tasks_per_queue(self) -> dict[str, int]:
        return {q: len(ids) for q, ids in self.current_tasks_by_queue.items()}

    @contextmanager
    def task_in_registry(self, task: Task) -> Iterator[None]:
        """Context manager to add a task to the registry."""
        self.current_tasks_by_queue[task.queue].add(task.id)
        try:
            yield
        finally:
            self.current_tasks_by_queue[task.queue].remove(task.id)

    @contextmanager
    def cancel_event(self, task_id: ULID, dag_run_id: ULID | None = None) -> Iterator[None]:
        self._cancel_events[task_id] = _CancelHandle(asyncio.Event(), dag_run_id)
        try:
            yield
        finally:
            self._cancel_events.pop(task_id, None)

    def signal_cancel(self, task_id: ULID, reason: CancelReason = CancelReason.USER) -> bool:
        handle = self._cancel_events.get(task_id)
        if handle is None or (handle.shielded and reason == CancelReason.USER):
            return False
        handle.reason = reason
        handle.event.set()
        return True

    def signal_cancel_dag(self, dag_run_id: ULID) -> int:
        """Fire the cancel event for every in-flight, unshielded task on this worker in dag_run_id."""
        n = 0
        for handle in self._cancel_events.values():
            if handle.dag_run_id == dag_run_id and not handle.shielded:
                handle.event.set()
                n += 1
        return n

    def shield_from_user_cancel(self, task_id: ULID) -> None:
        """
        Stop a user or DAG cancel from interrupting this task: its function is done.

        Called by the worker the moment a task's function returns or raises, and at the
        start of a continuation redo. What follows is the framework's own work (writing
        the outcome, post-processing), and a cancel that arrives during it does not
        rewrite the outcome: a task that completed stays COMPLETED and runs its
        post-processing in full, and a cancelling run cancels what it spawns instead.
        """
        handle = self._cancel_events.get(task_id)
        if handle is not None:
            handle.shielded = True

    def cancel_reason(self, task_id: ULID) -> CancelReason | None:
        """Return the reason the last-fired cancel signal was raised for this task, if any."""
        handle = self._cancel_events.get(task_id)
        return handle.reason if handle is not None else None

    async def _mark_task_stale(self, task: Task, needs_dlq: bool, now: dt.datetime) -> bool:
        """
        CAS-guard the Cleaner's STALLED write against the task's currently stored status.

        ``task`` is a snapshot captured earlier in clean()'s stale scan -- a live worker
        may have legitimately completed/failed/cancelled it in the meantime via its own
        CAS-guarded write. Only applies the write (and only adds a DLQ entry) if the
        *stored* status is still STARTED; otherwise the worker's outcome wins and this
        is a no-op. Returns whether the write was applied.

        It is also guarded on the stored heartbeat still being the one the Cleaner judged
        stale (``task.heartbeat_at``): a worker that heartbeats between the read and this
        write is alive, and keeps its task.
        """
        judged = task.heartbeat_at

        def _same_heartbeat(stored: Task) -> bool:
            return stored.heartbeat_at == judged

        uow = self._unit_of_work()
        if needs_dlq:
            uow.dlq_add(task, now)
        return await self.transition(
            task, expected=TaskStatus.STARTED, uow=uow, require=_same_heartbeat, with_heartbeat=True
        )

    def _unit_of_work(self) -> _UnitOfWork:
        """Start collecting the writes that accompany one status change (see ``transition``)."""
        return _UnitOfWork(self)

    async def transition(
        self,
        task: Task,
        *,
        expected: TaskStatus,
        uow: _UnitOfWork | None = None,
        require: Callable[[Task], bool] | None = None,
        with_heartbeat: bool = False,
    ) -> bool:
        """
        Save *task* in its new status if its stored status is still *expected*: the one way to change a status.

        A compare-and-set, so of two writers racing on one task exactly one applies and the
        other learns it lost. The pair ``expected -> task.status`` must be listed in
        ``ALLOWED_TRANSITIONS``. The run outcome follows from the new status: a terminal
        DAG task's outcome is recorded in the same transaction, and a write that loses
        records nothing, so a task the Cleaner marked STALLED is never counted again by its
        worker's late outcome. *uow* carries the writes to other stores that go with the change (see
        ``_UnitOfWork``); they happen only if the write applies. *require*, if given, must
        also accept the stored task; *with_heartbeat* gives it the stored heartbeat (see
        ``AtomicTaskStateProtocol.atomic_save_if_status``). Returns whether the write applied.

        Leaving ``STARTED`` ends the attempt's heartbeat lease in the same transaction,
        whoever writes it (the worker's outcome, a retry, a cancel or shutdown, the
        Cleaner's stall): a worker killed after such a write committed must not leave a
        finished task holding a heartbeat, which nothing would then remove, and which
        would list it as running.

        **No work goes back into a cancelling run.** A write that puts a DAG task from a
        live status back in its queue or the scheduler (a retry, a shutdown ``RESUBMIT``,
        scheduler dispatch, the Cleaner's put-back) is refused if the run is marked
        cancelling, read under the same guard as the compare-and-set, and the task is
        recorded ``CANCELLED`` instead (``*task*`` is updated to match; True is returned,
        since a write applied). A DAG cancel marks the run, then cancels what it lists;
        a task it listed as running was left to the broadcast, which skips a task whose
        function has returned or raised, so without this a retry landing after the
        listing ran the task again in the cancelled run.
        """
        if task.status not in ALLOWED_TRANSITIONS.get(expected, frozenset()):
            raise ValueError(f"task {task.id}: {expected} -> {task.status} is not an allowed transition")
        if uow is None:
            uow = self._unit_of_work()
        if expected == TaskStatus.STARTED and task.status != TaskStatus.STARTED:
            uow.remove_heartbeat(task)
        guard_run = (
            task.dag_run_id
            if task.dag_run_id is not None
            and task.status in _PUT_BACK_STATUSES
            and expected in _LIVE_STATUSES
            else None
        )

        def _stage(pipe: TransactionHandle) -> None:
            uow.stage(pipe)
            self._stage_outcome(pipe, task)

        applied = await self._atomic_state.atomic_save_if_status(
            task,
            expected,
            _stage,
            require=require,
            with_heartbeat=with_heartbeat,
            unless_cancelling=guard_run,
        )
        if applied:
            await uow.run_after()
            return True
        if guard_run is not None and await self.is_dag_run_cancelling(guard_run):
            return await self._cancel_instead_of_put_back(task, expected=expected, require=require)
        return False

    async def _cancel_instead_of_put_back(
        self, task: Task, *, expected: TaskStatus, require: Callable[[Task], bool] | None
    ) -> bool:
        """Record a task ``CANCELLED`` that a write would have put back into its cancelling run (see ``transition``)."""
        was = task.status
        task.errors.append(
            f"not {'scheduled' if was == TaskStatus.SCHEDULED else 'queued'}: its DAG run is being cancelled"
        )
        task.set_status(TaskStatus.CANCELLED)
        uow = self._unit_of_work()
        if expected == TaskStatus.SCHEDULED:
            uow.scheduler_remove(task)
        elif expected == TaskStatus.SUBMITTED:
            uow.remove_from_queue(task)
        applied = await self.transition(task, expected=expected, uow=uow, require=require)
        if applied:
            logger.info("Task %s cancelled instead of %s: its DAG run is being cancelled.", task.id, was)
        return applied

    async def create_task(self, task: Task, *, uow: _UnitOfWork | None = None) -> bool:
        """
        Save a brand-new task, compare-and-set on its absence: creating a task never overwrites one.

        The first write of a task, the one status write ``transition`` cannot make (there is
        no stored status to compare). *uow* carries the writes that go with it, applied
        only if the create applies. Returns False, having written nothing, if a task with
        its id already exists. Submitting goes through the submit adapters instead, whose
        scripts make the same check (``TaskAlreadyExistsError``).
        """
        if uow is None:
            uow = self._unit_of_work()

        def _stage(pipe: TransactionHandle) -> None:
            uow.stage(pipe)
            self._stage_outcome(pipe, task)

        applied = await self._atomic_state.atomic_save_if_status(task, None, _stage)
        if applied:
            await uow.run_after()
        return applied

    def _stage_outcome(self, pipe: TransactionHandle, task: Task) -> None:
        """Stage *task*'s run outcome onto *pipe* if it is a DAG task in a terminal status."""
        if task.dag_run_id is not None and task.status in TaskStatus.terminal_statuses():
            self._atomic_dag_run.stage_record_dag_run_task_terminal(
                pipe, task.dag_run_id, task.id, _run_outcome(task)
            )

    async def clean(
        self,
        rate_limit_age: dt.timedelta | None = None,
        stale_time: dt.timedelta | None = None,
        dlq_age: dt.timedelta | None = None,
        completed_task_age: dt.timedelta | None = None,
        recover_orphaned_scheduled: bool = False,
        drop_stale_indexes: bool = False,
        clean_orphaned_dlq: bool = False,
        sweep_in_progress_dag_runs: bool = False,
        cancel_queued_tasks: bool = False,
        clear_scheduled_and_dlq: bool = False,
        report_stranded_scheduled: bool = False,
        frozen_continuation_age: dt.timedelta | None = None,
        unclaimed_task_age: dt.timedelta | None = None,
        saga_write_age: dt.timedelta | None = None,
    ) -> None:
        """
        Clean up the state manager.

        ``saga_write_age`` redoes every scheduler or DLQ add recorded more than that long
        ago that never finished (``_redo_saga_writes``): with a store on another datastore
        than the task state, its write follows the commit, and a crash in between would
        leave a task ``SCHEDULED`` that is never dispatched, or failed and out of the DLQ.

        ``unclaimed_task_age`` puts back in its queue every task stored SUBMITTED, submitted
        more than that long ago, that is in no queue (``_requeue_unclaimed_tasks``): a
        worker popped it and died before claiming it.

        ``frozen_continuation_age`` marks CONTINUATION_FAILED every DAG task whose function
        completed more than that long ago but whose post-processing never finished
        (``_mark_frozen_continuations``): the stall check's counterpart for the part of a
        task's lifetime after its function returns.

        ``sweep_in_progress_dag_runs`` lets ``completed_task_age`` also delete DAG runs
        that still have a task in flight. Meant for developer environments: a swept run's
        remaining joins and collectors never fire.

        ``cancel_queued_tasks`` empties every queue through ``cancel_queued_tasks``, for
        developer environments. It runs before the other operations, so a later
        ``completed_task_age`` sweep in the same call sees the cancellations.
        ``clear_scheduled_and_dlq`` does the same for scheduled tasks, through
        ``clear_scheduled_and_dlq``, and also empties the dead letter queue.

        ``report_stranded_scheduled`` changes nothing: it logs a warning for every queue
        that holds scheduled tasks but no longer exists (``stranded_scheduled_queues``).
        """
        now = dt.datetime.now(dt.UTC)
        queues = set(await self.get_all_queues())

        if report_stranded_scheduled:
            for stranded in sorted(await self.stranded_scheduled_queues()):
                logger.warning(
                    "Queue %r was deleted but still holds scheduled tasks, which will never be "
                    "dispatched; recreate the queue and add it to a role to release them.",
                    stranded,
                )
        if cancel_queued_tasks:
            await self.cancel_queued_tasks(queues)
        if clear_scheduled_and_dlq:
            await self.clear_scheduled_and_dlq(queues, now)

        clean_ops: list[Coroutine[Any, Any, object]] = []

        if drop_stale_indexes:
            clean_ops.append(self._drop_stale_indexes())
        if clean_orphaned_dlq:
            clean_ops.append(self._clean_orphaned_dlq())
        if rate_limit_age:
            clean_ops.append(self.task_submit.clean_rate_limiter(queues, now, rate_limit_age))

        if dlq_age:
            clean_ops.append(self.dead_queue.clean(now - dlq_age))

        if completed_task_age:
            clean_ops.append(self.task_state.clean_terminal_tasks(now, completed_task_age))
            clean_ops.append(self._clean_dag_runs(now, completed_task_age, sweep_in_progress_dag_runs))

        if recover_orphaned_scheduled:
            clean_ops.append(self.task_scheduler.recover_orphans(now))

        if frozen_continuation_age:
            clean_ops.append(self._mark_frozen_continuations(now - frozen_continuation_age))

        if unclaimed_task_age:
            clean_ops.append(self._requeue_unclaimed_tasks(queues, now - unclaimed_task_age))

        if saga_write_age:
            clean_ops.append(self._redo_saga_writes(now - saga_write_age))

        if stale_time:
            clean_ops.append(self._mark_stalled_tasks(queues, stale_time, now))

        await asyncio.gather(*clean_ops)

    # ── Cleaner checks ──────────────────────────────────────────────────────
    # Each finds tasks something should have moved on and nothing will, and moves each
    # with a guarded ``transition``: a live worker whose own write lands first wins, and
    # the check leaves that task alone.

    @staticmethod
    async def _repair_each(found: Iterable[_T], repair: Callable[[_T], Awaitable[_T | None]]) -> list[_T]:
        """
        Apply *repair* to each item a Cleaner check found, concurrently; return the ones written.

        *repair* makes the guarded write for one stored task (or recorded write) and returns
        it as written, or None if its guard lost (something else moved the task on first,
        and that stands).
        """
        written = await asyncio.gather(*(repair(t) for t in found))
        return [t for t in written if t is not None]

    async def _mark_stalled_tasks(self, queues: set[str], stale_time: dt.timedelta, now: dt.datetime) -> int:
        """
        Mark STALLED each running task whose heartbeat is older than its interval; return how many.

        The heartbeat interval and DLQ policy are read off the task itself, copied there
        from its TaskConfig by Task.attach_config: the Cleaner never imports the task
        module. A stalled task never closes out of its DAG run, so the run stays open and
        resumable. Each worker still running a task marked here is told to abort it.
        """
        found = [
            task
            async for task in self.task_state.get_stale_tasks(queues, stale_time)
            if task.status == TaskStatus.STARTED
            and task.max_heartbeat_interval is not None
            and task.heartbeat_at is not None
            and now - task.heartbeat_at > task.max_heartbeat_interval
        ]

        async def _stall(stored: Task) -> Task | None:
            task = stored.model_copy(deep=True)
            task.set_status(TaskStatus.STALLED)
            needs_dlq = task.dead_letter_policy == DeadLetterPolicy.SAVE
            if not await self._mark_task_stale(task, needs_dlq, now):
                logger.info("Task %s resolved before the Cleaner could mark it stale; skipping.", task.id)
                return None
            tags: dict[str, str | int] = {"queue": task.queue, "task": task.name, "version": task.version}
            if needs_dlq:
                logger.info("Task %s sent to dead letter queue.", task.id)
                tasks_dead_lettered.add(1, tags)
            await self.cancellation_bus.publish_stale_cancellation(task.id)
            stale_cancellations_published.add(1, tags)
            return task

        return len(await self._repair_each(found, _stall))

    async def _clean_dag_runs(
        self, now: dt.datetime, max_age: dt.timedelta, include_in_progress: bool
    ) -> None:
        """
        Age out DAG runs, then drop the scheduler entries of any scheduled task deleted with one.

        Only the developer sweep (``include_in_progress``) deletes a run with a scheduled
        task in it. Its scheduler entry is in another store, so it is removed after the
        run's transaction: left behind, it would be listed by ``/scheduled-tasks`` and
        found due by the Scheduler with no task record behind it.
        """
        scheduled = await self.task_state.clean_dag_runs(
            now, max_age, include_in_progress=include_in_progress
        )
        for task_id, queue in scheduled:
            await self.task_scheduler.remove(task_id, queue)

    async def _requeue_unclaimed_tasks(self, queues: set[str], submitted_before: dt.datetime) -> int:
        """
        Put back in its queue each task a worker popped but never claimed; return how many.

        A pop takes the task off its queue, and the claim (``claim_task``) is a later write,
        so a worker killed in between leaves the task stored SUBMITTED in no queue, with no
        heartbeat: no worker pops it, the stall check never sees it, a resume does not see
        it (it is not stuck), and in a DAG run it keeps the run in progress forever.

        The put-back is a compare-and-set on the stored task being SUBMITTED *with the
        submitted_at the Cleaner read*, and it writes a new submitted_at. A worker that
        popped the task just before this scan and claims it now races the put-back on the
        same record: its claim is guarded on the submitted_at it popped (``claim_task``),
        so whichever saves first wins and the other finds it moved on. The task runs once.
        A put-back that wins over a live worker only sends the task to the back of its
        queue.
        """

        async def _put_back(stored: Task) -> Task | None:
            task = stored.model_copy(deep=True)
            task.set_status(TaskStatus.SUBMITTED)  # a new submitted_at: the claim guard's token
            # No heartbeat to clean up: the claim creates the lease in its own transaction,
            # so a task whose claim never committed holds none.
            applied = await self.transition(
                task,
                expected=TaskStatus.SUBMITTED,
                uow=self._unit_of_work().requeue(task),
                require=_same_submission(stored),
            )
            if not applied or task.status != TaskStatus.SUBMITTED:
                return None  # lost to a claim, or cancelled instead: its DAG run is being cancelled
            unclaimed_tasks_requeued.add(1, {"queue": task.queue, "task": task.name})
            logger.warning(
                "Task %s was stored SUBMITTED in no queue (popped by a worker that died "
                "before claiming it); put back in queue %s.",
                task.id,
                task.queue,
            )
            return task

        found = await self.task_state.get_unqueued_submitted_tasks(queues, submitted_before)
        return len(await self._repair_each(found, _put_back))

    async def _mark_frozen_continuations(self, completed_before: dt.datetime) -> int:
        """
        Mark CONTINUATION_FAILED each DAG task whose post-processing never finished.

        A worker saves a DAG task COMPLETED with ``continuation_pending`` set, runs its
        post-processing (successors, routers, fan-outs, joins, the scope close), then
        closes it out of its run, clearing the flag in the same transaction. A task
        still flagged long after it completed lost its worker in between: SIGKILL, an
        out-of-memory kill, a lost machine, or a SIGTERM the worker could not finish
        through. Nothing else would ever notice -- the task is not stuck, so the run
        reports ``running`` and cannot be resumed, its successors never run, and the
        sweep deletes the run once it is old, since a COMPLETED task is not in flight.

        Marked CONTINUATION_FAILED, it is stuck like any failure: the run shows it, it
        goes to the DLQ per its stored policy, and a resume redoes only the
        post-processing, which is safe to redo. The write is guarded on the stored task
        still being COMPLETED with the flag set, so a worker that was only slow and
        closed the task in the meantime wins; one still running when this lands finds
        its own close refused (``finalize_dag_run_task``) and leaves the task to a resume.
        """

        async def _mark(stored: Task) -> Task | None:
            task = stored.model_copy(deep=True)
            completed = stored.completed_at.isoformat() if stored.completed_at else "an unknown time"
            task.errors.append(
                f"post_process did not finish: the task completed at {completed} but was never "
                "closed out of its run (its worker was likely killed); marked by the Cleaner"
            )
            task.set_status(TaskStatus.CONTINUATION_FAILED)
            applied = await self._save_failure(
                task,
                TaskStatus.COMPLETED,
                needs_dlq=task.dead_letter_policy == DeadLetterPolicy.SAVE,
                require=lambda current: current.continuation_pending,
                report_lost=False,
            )
            if not applied:
                return None
            logger.warning(
                "Task %s completed at %s but its post-processing never finished; marked CONTINUATION_FAILED.",
                task.id,
                completed,
            )
            frozen_continuations_marked.add(1, {"queue": task.queue, "task": task.name})
            return task

        found = await self.task_state.get_frozen_continuations(completed_before)
        return len(await self._repair_each(found, _mark))

    async def _redo_saga_writes(self, recorded_before: dt.datetime) -> int:
        """
        Redo each scheduler or DLQ add recorded before the cutoff and never cleared; return how many.

        Only a store on another datastore than the task state is written after the commit
        (``_UnitOfWork``), and only those writes are recorded. Each is redone from the
        stored task, and only while the task is still where the write left it: a scheduler
        add while it is ``SCHEDULED``, a DLQ add while it is stuck. Both adds overwrite, so
        redoing one that did run (its clear was lost) changes nothing. A redo racing the
        task moving on is harmless too: a scheduler entry for a task no longer
        ``SCHEDULED`` loses its dispatch's compare-and-set and is dropped, and a DLQ entry
        for one no longer stuck is removed by a DLQ resubmit. A later write of the same
        kind for the task replaces the record, so the one read here is always its latest.
        """

        async def _redo(write: PendingSagaWrite) -> PendingSagaWrite | None:
            stored = await self.task_state.get_task(write.task_id)
            redone = False
            if stored is None:
                pass  # deleted since: nothing to point at
            elif write.kind == SagaWrite.SCHEDULER_ADD and stored.status == TaskStatus.SCHEDULED:
                await self.task_scheduler.add(stored, write.at)
                redone = True
            elif write.kind == SagaWrite.DLQ_ADD and stored.status in TaskStatus.stuck_statuses():
                await self.dead_queue.add_to_dlq(stored, write.at)
                redone = True
            await self.task_state.clear_saga_write(write)
            if not redone or stored is None:
                return None
            saga_writes_redone.add(1, {"kind": write.kind.value, "queue": stored.queue, "task": stored.name})
            logger.warning(
                "Task %s: its %s never finished after its state change committed; redone.",
                write.task_id,
                write.kind.value,
            )
            return write

        found = [
            w for kind in SagaWrite for w in await self.task_state.get_saga_writes(kind, recorded_before)
        ]
        return len(await self._repair_each(found, _redo))

    async def _clear_saga_write(self, write: PendingSagaWrite) -> None:
        """Clear a saga write's record once it ran; a lost clear only makes the Cleaner redo it."""
        try:
            await self.task_state.clear_saga_write(write)
        except Exception:
            logger.warning(
                "Task %s: could not clear the record of its %s; the Cleaner will redo it.",
                write.task_id,
                write.kind.value,
                exc_info=True,
            )

    async def _drop_stale_indexes(self) -> None:
        """Drop RediSearch indexes from older schema generations across all adapters."""
        dropped = []
        for names in await asyncio.gather(
            self.routing.drop_stale_indexes(),
            self.task_state.drop_stale_indexes(),
            self.dead_queue.drop_stale_indexes(),
        ):
            dropped.extend(names)
        if dropped:
            logger.info("Dropped stale RediSearch indexes: %s", dropped)

    async def _clean_orphaned_dlq(self) -> None:
        """Remove DLQ index entries whose task blob no longer exists (Redis/RedisJSON only)."""
        removed = await self.dead_queue.clean_orphaned_entries()
        if removed:
            logger.info("Removed %d orphaned DLQ entries", removed)

    async def get_next_task(self, queues: Collection[str], pop_timeout: float = 0) -> Task | None:
        """
        Get the next task from the given queues, waiting at most ``pop_timeout`` seconds.

        Within a queue, tasks come out oldest first (by submission time). Across queues,
        the highest ``QueueConfig.priority`` with work goes first, and queues of equal
        priority take turns (``SubmissionRateLimiter.concurrency_limits``). Returns None
        when nothing came in time, or when no queue can be taken from (none held, or every
        one paused or at capacity): then it waits ``pop_timeout`` itself, so the caller can
        simply call again and the pause, membership and capacity are re-read each time.
        """
        ordered = (
            await self.submission_limiter.concurrency_limits(queues, self.current_tasks_by_queue)
            if queues
            else []
        )
        if not ordered:
            # Every queue is paused or at capacity, or the role holds none. A multi-key pop
            # with no keys would be an error on Redis, so wait here instead.
            logger.debug("No queue to take from: %s", sorted(queues) or "the role holds none")
            await asyncio.sleep(pop_timeout)
            return None

        return await self.task_submit.get_next_task(ordered, pop_timeout)

    async def resubmit_dead_tasks(self, tasks: list[Task], reset_retry_count: bool = True) -> list[Task]:
        """
        Re-enqueue DLQ entries, each decided by the task's stored record. Returns the tasks resubmitted.

        - Stored and stuck: requeued compare-and-set from that status, with the DLQ entry
          removed in the same transaction. A DAG task goes through the same path as a
          resume (``_retry_stuck_dag_tasks``), so its run stops counting it as failed.
        - Stored and no longer stuck: a resume or an earlier resubmit already retried it,
          so the entry is stale and is removed.
        - Not stored, standalone task: resubmitted from the DLQ's copy, which is all that
          is left of it, created only if it is still absent (``create_task``), with its
          queue entry and the DLQ removal: of two resubmits racing on one entry, one
          creates it and the other finds it and leaves it, even if a worker has started it.
        - Not stored, DAG task: kept, and not resubmitted. Its run was aged out with its
          tracking, so there is nothing for it to rejoin, and the entry may be the only
          record of the failure.
        """
        stored = await self.task_state.get_tasks_bulk([t.id for t in tasks])
        resubmitted: list[Task] = []
        by_run: dict[ULID, list[Task]] = {}
        orphans: list[Task] = []
        for entry, current in zip(tasks, stored, strict=True):
            if current is None:
                if entry.dag_run_id is None:
                    orphans.append(entry)
                else:
                    logger.warning(
                        "DLQ entry for DAG task %s cannot be resubmitted: its run %s is gone; keeping it.",
                        entry.id,
                        entry.dag_run_id,
                    )
            elif current.status not in TaskStatus.stuck_statuses():
                logger.info("DLQ entry for task %s is stale (no longer stuck); removing it.", entry.id)
                await self.dead_queue.remove_from_dlq(entry.id, entry.queue, entry.name)
            elif current.dag_run_id is not None:
                by_run.setdefault(current.dag_run_id, []).append(current)
            else:
                retry = current.model_copy(deep=True)
                if reset_retry_count:
                    retry.retry_attempt = 0
                retry.errors = []
                retry.set_status(TaskStatus.SUBMITTED)
                uow = self._unit_of_work().requeue(retry).dlq_remove(retry)
                if await self.transition(retry, expected=current.status, uow=uow):
                    resubmitted.append(retry)
        for dag_run_id, run_tasks in by_run.items():
            resubmitted.extend(
                await self._retry_stuck_dag_tasks(
                    dag_run_id,
                    run_tasks,
                    note="resubmitted from the dead letter queue",
                    reset_retry_count=reset_retry_count,
                )
            )
        for entry in orphans:
            # Nothing stored to compare-and-set against, so the create is the guard: it
            # writes only while the record is still absent.
            if reset_retry_count:
                entry.retry_attempt = 0
            entry.errors = []
            entry.set_status(TaskStatus.SUBMITTED)
            if await self.create_task(entry, uow=self._unit_of_work().requeue(entry).dlq_remove(entry)):
                resubmitted.append(entry)
        return resubmitted

    async def fail_task(self, task: Task) -> bool:
        """
        Persist a failed task, its DLQ entry and its run outcome in a single atomic transaction.

        Guarded by a compare-and-set against the stored status: if the Cleaner already
        marked this task STALLED, the write (and the DLQ add and outcome) is dropped rather
        than clobbering that verdict. Returns whether the write applied.
        """
        needs_dlq = bool(task.task_config and task.task_config.dead_letter_policy == DeadLetterPolicy.SAVE)
        return await self._save_failure(task, TaskStatus.STARTED, needs_dlq=needs_dlq)

    async def fail_continuation(self, task: Task, *, expected: TaskStatus) -> bool:
        """
        Persist a CONTINUATION_FAILED task, and its DLQ entry per its stored policy, atomically.

        Guarded against the stored status still being *expected*: COMPLETED, the save
        made just before a first attempt's post-processing, or STARTED during a redo.
        Reads the task's stored ``dead_letter_policy`` rather than its config, because a
        redo runs without the task's code. Returns whether the write applied.
        """
        needs_dlq = task.dead_letter_policy == DeadLetterPolicy.SAVE
        return await self._save_failure(task, expected, needs_dlq=needs_dlq)

    async def _save_failure(
        self,
        task: Task,
        expected: TaskStatus,
        *,
        needs_dlq: bool,
        require: Callable[[Task], bool] | None = None,
        report_lost: bool = True,
    ) -> bool:
        uow = self._unit_of_work()
        if needs_dlq:
            uow.dlq_add(task, dt.datetime.now(dt.UTC))
        applied = await self.transition(task, expected=expected, uow=uow, require=require)
        if not applied:
            if report_lost:
                logger.warning("Task %s failed after being marked stale; discarding this result.", task.id)
                tasks_completed_after_stale.add(1, {"queue": task.queue, "task": task.name})
            return False
        if needs_dlq:
            logger.info("Task %s sent to dead letter queue.", task.id)
            tasks_dead_lettered.add(1, {"queue": task.queue, "task": task.name, "version": task.version})
        return True

    async def schedule_new_task(self, task: Task, run_at: dt.datetime) -> Task:
        """
        Save a brand-new task directly into the scheduler.

        Returns the task as stored: *task* once scheduled, or the existing task, untouched,
        if one with its id already exists (a resubmit never overwrites a task).
        """
        task.status = TaskStatus.SCHEDULED
        if not await self.create_task(task, uow=self._unit_of_work().scheduler_add(task, run_at)):
            return await self._existing(task)
        logger.info("Task %s scheduled to run at %s.", task.id, run_at)
        return task

    async def _existing(self, task: Task) -> Task:
        """Return the stored task a create of *task* found in its way."""
        logger.info("Task %s already exists; leaving it as it is.", task.id)
        stored = await self.task_state.get_task(task.id)
        if stored is None:  # deleted again since: report the request as it was
            return task
        return stored

    async def schedule_retry_task(self, task: Task, run_at: dt.datetime) -> bool:
        """
        Save a retry SCHEDULED and add it to the scheduler, if the task is still stored STARTED.

        Compare-and-set like every other outcome of a running task: a task the Cleaner
        already marked STALLED stays STALLED rather than being retried behind its back.
        Returns whether the write applied.
        """
        applied = await self.transition(
            task, expected=TaskStatus.STARTED, uow=self._unit_of_work().scheduler_add(task, run_at)
        )
        if applied and task.status == TaskStatus.SCHEDULED:
            logger.info("Task %s scheduled for retry at %s.", task.id, run_at)
        return applied

    async def queue_retry_task(self, task: Task) -> bool:
        """
        Persist an immediate retry: re-enqueue the task, if it is still stored STARTED.

        Returns whether the write applied (see ``schedule_retry_task``).
        """
        task.set_status(TaskStatus.SUBMITTED)
        applied = await self.requeue_if_started(task)
        if applied and task.status == TaskStatus.SUBMITTED:
            logger.info("Task %s requeued for immediate retry.", task.id)
        return applied

    async def requeue_if_started(self, task: Task) -> bool:
        """Put a running task back on its queue (already set ``SUBMITTED``) if it is still stored STARTED."""
        return await self.transition(
            task, expected=TaskStatus.STARTED, uow=self._unit_of_work().requeue(task)
        )

    async def save_started_task_outcome(self, task: Task) -> bool:
        """
        Save a running task's new status (CANCELLED, STALLED on shutdown) if it is still stored STARTED.

        Records its run outcome with the write. Returns whether the write applied: False
        means the Cleaner marked it STALLED first, and that verdict stands.
        """
        return await self.transition(task, expected=TaskStatus.STARTED)

    async def complete_task(self, task: Task) -> bool:
        """
        Save a finished attempt ``COMPLETED`` if it is still stored ``STARTED``.

        A cron root task also clears its cron entry's active-run marker with the write.
        Returns False if the Cleaner marked the task STALLED first: its result is then
        discarded, and the stored STALLED stands.
        """
        uow = self._unit_of_work()
        if task.cron_id is not None:
            uow.cron_clear_active_run(task.cron_id)
        return await self.transition(task, expected=TaskStatus.STARTED, uow=uow)

    async def finish_redo(self, task: Task) -> bool:
        """Save a task whose continuation redo succeeded ``COMPLETED``, if it is still stored ``STARTED``."""
        return await self.transition(task, expected=TaskStatus.STARTED)

    async def dispatch_scheduled_task(self, task: Task) -> Task:
        """
        Move a due scheduled task into its queue and out of the scheduler.

        A ``transition`` from ``SCHEDULED``: a task cancelled (or otherwise moved on) since
        it was scheduled stays as it is. The scheduler removal and the queue entry go with
        the write (see ``_UnitOfWork``).

        next_due_bulk's Lua script already removed the task from the schedule-queue sorted
        set before this is called, so the removal's ZREM is a no-op; the HDEL cleans up
        the residual schedule-task-queue hash entry. Returns the task as dispatched, or
        *task* unchanged if it was not.
        """
        dispatched = task.model_copy(deep=True)
        dispatched.set_status(TaskStatus.SUBMITTED)
        uow = self._unit_of_work().scheduler_remove(dispatched).requeue(dispatched)
        if not await self.transition(dispatched, expected=TaskStatus.SCHEDULED, uow=uow):
            return task
        if dispatched.status == TaskStatus.SUBMITTED:
            logger.info("Task %s dispatched to queue %s.", task.id, task.queue)
        return dispatched

    async def _previous_cron_run_active(self, entry: CronDAGEntry) -> bool:
        """
        Whether a SKIP_IF_RUNNING entry's previous run is still queued or running.

        Callers hold the entry's dispatch lock (see ``dispatch_cron_dag``): that lock, not
        this read, is what serializes concurrent dispatchers, so the active-run marker
        written by the dispatch is a plain set (``nx=False``), not a race guard.
        """
        if entry.concurrency_policy != ConcurrencyPolicy.SKIP_IF_RUNNING:
            return False
        active_id = await self.cron_dag_scheduler.get_active_run(entry.id)
        if active_id is None:
            return False
        active = await self.task_state.get_task(ULID.from_str(active_id))
        if active is None or active.status not in {TaskStatus.SUBMITTED, TaskStatus.STARTED}:
            return False
        logger.info(
            "Cron entry %s skipped: previous run %s still active (%s).", entry.id, active_id, active.status
        )
        return True

    async def dispatch_cron_dag(self, entry: CronDAGEntry, run_at: dt.datetime) -> None:
        """
        Fire a cron-scheduled DAG run and reschedule the entry for its next occurrence.

        A fresh copy of the DAG spec (new ULIDs for every node) is generated on each call
        so repeated runs never share Redis fan-in keys.  If the entry's concurrency policy
        is SKIP_IF_RUNNING and the previous root task is still active, the run is skipped
        but the entry is still rescheduled.

        Ordering guarantee: the fan-in sets, the root task's submission and the reschedule
        are one unit of work (``_UnitOfWork.cron_dispatched``): one transaction when the
        cron scheduler shares the task state's datastore, and otherwise the task state
        first and the reschedule after its commit. A crash in between fires the occurrence
        again on the next poll (a tolerable duplicate); the cron schedule is never lost.

        The whole method runs under a short-TTL dispatch lock (``try_acquire_dispatch_lock``)
        so two dispatchers racing to fire the same due occurrence (e.g. during a rolling
        scheduler restart) can't both submit a duplicate run — see
        ``CronDAGSchedulerProtocol.try_acquire_dispatch_lock``'s docstring for why this is
        a separate, much shorter-lived lock than the SKIP_IF_RUNNING active-run marker.
        """
        if not await self.cron_dag_scheduler.try_acquire_dispatch_lock(entry.id):
            logger.info("Cron entry %s: another dispatcher already claimed this run; skipping.", entry.id)
            return
        try:
            await self._dispatch_cron_dag_locked(entry, run_at)
        finally:
            await self.cron_dag_scheduler.release_dispatch_lock(entry.id)

    async def _dispatch_cron_dag_locked(self, entry: CronDAGEntry, run_at: dt.datetime) -> None:
        """Run dispatch_cron_dag's body while its dispatch lock is held."""
        next_run_at = croniter(entry.cron_expr, run_at).get_next(dt.datetime)

        try:
            await self.check_dag_queues([entry.dag_spec])
        except UnknownQueueError as exc:
            # A queue was deleted after the entry was saved. Submitting would strand the
            # run's tasks in a queue nothing polls, so this occurrence is skipped, and the
            # entry is rescheduled so it runs again once the queue is back.
            logger.error("Cron entry %s (%s) skipped: %s", entry.id, entry.name, exc)
            await self.cron_dag_scheduler.reschedule(entry.id, next_run_at)
            return

        if await self._previous_cron_run_active(entry):
            await self.cron_dag_scheduler.reschedule(entry.id, next_run_at)
            return

        fresh_spec, _ = entry.dag_spec.fresh_copy()
        fan_ins = collect_fan_in_keys(fresh_spec)
        dag_run_id = ULID()
        task = Task(
            id=fresh_spec.id,
            name=fresh_spec.name,
            queue=fresh_spec.queue,
            version=fresh_spec.version,
            parameters=fresh_spec.parameters,
            dag_callbacks=fresh_spec.dag_callbacks,
            cron_id=entry.id,
            dag_run_id=dag_run_id,
            dag_run_name=f"{entry.name} @ {run_at.isoformat()}",
        )
        # This path stages the submit itself rather than going through submit_task(),
        # so the staleness poll has to happen here.
        await self.refresh_config_if_stale()
        is_rate_limited = _is_rate_limited(await self.get_queue_config(task.queue))

        # The fan-in sets, the reschedule, the active-run marker and (for a queue with no
        # rate limit) the root task's submission are one unit of work: one transaction
        # where the cron scheduler and the queue share the task state's datastore, the
        # task state first and the rest after its commit otherwise. A crash after the
        # commit and before the reschedule fires this occurrence again; the schedule
        # itself is never lost. A rate-limited root goes through submit_task, after.
        state = self._atomic_state

        def _init_fan_ins(pipe: TransactionHandle) -> None:
            for fan_in_key, predecessor_ids in fan_ins.items():
                state.stage_init_fan_in(pipe, dag_run_id, fan_in_key, predecessor_ids)

        track_active = entry.concurrency_policy == ConcurrencyPolicy.SKIP_IF_RUNNING
        uow = self._unit_of_work().state(_init_fan_ins)
        if not is_rate_limited:
            task.set_status(TaskStatus.SUBMITTED)
            uow.submit(task)
        # After the submit, so a separate queue's entry is written before the reschedule.
        uow.cron_dispatched(entry.id, next_run_at, task.id if track_active else None)
        await uow.commit()
        if is_rate_limited:
            await self._dispatch_cron_root_task(entry, task)
        logger.info("Cron entry %s dispatched as task %s (run_at=%s).", entry.id, task.id, run_at)

    async def _dispatch_cron_root_task(self, entry: CronDAGEntry, task: Task) -> None:
        """
        Submit a cron DAG's root task, swallowing (and logging) a rate-limit rejection.

        The cron entry has already been rescheduled by the time this runs, so a
        rejected root task only skips this one firing -- the entry's next run is
        unaffected. Letting TaskRateLimitedError propagate here would crash the
        Scheduler's dispatch loop, since it runs via an unguarded asyncio.gather().

        The run's fan-in sets committed with the dispatch are deleted again: the run never
        joins the run index, so the Cleaner would never find them.
        """
        try:
            await self.submit_task(task)
        except TaskRateLimitedError:
            if task.dag_run_id is not None:
                await self.task_state.discard_dag_run_fan_ins(task.dag_run_id)
            logger.warning(
                "Cron entry %s's root task %s was rejected by queue '%s' rate limiting; skipping this run.",
                entry.id,
                task.id,
                task.queue,
            )

    async def request_task_cancellation(self, task_id: ULID) -> Task | None:
        """
        Publish a cancellation request for a task.

        Returns None if the task does not exist.
        Raises TaskException if the task status does not permit cancellation.
        """
        task = await self.task_state.get_task(task_id)
        if task is None:
            return None
        match task.status:
            case TaskStatus.SCHEDULED | TaskStatus.SUBMITTED:
                cancelled, moved_on = await self._cancel_unstarted([task])
                if cancelled:
                    return cancelled[0]
                if not moved_on:
                    return None  # deleted while being cancelled
                # A worker claimed it, or it finished, between the read and the cancel.
                task = moved_on[0]
                if task.status in _UNSTARTED_STATUSES:
                    raise TaskException(f"Task {task_id} kept changing status; try the cancel again.")
                if task.status != TaskStatus.STARTED:
                    raise TaskException(f"Task has status '{task.status}' and cannot be cancelled.")
                await self._cancel_running(task)
            case TaskStatus.STARTED if task.continuation_pending:
                # A continuation redo: the function already completed, and a cancel never
                # interrupts post-processing (shield_from_user_cancel).
                raise TaskException(
                    f"Task {task_id}'s function has already completed and its post-processing is "
                    "being redone; it cannot be cancelled."
                )
            case TaskStatus.STARTED:
                await self._cancel_running(task)
            case _:
                raise TaskException(f"Task has status '{task.status}' and cannot be cancelled.")
        return task

    async def _cancel_running(self, task: Task) -> None:
        """
        Ask the worker running *task* to cancel it: stored on its lease, then broadcast.

        The broadcast is the fast path, but pub/sub delivers at most once: a worker
        reconnecting when it is sent never sees it. The stored request is what that
        worker finds on its next cancel poll (``poll_stored_cancellations``). It is
        stored first, so a worker that saw neither cannot exist once this returns. A task
        whose lease is gone (it finished in between) records nothing.
        """
        await self.task_state.request_task_cancel(task)
        await self.cancellation_bus.publish_cancellation(task.id)

    async def _cancel_if_unstarted(self, task: Task) -> Task | None:
        """
        Cancel one task no worker has started, if its stored status is still the one *task* carries.

        Takes it off its scheduler or queue and saves it ``CANCELLED``, compare-and-set on
        that status. A worker claims a task it popped by compare-and-setting ``SUBMITTED``
        to ``STARTED`` (``claim_task``), so between the two exactly one wins: a task is
        either cancelled and never run, or claimed and left for the caller to signal.
        Returns the cancelled task, or None if the stored status had moved on.
        """
        expected = task.status
        cancelled = task.model_copy(deep=True)
        cancelled.set_status(TaskStatus.CANCELLED)
        uow = self._unit_of_work()
        if expected == TaskStatus.SCHEDULED:
            uow.scheduler_remove(cancelled)
        else:
            # A no-op for a task never enqueued (UNSUBMITTED), as for an entry a worker
            # already popped: that worker's claim then fails.
            uow.remove_from_queue(cancelled)
        applied = await self.transition(cancelled, expected=expected, uow=uow)
        return cancelled if applied else None

    async def _cancel_unstarted(self, tasks: list[Task]) -> tuple[list[Task], list[Task]]:
        """
        Cancel tasks no worker has started: take them off the scheduler or queue, save CANCELLED.

        Shared by ``request_task_cancellation``, ``request_dag_cancellation``,
        ``cancel_queued_tasks`` and ``clear_scheduled_and_dlq``. Each task is cancelled
        compare-and-set on the status it was read with (``_cancel_if_unstarted``). One
        whose status moved on is re-read: if it is still unstarted (a scheduled task the
        scheduler has just queued) it is tried again; otherwise it is returned in
        *moved_on*, as stored now, for the caller to signal (``STARTED``) or report.

        Returns ``(cancelled, moved_on)``.
        """
        cancelled: list[Task] = []
        moved_on: list[Task] = []
        pending = list(tasks)
        # A task's status only moves forward between the read and the cancel
        # (SCHEDULED -> SUBMITTED -> STARTED), so a few rounds always settle it.
        for _ in range(_CANCEL_ATTEMPTS):
            if not pending:
                break
            lost: list[ULID] = []
            for task in pending:
                result = await self._cancel_if_unstarted(task)
                if result is None:
                    lost.append(task.id)
                else:
                    cancelled.append(result)
            pending = []
            for current in await self.task_state.get_tasks_bulk(lost) if lost else []:
                if current is None:
                    continue  # deleted meanwhile
                if current.status in _UNSTARTED_STATUSES:
                    pending.append(current)
                else:
                    moved_on.append(current)
        moved_on.extend(pending)
        # Each cancel recorded its task's run outcome with its write (transition):
        # get_dag_run's CANCELLING-vs-CANCELLED derivation counts them. They stay pending
        # in their run like any other stuck task.
        return cancelled, moved_on

    async def claim_task(self, task: Task) -> bool:
        """
        Save a task a worker popped in its first status (``STARTED``, or ``DROPPED``) if it is still ``SUBMITTED``.

        Every way into a queue stores ``SUBMITTED``, so any other stored status means the
        task was claimed away: a cancel won the race against the pop (or, in saga mode,
        left the queue entry behind). The worker then drops the task without running it.
        Cancels compare-and-set from ``SUBMITTED`` in turn (``_cancel_if_unstarted``).

        A ``STARTED`` claim creates the task's heartbeat lease in the same transaction
        (``_UnitOfWork.heartbeat``): a worker killed before the commit leaves neither, so
        there is never a ``STARTED`` task the stall check cannot find, nor a heartbeat for a
        task that is not ``STARTED``, and a claim that loses has nothing to undo.

        The claim is also guarded on the stored ``submitted_at`` still being the one the
        worker popped. The Cleaner puts back a task it finds SUBMITTED in no queue
        (``_requeue_unclaimed_tasks``), writing a new ``submitted_at``; a task popped just
        before its scan looks the same. Of the put-back and the claim, whichever saves
        first wins, so the task is never both requeued and run.
        """
        popped = task.submitted_at

        def _still_popped(stored: Task) -> bool:
            return stored.submitted_at == popped

        uow = self._unit_of_work()
        if task.status == TaskStatus.STARTED:
            task.heartbeat_at = dt.datetime.now(dt.UTC)
            uow.heartbeat(task)
        return await self.transition(task, expected=TaskStatus.SUBMITTED, uow=uow, require=_still_popped)

    async def cancel_queued_tasks(self, queues: set[str]) -> int:
        """
        Cancel every task waiting in *queues*, for resetting queues in development.

        Each queued (``SUBMITTED``) task is taken off its queue and saved ``CANCELLED``, the
        way a cancel request would, so nothing is left half-gone: a DAG task becomes a
        stuck task its run records, and the run stays resumable or ages out like any other.
        Scheduled retries and running tasks are not touched. A task a worker claims
        mid-reset is left running rather than cancelled (see ``_cancel_if_unstarted``).
        Returns the number of tasks cancelled.
        """
        cancelled = 0
        for queue in sorted(queues):
            seen: set[ULID] = set()
            while True:
                page = await self.task_state.get_all_tasks(
                    TaskPagination(queue=queue, status=TaskStatus.SUBMITTED, limit=100)
                )
                # A page of only ids already handled means the backend can't see past them
                # (a saga-mode queue entry outlives its CANCELLED save); stop rather than spin.
                fresh = [t for t in page if t.id not in seen and t.status == TaskStatus.SUBMITTED]
                if not fresh:
                    break
                seen.update(t.id for t in fresh)
                cancelled += len((await self._cancel_unstarted(fresh))[0])
        if cancelled:
            logger.info("Cancelled %d queued tasks across %d queues", cancelled, len(queues))
        return cancelled

    async def clear_scheduled_and_dlq(self, queues: set[str], now: dt.datetime) -> int:
        """
        Cancel every scheduled task in *queues* and empty the dead letter queue, for development.

        Scheduled tasks (delayed retries and delayed submissions alike) are taken off the
        scheduler and saved ``CANCELLED`` through ``_cancel_unstarted``, so a DAG run records
        them like any other cancellation. A scheduler entry whose task is no longer
        ``SCHEDULED`` is just removed. DLQ entries are removed without touching the tasks
        they point at: a failed DAG task stays failed, and its run stays resumable.
        Returns the number of scheduled tasks cancelled.
        """
        cancelled = 0
        for queue in sorted(queues):
            seen: set[ULID] = set()
            while True:
                page = await self.task_scheduler.get_by_filter(
                    queue=queue, task_name=None, task_version=None, limit=100, start_after=None
                )
                fresh = [t for t, _ in page if t.id not in seen]
                if not fresh:
                    break
                seen.update(t.id for t in fresh)
                current = await self.task_state.get_tasks_bulk([t.id for t in fresh])
                scheduled = [t for t in current if t is not None and t.status == TaskStatus.SCHEDULED]
                scheduled_ids = {t.id for t in scheduled}
                for entry in fresh:
                    if entry.id not in scheduled_ids:
                        await self.task_scheduler.remove(entry.id, queue)
                cancelled += len((await self._cancel_unstarted(scheduled))[0])
        await self.dead_queue.clean(now)
        logger.info("Cancelled %d scheduled tasks and cleared the dead letter queue", cancelled)
        return cancelled

    async def request_dag_cancellation(self, dag_run_id: ULID) -> DAGCancelResult | None:
        """
        Cancel every non-terminal task belonging to a DAG run.

        Marks the run cancelling (idempotent) before it lists or touches any task, so from
        then on everything spawned into the run (successors, router choices, fan-out arms,
        collectors; see ``submit_tasks_batch`` and ``dispatch_fanout``) is recorded
        CANCELLED instead of queued, and TaskProcessor._handle_retry cancels a failing
        task instead of retrying it. A task that completes during the cancel stays
        COMPLETED. SCHEDULED/SUBMITTED tasks are cancelled directly in this sweep;
        STARTED tasks are left to a single trailing publish_dag_cancellation broadcast
        instead of one publish per task, so a large fan-out's worth of
        concurrently-running arms is cancelled with one pub/sub message.

        An UNSUBMITTED task (a fan-out's collector saved at dispatch) is not one of the
        run's tasks until it is submitted, so no backend lists it here; were one listed,
        it would be left alone and not reported: it is not queued, and
        cancelling it would make it stuck, so a resume would queue it at once beside the
        arms it waits for. If it comes due during the cancel it is recorded CANCELLED then.

        Returns None if the run does not exist.
        """
        if not await self.task_state.mark_dag_run_cancelling(dag_run_id):
            return None  # no such run; checked and marked in one step, so a swept run gets no flag
        # Listed after the mark: a spawn decides under its guard whether the run is
        # cancelling, so one that committed before the mark queued its task, which this
        # listing then includes; listed first, that task would be missed and run.
        run = await self.get_dag_run(dag_run_id)
        if run is None:
            return None

        fetched = await self.task_state.get_tasks_bulk(run.task_ids)

        already_terminal: list[Task] = []
        scheduled: list[Task] = []
        submitted: list[Task] = []
        started: list[Task] = []
        for task in fetched:
            if task is None or task.status == TaskStatus.UNSUBMITTED:
                continue
            if task.status in TaskStatus.terminal_statuses():
                already_terminal.append(task)
            elif task.status == TaskStatus.STARTED:
                started.append(task)
            elif task.status == TaskStatus.SCHEDULED:
                scheduled.append(task)
            else:
                submitted.append(task)

        to_cancel, moved_on = await self._cancel_unstarted(scheduled + submitted)
        for task in moved_on:
            # Claimed by a worker (or finished) between the read and the cancel.
            if task.status in TaskStatus.terminal_statuses():
                already_terminal.append(task)
            else:
                started.append(task)

        if started:
            await self.cancellation_bus.publish_dag_cancellation(dag_run_id)

        tasks_result = (
            [DAGCancelTaskResult(task_id=t.id, status="already_terminal") for t in already_terminal]
            + [DAGCancelTaskResult(task_id=t.id, status="cancelled") for t in to_cancel]
            + [DAGCancelTaskResult(task_id=t.id, status="signalled") for t in started]
        )
        return DAGCancelResult(
            dag_run_id=dag_run_id,
            already_terminal=len(already_terminal),
            cancelled_immediately=len(to_cancel),
            signalled_running=len(started),
            tasks=tasks_result,
        )

    async def can_resume_dag_run(self, dag_run_id: ULID) -> DAGResumePrecheck:
        """
        Read-only check for whether a DAG run can be resumed right now (see docs/interacting-with-dags.md).

        Does not mutate anything -- safe to call repeatedly (e.g. to drive a "Resume"
        button's enabled state). ``resume_dag_run`` re-derives the same checks itself
        rather than trusting an earlier precheck result, since the two are separate
        round trips and state could change in between.
        """
        run = await self.get_dag_run(dag_run_id)
        if run is None:
            return DAGResumePrecheck(
                dag_run_id=dag_run_id, resumable=False, reason=DAGResumeReason.DAG_RUN_NOT_FOUND_OR_EXPIRED
            )

        fetched = await self.task_state.get_tasks_bulk(run.task_ids)
        if any(t is None for t in fetched):
            return DAGResumePrecheck(
                dag_run_id=dag_run_id, resumable=False, reason=DAGResumeReason.TASK_HISTORY_INCOMPLETE
            )
        run_tasks = cast("list[Task]", fetched)

        stuck = [t for t in run_tasks if t.status in TaskStatus.stuck_statuses()]
        if not stuck:
            return DAGResumePrecheck(
                dag_run_id=dag_run_id, resumable=False, reason=DAGResumeReason.NO_STUCK_TASKS
            )

        if _dag_run_uses_fan_in(run_tasks) and not await self.task_state.dag_run_fan_in_alive(dag_run_id):
            return DAGResumePrecheck(
                dag_run_id=dag_run_id, resumable=False, reason=DAGResumeReason.FAN_IN_TRACKING_EXPIRED
            )

        return DAGResumePrecheck(dag_run_id=dag_run_id, resumable=True, stuck_task_ids=[t.id for t in stuck])

    async def resume_dag_run(self, dag_run_id: ULID) -> DAGResumeResult:
        """
        Retry every stuck task in a DAG run from its stored parameters (see docs/interacting-with-dags.md).

        Reuses each stuck task's existing blob (parameters, dag_callbacks, parent_ids
        unchanged) rather than reading from the DLQ, so this works regardless of
        dead_letter_policy and covers CANCELLED tasks, which are never DLQ'd. Once a
        resumed task completes, the normal TaskProcessor.post_process ->
        generate_callbacks() path continues the DAG exactly as it would on a first
        attempt -- no separate graph-replay logic is needed here.

        Raises TaskException if the run isn't currently resumable; see
        can_resume_dag_run for the specific reasons.
        """
        precheck = await self.can_resume_dag_run(dag_run_id)
        if not precheck.resumable:
            raise TaskException(f"DAG run {dag_run_id} is not resumable: {precheck.reason}")

        fetched = await self.task_state.get_tasks_bulk(precheck.stuck_task_ids)
        stuck_tasks = [t for t in fetched if t is not None and t.status in TaskStatus.stuck_statuses()]
        retried = await self._retry_stuck_dag_tasks(
            dag_run_id, stuck_tasks, note=f"resumed by operator, dag_run_id={dag_run_id}"
        )
        return DAGResumeResult(dag_run_id=dag_run_id, resumed_task_ids=[t.id for t in retried])

    async def _retry_stuck_dag_tasks(
        self,
        dag_run_id: ULID,
        stuck_tasks: list[Task],
        *,
        note: str,
        reset_retry_count: bool = True,
    ) -> list[Task]:
        """
        Put stuck tasks of one DAG run back on their queues: the one retry path for DAG tasks.

        Used by ``resume_dag_run`` (every stuck task in the run) and by
        ``resubmit_dead_tasks`` (the DAG tasks among the DLQ entries resubmitted), so a
        task retried either way leaves the run in the same state:

        - a cancelling run stops cancelling, or the retried task's descendants and
          retries would be recorded CANCELLED instead of queued;
        - any fan-in TTL bound is lifted;
        - each task is requeued compare-and-set from the stuck status it was read with, so
          two retries racing on one task (a double-clicked resume, a resume beside a DLQ
          resubmit) requeue it once: the loser finds it SUBMITTED or already running and
          leaves it alone, instead of writing SUBMITTED over a worker's STARTED and
          queueing it a second time;
        - in the same transaction, the task's recorded failure is dropped from the run
          (``stage_requeue``), so a retried task that succeeds lets the run complete; its
          DLQ entry, if any, is removed, because it is no longer a permanent failure (a
          failed retry writes a fresh one); and a task inside a fan-out arm has its
          registrant mark from the failed attempt cleared, except one whose continuation
          is pending (``continuation_pending``), whose redo skips what it already
          registered and so must keep the mark. A losing retry clears nothing.

        Returns the tasks requeued.
        """
        if not stuck_tasks:
            return []
        if await self.is_dag_run_cancelling(dag_run_id):
            await self.task_state.clear_dag_run_cancellation(dag_run_id)
        await self.task_state.refresh_dag_run_fan_in_ttl(dag_run_id)

        now = dt.datetime.now(dt.UTC)
        retried: list[Task] = []
        for task in stuck_tasks:
            expected = task.status
            retry = task.model_copy(deep=True)
            retry.errors.append(f"--- {note}, at {now.isoformat()} ---")
            if reset_retry_count:
                retry.retry_attempt = 0
            retry.set_status(TaskStatus.SUBMITTED)
            # A stuck task inside a fan-out arm never closed out of its scope, so it is
            # still pending there and needs nothing re-registered. Its registrant mark goes:
            # if the retry spawns nothing, it is one of the arm's terminals. Not while its
            # continuation is pending: what its post-processing already registered stays
            # registered, because the redo skips what is already done. (A
            # jobbers__rerun_router task never reports itself as a terminal, so clearing
            # its mark is harmless; see TaskProcessor._close_in_scope.)
            uow = self._unit_of_work().requeue(retry, reopen_scope=not retry.continuation_pending)
            uow.dlq_remove(retry)
            if await self.transition(retry, expected=expected, uow=uow):
                retried.append(retry)
            else:
                logger.info("Task %s is no longer %s; another retry got to it first.", task.id, expected)
        return retried

    async def monitor_task_cancellation(self, task_id: ULID) -> None:
        """Wait for a cancel signal for this task and raise the matching error when it arrives."""
        handle = self._cancel_events.get(task_id)
        if handle is None:
            return
        while True:
            await handle.event.wait()
            if handle.reason == CancelReason.STALE:
                logger.warning("Task %s aborted locally: already marked STALLED by cleaner.", task_id)
                raise StaleTaskCancelledError(f"Task {task_id} was marked stale by the cleaner.")
            if not handle.shielded:
                logger.info("Received cancellation signal for task %s", task_id)
                raise UserCancellationError(f"Task {task_id} was cancelled by user request.")
            # Set just before the shield went up: the function is done, so the cancel is moot.
            logger.info("Task %s: ignoring a cancel that arrived after its function finished.", task_id)
            handle.event.clear()

    async def poll_stored_cancellations(self) -> int:
        """
        Signal each running task on this worker that a stored cancel names; return how many.

        Reads, in one round trip, the cancel requests on the leases of this worker's
        unshielded tasks and the cancel flags of their DAG runs: what a missed broadcast
        would have said. A request for a task whose function already finished is moot,
        so shielded tasks are not asked about.
        """
        live = {task_id: h for task_id, h in self._cancel_events.items() if not h.shielded}
        if not live:
            return 0
        runs = sorted({h.dag_run_id for h in live.values() if h.dag_run_id is not None})
        requested, cancelling = await self.task_state.get_cancel_requests(sorted(live), runs)
        signalled = 0
        for task_id in requested:
            if not live[task_id].event.is_set() and self.signal_cancel(task_id):
                signalled += 1
        for run in cancelling:
            if any(h.dag_run_id == run and not h.event.is_set() for h in live.values()):
                signalled += self.signal_cancel_dag(run)
        if signalled:
            stored_cancels_found.add(signalled)
            logger.warning("Found %d stored cancel(s) whose broadcast this worker missed.", signalled)
        return signalled

    async def run_cancel_poller(self, interval: float) -> None:
        """Run ``poll_stored_cancellations`` every *interval* seconds, until cancelled."""
        while True:
            await asyncio.sleep(interval)
            try:
                await self.poll_stored_cancellations()
            except Exception:
                logger.warning(
                    "Could not read stored cancel requests; trying again next interval.", exc_info=True
                )

    async def run_cancel_listener(self) -> None:
        """Subscribe to the shared cancellations channel and signal matching active tasks."""
        async for msg in self.cancellation_bus.listen_cancellations():
            if msg.kind == CancellationKind.TASK:
                self.signal_cancel(msg.id)
            elif msg.kind == CancellationKind.STALE:
                self.signal_cancel(msg.id, reason=CancelReason.STALE)
            else:
                self.signal_cancel_dag(msg.id)

    # Proxy methods
    async def get_refresh_tag(self, role: str) -> ULID:
        return await self.routing_notifications.get_refresh_tag(role)

    async def poll_refresh_signal(self, role: str) -> ULID:
        return await self.routing_notifications.poll_refresh_signal(role)

    # ── New cross-store coordination methods ─────────────────────────────────

    async def submit_tasks_batch(self, tasks: list[Task]) -> list[Task]:
        """Submit the tasks never submitted before, outside any scope registration: ``spawn(register=False)``."""
        return await self.spawn(tasks, register=False) or []

    async def spawn(
        self,
        tasks: list[Task],
        *,
        registrant: ULID | None = None,
        register: bool = True,
        markers: Sequence[ULID] = (),
        fan_ins: Mapping[str, set[ULID]] | None = None,
        fan_in_ttl: int | None = None,
        extra: Callable[[TransactionHandle], Awaitable[None]] | None = None,
    ) -> list[Task] | None:
        """
        Create the tasks a completed task spawns, in one guarded transaction; the one way post-processing creates anything.

        **Create-only, per task.** A task whose stored record is absent or ``UNSUBMITTED``
        (a pre-saved collector) is fresh and is created; every other is left exactly as
        stored, since it was created by another attempt of the same post-processing and
        may be running. No attempt may assume it is the only writer: a first attempt the
        Cleaner marked a frozen continuation can still be running beside the resume's
        redo, so the decision is made from the records read under the transaction's guard
        (``transact_on_records``), never from an earlier read.

        How a fresh task is created depends on the status it is given in:

        - a stuck status (a router placeholder, ``FAILED``): recorded as it is, with run
          membership and outcome (``_stage_terminal_record``), and its DLQ entry when its
          policy is ``SAVE``.
        - any other: submitted (record, run membership, queue entry). In a DAG run being
          cancelled it is recorded ``CANCELLED`` instead, stuck and pending in its run and
          arm without a DLQ entry, so the cancel stops the run where it is without
          rewriting the task that spawned it, and a resume submits it. The run's cancel
          flag is read under the same guard as the records, so a cancel cannot land
          between the look and the commit; ``request_dag_cancellation`` marks the run
          before it lists the run's tasks, so a task spawned just before the mark is one
          of those it cancels.

        **Companions in the same transaction.** With *register*, each fresh task in a
        fan-out arm is registered pending in its scope and *registrant* (the spawning
        task) is marked there, idempotently, whether or not anything was fresh; a task
        already stored is never registered again, since one that ran and closed would be
        pending again and its scope would never close. *fan_ins* (key -> predecessor
        ids, in the tasks' one DAG run) are the joins the creation starts: a run's, a
        router branch's, a fan-out's arms'. They, and *extra* (more writes that belong
        to the creation: a fan-out's pre-saved collector and record), are written only
        when something is fresh, so a repeat never resets a join under tasks running.

        **Markers, all or nothing.** If any of *markers* has a stored record, nothing is
        written and None is returned: a fan-out whose collector exists was dispatched,
        and a router node with a placeholder under its id is left to that placeholder.

        Returns the fresh tasks created (submitted, cancelled or recorded), or None if a
        marker stopped the spawn. A separate queue's entries follow the commit.
        """
        if not tasks:
            return []
        dlq_ids: set[ULID] = set()
        stuck = TaskStatus.stuck_statuses()
        for t in tasks:
            if (
                t.status in stuck
                and t.task_config
                and t.task_config.dead_letter_policy == DeadLetterPolicy.SAVE
            ):
                dlq_ids.add(t.id)
        runs = sorted({t.dag_run_id for t in tasks if t.dag_run_id is not None})
        if fan_ins and len(runs) != 1:
            raise ValueError("spawn's fan_ins belong to the tasks' one DAG run")
        marker_ids = list(markers)
        state = self._atomic_state
        now = dt.datetime.now(dt.UTC)
        created: list[Task] = []
        stopped = False
        uows: list[_UnitOfWork] = []

        def plan(
            stored: list[Task | None], cancelling: frozenset[ULID]
        ) -> Callable[[TransactionHandle], Awaitable[None]] | None:
            nonlocal stopped
            created.clear()
            uows.clear()
            stopped = any(m is not None for m in stored[: len(marker_ids)])
            if stopped:
                return None
            fresh = [
                t
                for t, cur in zip(tasks, stored[len(marker_ids) :], strict=True)
                if cur is None or cur.status == TaskStatus.UNSUBMITTED
            ]
            scopes: dict[tuple[ULID, ULID], list[ULID]] = {}
            if register:
                for t in tasks:
                    if t.scope_id is not None and t.dag_run_id is not None:
                        scopes.setdefault((t.dag_run_id, t.scope_id), [])
                for t in fresh:
                    if t.scope_id is not None and t.dag_run_id is not None:
                        scopes[(t.dag_run_id, t.scope_id)].append(t.id)
            if not fresh and (registrant is None or not scopes):
                return None
            uow = self._unit_of_work()
            for t in fresh:
                if t.status in stuck:
                    self._stage_terminal_record(uow, t, stuck=True)
                    if t.id in dlq_ids:
                        uow.dlq_add(t, t.completed_at or now)
                    created.append(t)
                elif t.dag_run_id in cancelling:
                    # A copy: a rerun of this plan (Redis, after a concurrent write) must
                    # decide from the task as given, not from the last attempt's decision.
                    cancelled = t.model_copy(deep=True)
                    _cancel_at_spawn(cancelled)
                    self._stage_terminal_record(uow, cancelled, stuck=True)
                    created.append(cancelled)
                else:
                    t.set_status(TaskStatus.SUBMITTED)
                    uow.submit(t)
                    created.append(t)
            uows.append(uow)

            async def stage(pipe: TransactionHandle) -> None:
                for (run_id, scope_id), members in scopes.items():
                    await state.stage_register_scope_tasks(
                        pipe, run_id, scope_id, members, registrant=registrant
                    )
                if fresh:
                    for key, ids in (fan_ins or {}).items():
                        state.stage_init_fan_in(pipe, runs[0], key, ids, fan_in_ttl)
                    if extra is not None:
                        await extra(pipe)
                uow.stage(pipe)

            return stage

        applied = await state.transact_on_records(marker_ids + [t.id for t in tasks], plan, runs=runs)
        if stopped:
            return None
        if not applied:
            return []
        await uows[0].run_after()
        for t in created:
            if t.id in dlq_ids:
                logger.info("Task %s sent to dead letter queue.", t.id)
                tasks_dead_lettered.add(1, {"queue": t.queue, "task": t.name, "version": t.version})
        return list(created)

    async def dispatch_fanout(
        self,
        dag_run_id: ULID,
        *,
        fan_ins: dict[str, set[ULID]],
        collector: Task,
        fanout: FanoutInit,
        arms: list[Task],
        ttl: int | None,
        markers: Sequence[ULID] = (),
    ) -> bool:
        """
        Record a fan-out and submit its arms, once: arm joins, the pre-saved collector, ``init_fanout``, the arms.

        One ``spawn``: the collector's id is a marker, so a fan-out whose collector has a
        record was dispatched (by this or another attempt of the same post-processing)
        and nothing is written; otherwise the whole fan-out is written in one
        transaction. *markers* adds others, such as a per-item router's id, under which a
        placeholder means the fan-out was abandoned. Returns whether it dispatched.

        The arms are registered in their scopes by ``init_fanout``, so ``spawn`` does not
        register them. In a run being cancelled the fan-out is still recorded, but its arms
        are recorded ``CANCELLED`` instead of queued (see ``spawn``): they hold their
        scopes, and so the collector, until a resume submits them.
        """
        state = self._atomic_state

        async def record_fanout(pipe: TransactionHandle) -> None:
            state.stage_save(pipe, collector)
            await state.stage_init_fanout(pipe, dag_run_id, fanout, ttl)

        spawned = await self.spawn(
            arms,
            register=False,
            markers=[collector.id, *markers],
            fan_ins=fan_ins,
            fan_in_ttl=ttl,
            extra=record_fanout,
        )
        return spawned is not None

    # ── Arm-scope tracking ──────────────────────────────────────────────────
    # Every arm-scope operation goes through the methods below.

    async def close_scope_task(
        self, dag_run_id: ULID, scope_id: ULID, task_id: ULID, *, terminal_id: ULID | None
    ) -> ScopeCloseResult:
        """Close a task in its arm scope (see ``TaskStateProtocol.close_scope_task``)."""
        return await self.task_state.close_scope_task(dag_run_id, scope_id, task_id, terminal_id=terminal_id)

    async def get_fanout_terminals(self, dag_run_id: ULID, fanout_id: ULID) -> list[ULID]:
        """Return a finished fan-out's collector parents (see ``TaskStateProtocol.get_fanout_terminals``)."""
        return await self.task_state.get_fanout_terminals(dag_run_id, fanout_id)

    async def get_scope_fanout(self, dag_run_id: ULID, scope_id: ULID) -> tuple[ULID, int] | None:
        """Return a scope's fan-out and its open instances (see ``TaskStateProtocol.get_scope_fanout``)."""
        return await self.task_state.get_scope_fanout(dag_run_id, scope_id)

    async def submit_in_scope(
        self,
        tasks: list[Task],
        *,
        registrant: ULID | None,
    ) -> list[Task]:
        """
        Submit tasks that may belong to a fan-out arm, registering them in their scope: ``spawn``.

        Every task spawned inside an arm instance goes through here or ``spawn``: chain
        successors, a router's choice, a router placeholder. Registering in the same
        transaction as the submit is what makes a scope's pending count safe: a successor
        that ran and closed before it was registered would leave a pending entry nothing
        ever removes. *registrant* is the task that spawned them, recorded as having a
        successor so it is not counted as one of the arm's terminals. Tasks with no
        ``scope_id`` -- the top level of a run -- are submitted as-is.
        """
        return await self.spawn(tasks, registrant=registrant) or []

    async def requeue_task(self, task: Task) -> bool:
        """
        Re-enqueue a task that was popped but not yet started (e.g. on CancelledError).

        Compare-and-set from ``SUBMITTED``, the status a popped task is still stored in:
        a task cancelled since the pop stays cancelled instead of going back on its queue.
        Returns whether it was requeued.
        """
        task.set_status(TaskStatus.SUBMITTED)
        return await self.transition(
            task, expected=TaskStatus.SUBMITTED, uow=self._unit_of_work().requeue(task)
        )

    async def reschedule_cron_entries_bulk(self, entries: list[tuple[CronDAGEntry, dt.datetime]]) -> None:
        """
        Reschedule a batch of disabled cron entries to their next run time.

        Uses the cron scheduler's own pipeline when it supports atomic staging;
        falls back to sequential calls otherwise.
        """
        from jobbers.protocols import AtomicCronDAGSchedulerProtocol

        if isinstance(self.cron_dag_scheduler, AtomicCronDAGSchedulerProtocol):
            pipe = self.cron_dag_scheduler.pipeline(transaction=True)
            for entry, run_at in entries:
                next_run_at = croniter(entry.cron_expr, run_at).get_next(dt.datetime)
                self.cron_dag_scheduler.stage_reschedule(pipe, entry.id, next_run_at)
            await pipe.execute()
        else:
            for entry, run_at in entries:
                next_run_at = croniter(entry.cron_expr, run_at).get_next(dt.datetime)
                await self.cron_dag_scheduler.reschedule(entry.id, next_run_at)

    # ── End cross-store coordination methods ─────────────────────────────────

    async def get_queue_config(self, queue: str) -> QueueConfig | None:
        """Return queue config, reading from cache on hit."""
        if queue not in self._queue_config_cache:
            self._queue_config_cache[queue] = await self.routing.get_queue_config(queue)
        return self._queue_config_cache.get(queue)

    def invalidate_queue_config(self, queue: str) -> None:
        self._queue_config_cache.pop(queue, None)

    def invalidate_all_queue_config(self) -> None:
        self._queue_config_cache.clear()

    async def get_config_version(self) -> ULID | None:
        return await self.routing_notifications.get_config_version()

    async def bump_config_version(self) -> None:
        """
        Publish a local config change, and adopt the version it wrote.

        Order matters. Writing first and *then* clearing means a concurrent writer's
        change cannot be lost: either its `SET` came before ours (and the clear below
        drops whatever we cached of it) or after (and our adopted ULID no longer matches
        the key, so the next poll clears again). Checking for staleness before the write
        instead -- as this used to -- leaves a window where the other writer's `SET` lands
        between the check and ours, after which we hold our own ULID and never notice it.

        The clear is unconditional rather than targeted. The caller has already
        invalidated the document it touched, but it cannot know what else moved, and a
        writer re-reading its own config docs costs one lazy refill per queue name --
        exactly what every other replica already pays on its next poll.

        Recording the version we wrote is what stops a writer from counting a
        `config_refreshes` on its next poll purely because it was the process that moved
        the key.
        """
        version = await self.routing_notifications.bump_config_version()
        self.invalidate_all_queue_config()
        self._config_version = version

    async def refresh_config_if_stale(self, min_interval: float | None = None) -> bool:
        """
        Drop cached queue config when another process has changed it.

        Every process caches queue config documents indefinitely, and a write only
        invalidates the cache of the process that served it. Without this poll a config
        change reaches workers (which call this once per iteration) but never a second
        Manager replica, so the change appears to need a restart.

        The check is throttled to *min_interval* seconds (default ``CONFIG_POLL_INTERVAL``)
        so it can sit on the submit path: at most one extra read per interval per process.
        Pass ``0`` to force a check, as ``TaskGenerator`` does.

        Returns True when the caches were dropped.
        """
        interval = CONFIG_POLL_INTERVAL if min_interval is None else min_interval
        now = time.monotonic()
        if interval and self._config_checked_at is not None and now - self._config_checked_at < interval:
            return False
        self._config_checked_at = now
        version = await self.get_config_version()
        if version == self._config_version:
            return False
        # Clearing the cache is also what expires a negative (None) entry cached for a
        # queue that has since been created -- the failure mode validation depends on.
        self._config_version = version
        self.invalidate_all_queue_config()
        config_refreshes.add(1)
        logger.info("Config caches invalidated at version %s", version)
        return True

    async def bump_refresh_tag(self, role: str) -> str:
        return await self.routing_notifications.bump_refresh_tag(role)

    async def bump_refresh_tags_for_queue(self, queue_name: str) -> None:
        roles = await self.routing.get_roles_for_queue(queue_name)
        for role in roles:
            await self.routing_notifications.bump_refresh_tag(role)

    async def save_queue_config(self, queue_config: QueueConfig) -> None:
        """Save queue config, invalidate local cache, and signal every other process."""
        await self.routing.save_queue_config(queue_config)
        self.invalidate_queue_config(queue_config.name)
        await self.bump_config_version()
        await self.bump_refresh_tags_for_queue(queue_config.name)

    async def create_queue_config(self, queue_config: QueueConfig) -> bool:
        """Atomically create a new queue config. Returns False if the name already exists."""
        created = await self.routing.create_queue_config(queue_config)
        if created:
            self.invalidate_queue_config(queue_config.name)
            # A new queue bumps the version because other processes may hold a negative
            # lookup for this name -- e.g. a routing rule was pointed at the queue before
            # it existed, so validation probed it and cached None.
            await self.bump_config_version()
        return created

    async def unpolled_queue_warning(self, queue_name: str) -> str | None:
        """
        Return a warning if no role holds *queue_name*, else ``None``.

        A queue in no role accepts submissions and nothing ever takes them, and the
        Scheduler, which promotes due tasks only for its own role's queues, never
        dispatches its scheduled tasks or retries either. Not an error: a new queue is
        normally created first and added to a role next.
        """
        if await self.routing.get_roles_for_queue(queue_name):
            return None
        message = (
            f"No role holds queue {queue_name!r}, so no worker polls it: tasks submitted to it "
            "wait, and its scheduled tasks and retries are never dispatched, until a role "
            "that a worker runs includes it."
        )
        logger.warning(message)
        return message

    async def ensure_default_queue(self) -> None:
        """
        Create the ``default`` queue, and a ``default`` role polling it, if either is missing.

        Called at Manager and Worker startup. Both creates are atomic and refuse to replace
        what exists, so concurrent startups are safe and an edited ``default`` queue or
        role (other limits, other queues) is left as it is. A deleted one comes back on the
        next startup. The static backend is read-only and ships its own defaults: its
        config file decides, and nothing is created.
        """
        try:
            if await self.create_queue_config(QueueConfig(name=DEFAULT_QUEUE)):
                logger.info("Created the %r queue", DEFAULT_QUEUE)
            if await self.create_role(DEFAULT_ROLE, {DEFAULT_QUEUE}):
                logger.info("Created the %r role", DEFAULT_ROLE)
        except RoutingBackendReadOnlyError:
            return

    async def get_queues(self, role: str) -> set[str]:
        """Return the set of queues assigned to a role."""
        return await self.routing.get_queues(role)

    async def get_queue_limits(self, queues: set[str]) -> dict[str, int | None]:
        """Return per-queue max_concurrent limits, reusing the queue-config cache."""
        results = await asyncio.gather(*(self.get_queue_config(q) for q in queues))
        return {q: (cfg.max_concurrent if cfg else None) for q, cfg in zip(queues, results)}

    async def get_all_queues(self) -> list[str]:
        """Return the list of all configured queue names."""
        return await self.routing.get_all_queues()

    async def get_all_roles(self) -> list[str]:
        return await self.routing.get_all_roles()

    async def save_role(self, role: str, queues_set: set[str]) -> None:
        await self.routing.save_role(role, queues_set)
        await self.routing_notifications.bump_refresh_tag(role)

    async def create_role(self, role: str, queues_set: set[str]) -> bool:
        """Atomically create a new role. Returns False if the role already exists."""
        created = await self.routing.create_role(role, queues_set)
        if created:
            await self.routing_notifications.bump_refresh_tag(role)
        return created

    async def queue_work_remaining(self, queue_name: str) -> list[str]:
        """
        Name what still holds work for *queue_name*: any of ``queued``, ``running``, ``scheduled``.

        Checked before deleting a queue (``DELETE /queues/{name}`` refuses unless forced).
        Each would be stranded by the delete: queued tasks are never popped, a running
        task's retry lands in the deleted queue, and scheduled tasks vanish from every view
        that enumerates configured queues -- the Scheduler, ``/scheduled-tasks`` and
        ``recover_orphans``. Dead-lettered tasks are not counted: they wait for a decision
        and are not dispatched on their own.
        """
        remaining: list[str] = []
        if await self.task_state.get_all_tasks(
            TaskPagination(queue=queue_name, status=TaskStatus.SUBMITTED, limit=1)
        ):
            remaining.append("queued")
        # Running means holding a heartbeat entry, as /active-tasks reports it. Plain Redis
        # cannot list STARTED tasks by status: its task listing reads the queue's set.
        if await self.task_state.get_active_tasks({queue_name}):
            remaining.append("running")
        if queue_name in await self.task_scheduler.scheduled_queues():
            remaining.append("scheduled")
        return remaining

    async def stranded_scheduled_queues(self) -> set[str]:
        """
        Return queues holding scheduled tasks that no longer exist.

        Those tasks are never dispatched: the Scheduler finds work by configured queue.
        Recreating the queue (and putting it in a role) makes them visible again.
        """
        return await self.task_scheduler.scheduled_queues() - set(await self.get_all_queues())

    async def delete_queue(self, queue_name: str) -> None:
        # Invalidate *after* the delete, not before: a concurrent `get_queue_config` on
        # this replica between a pre-delete invalidation and the delete itself would
        # re-cache the doomed queue, and nothing afterwards would evict it. The
        # `bump_config_version` clear below is what actually guarantees eviction here;
        # the targeted call is kept so the local cache is correct even if the bump fails.
        affected_roles = await self.routing.delete_queue(queue_name)
        self.invalidate_queue_config(queue_name)
        await self.bump_config_version()
        for role in affected_roles:
            await self.routing_notifications.bump_refresh_tag(role)

    async def delete_role(self, role: str) -> None:
        await self.routing.delete_role(role)

    async def submit_task(self, task: Task) -> Task:
        """
        Submit a new task to its queue, respecting rate limiting; return the task as stored.

        Creating a task never overwrites one: if a task with its id exists (a client
        retrying a request, or reusing an id) nothing is written and the stored task is
        returned as it is. Raises TaskRateLimitedError if the queue's rate limiter rejects
        the submission; the task's status is reverted to its pre-call value in that case.
        """
        # The one place every submit reads queue config, so it is where the (throttled)
        # staleness check belongs: a capacity or rate-limit edit must not wait for a
        # restart to take effect on another Manager replica.
        await self.refresh_config_if_stale()
        queue_config = await self.get_queue_config(task.queue)
        is_rate_limited = _is_rate_limited(queue_config)
        previous_status = task.status
        # Must precede submit: sets submitted_at, which the adapters assert is present.
        task.set_status(TaskStatus.SUBMITTED)
        try:
            if is_rate_limited:
                assert queue_config is not None  # noqa: S101
                accepted = await self.task_submit.submit_rate_limited_task(
                    task=task, queue_config=queue_config
                )
            else:
                accepted = await self.task_submit.submit_task(task=task)
        except TaskAlreadyExistsError:
            task.status = previous_status
            return await self._existing(task)
        if not accepted:
            task.status = previous_status
            raise TaskRateLimitedError(
                f"Queue '{task.queue}' rate limit exceeded; task {task.id} was not submitted."
            )
        return task

    async def init_fan_in(
        self, dag_run_id: ULID, fan_in_key: str, predecessor_ids: set[ULID], ttl: int | None = None
    ) -> None:
        await self.task_state.init_fan_in(dag_run_id, fan_in_key, predecessor_ids, ttl)

    async def add_cron_dag(self, entry: CronDAGEntry) -> None:
        """
        Register a new (or replace an existing) cron DAG entry and schedule its first run.

        The first run is computed from ``entry.cron_expr`` relative to now.
        If an entry with the same ``id`` already exists it is overwritten and
        its schedule is reset.
        """
        now = dt.datetime.now(dt.UTC)
        first_run_at = croniter(entry.cron_expr, now).get_next(dt.datetime)
        await self.cron_dag_scheduler.add(entry, first_run_at)
        logger.info(
            "Cron DAG entry '%s' (%s) registered, first run at %s.", entry.name, entry.id, first_run_at
        )

    async def remove_cron_dag(self, cron_id: ULID) -> None:
        """Remove a cron DAG entry from the schedule."""
        await self.cron_dag_scheduler.remove(cron_id)
        logger.info("Cron DAG entry %s removed.", cron_id)

    async def submit_dag(
        self, *roots: DAGNode, name: str, dag_run_id: ULID | None = None
    ) -> tuple[ULID, list[Task]]:
        """
        Initialise fan-in sets and submit all root tasks of a DAG.

        The fan-in sets and every root are written in **one transaction**
        (``spawn``, create-only), so a run is either started whole or not at all: a
        root submitted while another was not would leave a join waiting forever on a
        predecessor that never runs. Writing the sets with the roots also means no
        root can complete and report into a set that does not exist yet.

        `name` is required here — callers must resolve any user-facing default
        (e.g. `jobbers/task_routes.py`'s `submit_dag` route defaults an omitted
        name to `str(dag_run_id)`) before calling this method. `dag_run_id` is an
        optional override so a caller that needs to know the ID in advance (in
        order to build that default) can supply it; every other caller lets this
        method self-generate one exactly as before.

        A DAG naming a queue that does not exist anywhere in it is rejected
        (``UnknownQueueError``) before anything is written.

        A DAG with several roots is rejected (``RateLimitedMultiRootDAGError``) before
        anything is written if any root's queue is rate-limited: a rate limit admits one
        submit at a time, so it could let some through and reject the rest. A single
        root on a rate-limited queue goes through the rate limiter instead (``submit_task``)
        after its fan-in sets; rejected, it raises ``TaskRateLimitedError`` with nothing
        submitted, and its fan-in sets are deleted again: the run never joins the run
        index, so the Cleaner would never find them.
        """
        await self.check_dag_queues(root.to_spec() for root in roots)
        if len(roots) > 1:
            limited = sorted(
                {root.queue for root in roots if _is_rate_limited(await self.get_queue_config(root.queue))}
            )
            if limited:
                raise RateLimitedMultiRootDAGError(
                    f"This DAG has {len(roots)} roots, and rate-limited queue(s) {', '.join(limited)} "
                    "would admit them one at a time: some could run while the rest are rejected. "
                    "Give the DAG a single root task on the rate-limited queue that starts the rest."
                )

        all_fan_ins: dict[str, set[ULID]] = {}
        for root in roots:
            for key, ids in root.fan_in_predecessors().items():
                all_fan_ins.setdefault(key, set()).update(ids)

        dag_run_id = dag_run_id or ULID()
        run_id = dag_run_id
        tasks = [root.to_task(dag_run_id=dag_run_id, dag_run_name=name) for root in roots]

        if len(tasks) == 1 and _is_rate_limited(await self.get_queue_config(tasks[0].queue)):
            (task,) = tasks
            await asyncio.gather(*(self.init_fan_in(run_id, k, ids) for k, ids in all_fan_ins.items()))
            try:
                await self.submit_task(task)
            except TaskRateLimitedError:
                # Refused, not failed: nothing was written for it, so nothing uses its fan-ins.
                await self.task_state.discard_dag_run_fan_ins(run_id)
                raise
            return dag_run_id, tasks

        await self.spawn(tasks, register=False, fan_ins=all_fan_ins)
        return dag_run_id, tasks

    async def check_dag_queues(self, specs: Iterable[DAGTaskSpec]) -> None:
        """
        Raise ``UnknownQueueError`` if any queue the DAGs in *specs* can submit to is missing.

        Used by ``submit_dag``, by the cron-DAG routes when an entry is saved, and by
        cron dispatch, which re-checks because a queue can be deleted after its entry was
        saved. One cached config read per distinct queue.
        """
        await self.refresh_config_if_stale()
        names = sorted(set().union(*(collect_queues(spec) for spec in specs)))
        configs = await asyncio.gather(*(self.get_queue_config(q) for q in names))
        unknown = [q for q, config in zip(names, configs, strict=True) if config is None]
        if unknown:
            raise UnknownQueueError(
                f"Unknown queue(s) {', '.join(unknown)}: no queue with that name exists. Create "
                "it (POST /queues) and add it to a role that a worker runs before submitting this "
                "DAG; a queue no role holds is never polled either."
            )

    async def list_dag_runs(self, pagination: DAGRunPagination) -> tuple[list[DAGRunSummary], int]:
        """Return a paginated list of DAG runs ordered by submission time."""
        return await self.task_state.get_dag_runs(pagination)

    async def get_dag_run(self, dag_run_id: ULID) -> DAGRunDetail | None:
        """Return details for a DAG run, or None if not found."""
        return await self.task_state.get_dag_run(dag_run_id)

    async def finalize_dag_run_task(self, task: Task) -> None:
        """
        Record *task*'s terminal outcome, close it out of its run's pending set, and sweep.

        This is the single entry point TaskProcessor calls per DAG-task completion
        (any terminal status). It owns the ordering between the two steps so callers
        don't have to reproduce it: record_dag_run_task_terminal's recompute
        unconditionally rewrites status to running/partial_failure/failed (never
        complete), so running it *after* the close that marks the run complete on its
        last task would immediately clobber that 'complete' write back to a
        non-terminal status. Recording first for every task, and closing afterwards,
        means the 'complete' write is always the last one to happen for a given task
        — and since pending only reaches zero
        once every sibling's own close has already run (each preceded by its own
        record call, in-order within that sibling's coroutine), every sibling's
        record call is guaranteed to have already posted by the time the run's
        pending count reaches zero, regardless of how concurrent completions
        interleave.

        A DAG task in a stuck status (``TaskStatus.stuck_statuses()`` — FAILED,
        STALLED, CANCELLED, DROPPED or CONTINUATION_FAILED) never closes out of the pending counter: such
        a task never calls ``generate_callbacks()``, so its ``FanInCallback``/
        ``DynamicFanOutCallback`` never fires and the DAG can't complete on its own.
        Leaving the counter open preserves the run's fan-in tracking and sibling task
        records for a resume instead of sweeping them away.

        The save, the outcome and the close are one transaction.
        """
        assert task.dag_run_id is not None  # noqa: S101
        if task.status in TaskStatus.stuck_statuses():
            # Recorded by the status write itself (transition), and only if it applied.
            return
        # The close is the end of the task's post-processing: clear the marker that says
        # it has not finished, which the Cleaner's frozen-continuation check looks for
        # (see clean(frozen_continuation_age=...)). Saved with the close, and only if the
        # task is still stored COMPLETED: if the Cleaner already marked it
        # CONTINUATION_FAILED, that verdict stands and a resume redoes what is missing.
        task.continuation_pending = False
        task.pending_fanout = None
        remaining = await self._record_terminal_and_close_atomic(task)
        if remaining is None:
            self._report_close_lost(task)
            return
        await self._finish_dag_run_if_terminal(task, remaining)

    def _report_close_lost(self, task: Task) -> None:
        logger.warning(
            "Task %s finished its post-processing after the Cleaner marked it CONTINUATION_FAILED; "
            "leaving it for a resume, which redoes only what is missing.",
            task.id,
        )
        tasks_completed_after_stale.add(1, {"queue": task.queue, "task": task.name})

    async def _record_terminal_and_close_atomic(self, task: Task) -> int | None:
        """
        Save the task, record its 'completed' outcome and close it out of its run, in one transaction.

        Only called from finalize_dag_run_task for non-stuck tasks, so the outcome is
        always 'completed' here. The save is a compare-and-set on COMPLETED; returns the
        run's remaining pending count, or None if the task is no longer stored COMPLETED
        (the Cleaner marked it CONTINUATION_FAILED), in which case nothing was written.
        """
        assert task.dag_run_id is not None  # noqa: S101
        dag_run = self._atomic_dag_run
        dag_run_id = task.dag_run_id

        def _stage(pipe: TransactionHandle) -> None:
            dag_run.stage_record_dag_run_task_terminal(pipe, dag_run_id, task.id, "completed")
            dag_run.stage_close_dag_run_task(pipe, dag_run_id, task.id)

        results = await self._atomic_state.atomic_save_if_status_results(task, TaskStatus.COMPLETED, _stage)
        if results is None:
            return None
        close_result = cast("list[int]", results[-1])
        return int(close_result[1])

    async def record_terminal_task(self, task: Task, *, dead_letter: bool = True) -> None:
        """
        Persist a task that was created already in a terminal status and never submitted.

        The router placeholder is the only such task. Going through the normal submit path
        is not an option (it is terminal before it exists), but ``save_task`` alone is not
        enough either: DAG-run membership is a side effect of *enqueueing*, so a
        save-only task would be absent from ``get_dag_run``'s task list and therefore
        invisible to ``can_resume_dag_run`` -- which is exactly the mechanism it needs.
        Hence the explicit ``register_dag_run_task``.

        A stuck task stays pending (matching ``finalize_dag_run_task``, which deliberately
        never closes one, so the run remains resumable); a non-stuck one is registered
        already closed. Note the caller is responsible for ordering: closing a task can
        drive the run's pending count to zero and sweep it, so anything that must already
        be pending has to be submitted first.

        **One transaction.** The record, run membership and run outcome are not
        independent: a record without the membership write is the
        invisible-to-``can_resume_dag_run`` task this method exists to avoid, and
        membership without the outcome leaves the run reporting ``running`` with a stuck
        task sitting in it. The DLQ entry joins the transaction when the DLQ shares the
        task state's connection, and follows the commit otherwise.
        """
        stuck = task.status in TaskStatus.stuck_statuses()
        now = task.completed_at or dt.datetime.now(dt.UTC)
        needs_dlq = bool(
            dead_letter
            and stuck
            and task.task_config
            and task.task_config.dead_letter_policy == DeadLetterPolicy.SAVE
        )
        uow = self._unit_of_work()
        self._stage_terminal_record(uow, task, stuck=stuck)
        if needs_dlq:
            uow.dlq_add(task, now)
        await uow.commit()

        if needs_dlq:
            logger.info("Task %s sent to dead letter queue.", task.id)
            tasks_dead_lettered.add(1, {"queue": task.queue, "task": task.name, "version": task.version})

    def _stage_terminal_record(self, uow: _UnitOfWork, task: Task, *, stuck: bool) -> None:
        """Stage a terminal task's record, its run membership (pending if stuck) and its run outcome."""
        state, dag_run = self._atomic_state, self._atomic_dag_run
        uow.save_record(task)
        dag_run_id = task.dag_run_id
        if dag_run_id is None:
            return
        outcome: DagRunOutcome = "failed" if stuck else "completed"
        uow.state(lambda pipe: state.stage_register_dag_run_task(pipe, dag_run_id, task.id, closed=not stuck))
        uow.state(lambda pipe: dag_run.stage_record_dag_run_task_terminal(pipe, dag_run_id, task.id, outcome))

    async def is_dag_run_cancelling(self, dag_run_id: ULID) -> bool:
        """Cheap check: has cancellation been requested for this run."""
        return await self.task_state.is_dag_run_cancelling(dag_run_id)

    async def sweep_dag_run(self, dag_run_id: ULID, *, fallback_task: Task | None = None) -> None:
        """
        Delete every task in a now-fully-terminal DAG run whose config says to clean up.

        If the run's index is orphaned (already swept, e.g. by the age-based
        ``clean_dag_runs`` purge racing this call), fall back to applying
        *fallback_task*'s own ``cleanup_on`` policy to just that task.

        **Precondition:** callers must only pass *fallback_task* once they have
        independently confirmed the run is fully terminal (e.g. ``close_dag_run_task``
        just returned a remaining count of 0 for it). This method does not — and, once
        the run's index is orphaned, cannot — re-verify that on its own; passing
        *fallback_task* for a run that still has siblings in flight would delete a
        task those siblings may still depend on (e.g. via ``parent_results()``).
        The only production caller, ``_finish_dag_run_if_terminal`` (via either
        ``close_dag_run_task_and_sweep`` or ``finalize_dag_run_task``'s pipelined
        path), already guarantees this.
        """
        run = await self.get_dag_run(dag_run_id)
        if run is None:
            if fallback_task is not None:
                cfg = registry.get_task_config(fallback_task.name, fallback_task.version)
                if cfg and cfg.cleanup_on and fallback_task.status in cfg.cleanup_on:
                    await self.delete_task(fallback_task)
            return

        sibling_tasks = await self.task_state.get_tasks_bulk(run.task_ids)
        to_delete: list[Task] = []
        for sibling in sibling_tasks:
            if sibling is None:
                continue
            cfg = registry.get_task_config(sibling.name, sibling.version)
            if cfg and cfg.cleanup_on and sibling.status in cfg.cleanup_on:
                to_delete.append(sibling)
        if to_delete:
            await asyncio.gather(*(self.delete_task(t) for t in to_delete))

    async def _finish_dag_run_if_terminal(self, task: Task, remaining: int) -> None:
        """
        Sweep the run's task records once *remaining* hits 0.

        *remaining* comes from close_dag_run_task, staged or not. The close that left
        nothing pending already marked the run ``complete`` itself (gated on the run
        having no failed task), in the same script or transaction, so a worker that dies
        here leaves a finished run, only unswept; the Cleaner's ``clean_dag_runs``
        deletes it in time.
        """
        assert task.dag_run_id is not None  # noqa: S101
        if remaining != 0:
            # >0: DAG still in flight, the last task to close will trigger the sweep.
            # -1: already closed (duplicate call) or the run's pending entry expired/was
            # swept — either way, do not re-trigger the sweep from here.
            return
        await self.sweep_dag_run(task.dag_run_id, fallback_task=task)

    async def delete_task(self, task: Task) -> None:
        """Delete a task record and remove it from all indexes."""
        await self.task_state.delete_task(task)

    async def refresh_task_heartbeat(self, task: Task) -> None:
        """Refresh a running task's heartbeat lease to now; a no-op once the lease is gone."""
        task.heartbeat_at = dt.datetime.now(dt.UTC)
        await self.task_state.refresh_task_heartbeat(task)

    async def get_active_tasks(self, queues: set[str]) -> list[Task]:
        """Return all tasks currently present in any heartbeat sorted set."""
        return await self.task_state.get_active_tasks(queues)


class SubmissionRateLimiter:
    """Concurrency guard: filters task queues down to those below their max_concurrent limit."""

    def __init__(self, get_queue_config: Callable[[str], Awaitable[QueueConfig | None]]) -> None:
        self._get_queue_config = get_queue_config
        # Advances once per call, so queues of equal priority take turns at the front.
        self._turn = 0

    async def concurrency_limits(
        self, task_queues: Collection[str], current_tasks_by_queue: dict[str, set[ULID]]
    ) -> list[str]:
        """
        Return the queues a worker may pop from now, in the order to try them.

        A queue is left out while it is paused or at its ``max_concurrent``. The rest are
        ordered by ``QueueConfig.priority``, highest first. Queues of equal priority are
        rotated by one place per call, so over successive pops each gets a turn first;
        sorting by name before rotating keeps the rotation stable whatever order the
        caller's collection iterates in. A queue with no stored config ranks at priority 0.
        """
        tiers: dict[int, list[str]] = defaultdict(list)
        queues = sorted(set(task_queues))
        configs = await asyncio.gather(*(self._get_queue_config(q) for q in queues))
        for queue, config in zip(queues, configs, strict=True):
            if config and config.paused:
                continue  # held: nothing is taken from a paused queue (QueueConfig.paused)
            # Deliberately truthy, not `is not None`: max_concurrent=0 means unlimited,
            # same as None -- see QueueConfig.max_concurrent's docstring.
            if (
                config
                and config.max_concurrent
                and len(current_tasks_by_queue[queue]) >= config.max_concurrent
            ):
                continue
            tiers[config.priority if config else 0].append(queue)

        turn = self._turn
        self._turn += 1
        ordered: list[str] = []
        for priority in sorted(tiers, reverse=True):
            tier = tiers[priority]
            shift = turn % len(tier)
            ordered.extend(tier[shift:] + tier[:shift])
        return ordered
