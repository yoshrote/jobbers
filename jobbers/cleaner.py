"""
The Cleaner's work: repairs nothing else would make, upkeep, and resets for development.

``Cleaner(state_manager).run(CleanerOptions(...))`` is what ``jobbers_cleaner`` runs;
each option is one of its command-line flags. Each repair finds tasks that something
should have moved on and nothing will, and moves each with a guarded ``transition``: a
live worker whose own write lands first wins, and the check leaves that task alone.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import logging
from dataclasses import dataclass, fields
from typing import TYPE_CHECKING, Any, TypeVar

from opentelemetry import metrics

from jobbers.models.saga import PendingSagaWrite, SagaWrite
from jobbers.models.task import TaskPagination
from jobbers.models.task_config import DeadLetterPolicy
from jobbers.models.task_status import TaskStatus
from jobbers.state_manager import tasks_dead_lettered

if TYPE_CHECKING:
    from argparse import Namespace
    from collections.abc import Awaitable, Callable, Coroutine, Iterable

    from ulid import ULID

    from jobbers.models.task import Task
    from jobbers.state_manager import StateManager

logger = logging.getLogger(__name__)
meter = metrics.get_meter(__name__)
frozen_continuations_marked = meter.create_counter("frozen_continuations_marked", unit="1")
unclaimed_tasks_requeued = meter.create_counter("unclaimed_tasks_requeued", unit="1")
saga_writes_redone = meter.create_counter("saga_writes_redone", unit="1")
stale_cancellations_published = meter.create_counter("stale_cancellations_published", unit="1")


class CleanerError(Exception):
    """
    Raised at the end of a Cleaner pass in which a check, or a repair of one candidate, failed.

    Each failure was logged with its traceback when it happened, and every other check
    and candidate still ran: one bad record does not stop the rest of the pass, and the
    process still exits non-zero so the scheduler running it sees the failure.
    """


_T = TypeVar("_T")


def _same_submission(read: Task) -> Callable[[Task], bool]:
    """Guard a write on the stored task still carrying the ``submitted_at`` of *read*."""
    seen = read.submitted_at

    def _check(stored: Task) -> bool:
        return stored.submitted_at == seen

    return _check


@dataclass(frozen=True)
class CleanerOptions:
    """
    What one Cleaner pass does; every option is off by default.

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

    ``cancel_queued_tasks`` empties every queue through ``Cleaner.cancel_queued_tasks``,
    for developer environments. It runs before the other operations, so a later
    ``completed_task_age`` sweep in the same pass sees the cancellations.
    ``clear_scheduled_and_dlq`` does the same for scheduled tasks, through
    ``Cleaner.clear_scheduled_and_dlq``, and also empties the dead letter queue.

    ``report_stranded_scheduled`` changes nothing: it logs a warning for every queue
    that holds scheduled tasks but no longer exists (``stranded_scheduled_queues``).
    """

    rate_limit_age: dt.timedelta | None = None
    stale_time: dt.timedelta | None = None
    dlq_age: dt.timedelta | None = None
    completed_task_age: dt.timedelta | None = None
    recover_orphaned_scheduled: bool = False
    drop_stale_indexes: bool = False
    clean_orphaned_dlq: bool = False
    sweep_in_progress_dag_runs: bool = False
    cancel_queued_tasks: bool = False
    clear_scheduled_and_dlq: bool = False
    report_stranded_scheduled: bool = False
    frozen_continuation_age: dt.timedelta | None = None
    unclaimed_task_age: dt.timedelta | None = None
    saga_write_age: dt.timedelta | None = None

    @classmethod
    def from_args(cls, args: Namespace) -> CleanerOptions:
        """Read the options from ``jobbers_cleaner``'s parsed command line, whose flags share their names."""
        return cls(**{f.name: getattr(args, f.name) for f in fields(cls)})


class Cleaner:
    """One Cleaner over a ``StateManager``'s stores, writing through its guarded transitions."""

    def __init__(self, sm: StateManager) -> None:
        self.sm = sm

    async def run(self, options: CleanerOptions) -> None:
        """
        Do one pass: the resets first, then every enabled repair and upkeep step, concurrently.

        A step that fails is logged and the others still run; the pass then raises
        ``CleanerError``.
        """
        o = options
        now = dt.datetime.now(dt.UTC)
        queues = set(await self.sm.get_all_queues())
        failed: list[str] = []

        async def _step(name: str, op: Coroutine[Any, Any, object]) -> None:
            try:
                await op
            except Exception:
                logger.exception("Cleaner step %s failed; the rest of the pass carries on.", name)
                failed.append(name)

        if o.report_stranded_scheduled:
            await _step("report_stranded_scheduled", self._report_stranded_scheduled())
        if o.cancel_queued_tasks:
            await _step("cancel_queued_tasks", self.cancel_queued_tasks(queues))
        if o.clear_scheduled_and_dlq:
            await _step("clear_scheduled_and_dlq", self.clear_scheduled_and_dlq(queues, now))

        ops: list[Coroutine[Any, Any, object]] = []
        if o.drop_stale_indexes:
            ops.append(self._drop_stale_indexes())
        if o.clean_orphaned_dlq:
            ops.append(self._clean_orphaned_dlq())
        if o.rate_limit_age:
            ops.append(self.sm.task_submit.clean_rate_limiter(queues, now, o.rate_limit_age))
        if o.dlq_age:
            ops.append(self.sm.dead_queue.clean(now - o.dlq_age))
        if o.completed_task_age:
            ops.append(self.sm.task_state.clean_terminal_tasks(now, o.completed_task_age))
            ops.append(self._clean_dag_runs(now, o.completed_task_age, o.sweep_in_progress_dag_runs))
        if o.recover_orphaned_scheduled:
            ops.append(self.sm.task_scheduler.recover_orphans(now))
        if o.frozen_continuation_age:
            ops.append(self._mark_frozen_continuations(now - o.frozen_continuation_age))
        if o.unclaimed_task_age:
            ops.append(self._requeue_unclaimed_tasks(queues, now - o.unclaimed_task_age))
        if o.saga_write_age:
            ops.append(self._redo_saga_writes(now - o.saga_write_age))
        if o.stale_time:
            ops.append(self._mark_stalled_tasks(queues, o.stale_time, now))
        await asyncio.gather(*(_step(op.__qualname__, op) for op in ops))
        if failed:
            raise CleanerError(f"Cleaner steps failed: {', '.join(sorted(failed))}; see the log for each.")

    async def _report_stranded_scheduled(self) -> None:
        for stranded in sorted(await self.stranded_scheduled_queues()):
            logger.warning(
                "Queue %r was deleted but still holds scheduled tasks, which will never be "
                "dispatched; recreate the queue and add it to a role to release them.",
                stranded,
            )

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

        uow = self.sm._unit_of_work()
        if needs_dlq:
            uow.dlq_add(task, now)
        return await self.sm.transition(
            task, expected=TaskStatus.STARTED, uow=uow, require=_same_heartbeat, with_heartbeat=True
        )

    @staticmethod
    async def _repair_each(found: Iterable[_T], repair: Callable[[_T], Awaitable[_T | None]]) -> list[_T]:
        """
        Apply *repair* to each item a Cleaner check found, concurrently; return the ones written.

        *repair* makes the guarded write for one stored task (or recorded write) and returns
        it as written, or None if its guard lost (something else moved the task on first,
        and that stands). A repair that raises is logged and the others still apply; the
        check then raises ``CleanerError``, so a bad record shows as a failed pass rather
        than stopping every repair queued behind it.
        """
        items = list(found)
        results = await asyncio.gather(*(repair(t) for t in items), return_exceptions=True)
        written: list[_T] = []
        errors = 0
        for item, result in zip(items, results, strict=True):
            if isinstance(result, BaseException):
                if not isinstance(result, Exception):
                    raise result  # a cancellation (or exit) is not a failed repair
                errors += 1
                logger.error(
                    "Cleaner could not repair %s %s.",
                    type(item).__name__,
                    getattr(item, "id", None) or getattr(item, "task_id", None),
                    exc_info=result,
                )
            elif result is not None:
                written.append(result)
        if errors:
            raise CleanerError(f"{errors} of {len(items)} repairs failed")
        return written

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
            async for task in self.sm.task_state.get_stale_tasks(queues, stale_time)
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
            await self.sm.cancellation_bus.publish_stale_cancellation(task.id)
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
        scheduled = await self.sm.task_state.clean_dag_runs(
            now, max_age, include_in_progress=include_in_progress
        )
        for task_id, queue in scheduled:
            await self.sm.task_scheduler.remove(task_id, queue)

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
            applied = await self.sm.transition(
                task,
                expected=TaskStatus.SUBMITTED,
                uow=self.sm._unit_of_work().requeue(task),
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

        found = await self.sm.task_state.get_unqueued_submitted_tasks(queues, submitted_before)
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
            applied = await self.sm._save_failure(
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

        found = await self.sm.task_state.get_frozen_continuations(completed_before)
        return len(await self._repair_each(found, _mark))

    async def _redo_saga_writes(self, recorded_before: dt.datetime) -> int:
        """
        Redo each scheduler or DLQ add recorded before the cutoff and never cleared; return how many.

        Only a store on another datastore than the task state is written after the commit
        (``UnitOfWork``), and only those writes are recorded. Each is redone from the
        stored task, and only while the task is still where the write left it: a scheduler
        add while it is ``SCHEDULED``, a DLQ add while it is stuck. Both adds overwrite, so
        redoing one that did run (its clear was lost) changes nothing. A redo racing the
        task moving on is harmless too: a scheduler entry for a task no longer
        ``SCHEDULED`` loses its dispatch's compare-and-set and is dropped, and a DLQ entry
        for one no longer stuck is removed by a DLQ resubmit. A later write of the same
        kind for the task replaces the record, so the one read here is always its latest.
        """

        async def _redo(write: PendingSagaWrite) -> PendingSagaWrite | None:
            stored = await self.sm.task_state.get_task(write.task_id)
            redone = False
            if stored is None:
                pass  # deleted since: nothing to point at
            elif write.kind == SagaWrite.SCHEDULER_ADD and stored.status == TaskStatus.SCHEDULED:
                await self.sm.task_scheduler.add(stored, write.at)
                redone = True
            elif write.kind == SagaWrite.DLQ_ADD and stored.status in TaskStatus.stuck_statuses():
                await self.sm.dead_queue.add_to_dlq(stored, write.at)
                redone = True
            await self.sm.task_state.clear_saga_write(write)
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
            w for kind in SagaWrite for w in await self.sm.task_state.get_saga_writes(kind, recorded_before)
        ]
        return len(await self._repair_each(found, _redo))

    async def _drop_stale_indexes(self) -> None:
        """Drop RediSearch indexes from older schema generations across all adapters."""
        dropped = []
        for names in await asyncio.gather(
            self.sm.routing.drop_stale_indexes(),
            self.sm.task_state.drop_stale_indexes(),
            self.sm.dead_queue.drop_stale_indexes(),
        ):
            dropped.extend(names)
        if dropped:
            logger.info("Dropped stale RediSearch indexes: %s", dropped)

    async def _clean_orphaned_dlq(self) -> None:
        """Remove DLQ index entries whose task blob no longer exists (Redis/RedisJSON only)."""
        removed = await self.sm.dead_queue.clean_orphaned_entries()
        if removed:
            logger.info("Removed %d orphaned DLQ entries", removed)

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
                page = await self.sm.task_state.get_all_tasks(
                    TaskPagination(queue=queue, status=TaskStatus.SUBMITTED, limit=100)
                )
                # A page of only ids already handled means the backend can't see past them
                # (a saga-mode queue entry outlives its CANCELLED save); stop rather than spin.
                fresh = [t for t in page if t.id not in seen and t.status == TaskStatus.SUBMITTED]
                if not fresh:
                    break
                seen.update(t.id for t in fresh)
                cancelled += len((await self.sm._cancel_unstarted(fresh))[0])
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
                page = await self.sm.task_scheduler.get_by_filter(
                    queue=queue, task_name=None, task_version=None, limit=100, start_after=None
                )
                fresh = [t for t, _ in page if t.id not in seen]
                if not fresh:
                    break
                seen.update(t.id for t in fresh)
                current = await self.sm.task_state.get_tasks_bulk([t.id for t in fresh])
                scheduled = [t for t in current if t is not None and t.status == TaskStatus.SCHEDULED]
                scheduled_ids = {t.id for t in scheduled}
                for entry in fresh:
                    if entry.id not in scheduled_ids:
                        await self.sm.task_scheduler.remove(entry.id, queue)
                cancelled += len((await self.sm._cancel_unstarted(scheduled))[0])
        await self.sm.dead_queue.clean(now)
        logger.info("Cancelled %d scheduled tasks and cleared the dead letter queue", cancelled)
        return cancelled

    async def stranded_scheduled_queues(self) -> set[str]:
        """
        Return queues holding scheduled tasks that no longer exist.

        Those tasks are never dispatched: the Scheduler finds work by configured queue.
        Recreating the queue (and putting it in a role) makes them visible again.
        """
        return await self.sm.task_scheduler.scheduled_queues() - set(await self.sm.get_all_queues())
