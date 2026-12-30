"""
The writes that accompany one change to task state, and the one place each is routed.

``StateManager`` builds one per change (``_unit_of_work``) and commits it, alone or behind
``transition``'s compare-and-set. Whether a write to another store joins the task state's
transaction or follows its commit is decided here, from the choice ``StateManager`` made
per store at construction, and nowhere else.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from jobbers.models.saga import PendingSagaWrite, SagaWrite

if TYPE_CHECKING:
    import datetime as dt
    from collections.abc import Awaitable, Callable

    from ulid import ULID

    from jobbers.models.task import Task
    from jobbers.protocols import TransactionHandle
    from jobbers.state_manager import StateManager


class UnitOfWork:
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
    ) -> UnitOfWork:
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

    def dlq_add(self, task: Task, now: dt.datetime) -> UnitOfWork:
        dlq = self._sm._atomic_dlq
        return self._add(
            (lambda pipe: dlq.stage_add(pipe, task, now)) if dlq is not None else None,
            lambda: self._sm.dead_queue.add_to_dlq(task, now),
            PendingSagaWrite.new(SagaWrite.DLQ_ADD, task.id, now),
        )

    def dlq_remove(self, task: Task) -> UnitOfWork:
        dlq = self._sm._atomic_dlq
        return self._add(
            (lambda pipe: dlq.stage_remove(pipe, task.id, task.queue, task.name))
            if dlq is not None
            else None,
            lambda: self._sm.dead_queue.remove_from_dlq(task.id, task.queue, task.name),
        )

    def scheduler_add(self, task: Task, run_at: dt.datetime) -> UnitOfWork:
        scheduler = self._sm._atomic_scheduler
        return self._add(
            (lambda pipe: scheduler.stage_add(pipe, task, run_at)) if scheduler is not None else None,
            lambda: self._sm.task_scheduler.add(task, run_at),
            PendingSagaWrite.new(SagaWrite.SCHEDULER_ADD, task.id, run_at),
        )

    def scheduler_remove(self, task: Task) -> UnitOfWork:
        scheduler = self._sm._atomic_scheduler
        return self._add(
            (lambda pipe: scheduler.stage_remove(pipe, task.id, task.queue))
            if scheduler is not None
            else None,
            lambda: self._sm.task_scheduler.remove(task.id, task.queue),
        )

    def state(self, op: Callable[[TransactionHandle], None]) -> UnitOfWork:
        """Stage a task-state write: always in the transaction."""
        self._staged.append(op)
        return self

    def save_record(self, task: Task) -> UnitOfWork:
        state = self._sm._atomic_state
        return self.state(lambda pipe: state.stage_save(pipe, task))

    def submit(self, task: Task) -> UnitOfWork:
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

    def remove_from_queue(self, task: Task) -> UnitOfWork:
        """
        Take the task's queue entry away, if the queue shares the transaction.

        Otherwise it is left: a queue entry left behind is harmless, because the worker
        that pops it fails its claim, a compare-and-set from ``SUBMITTED``, and drops it.
        """
        state = self._sm._atomic_state
        if self._sm._queue_shared:
            self.state(lambda pipe: state.stage_remove_from_queue(pipe, task))
        return self

    def heartbeat(self, task: Task) -> UnitOfWork:
        """Create the task's heartbeat lease (``task.heartbeat_at``): the claim's."""
        state = self._sm._atomic_state
        return self.state(lambda pipe: state.stage_set_heartbeat(pipe, task))

    def remove_heartbeat(self, task: Task) -> UnitOfWork:
        state = self._sm._atomic_state
        return self.state(lambda pipe: state.stage_remove_heartbeat(pipe, task))

    def requeue(self, task: Task, *, reopen_scope: bool = False) -> UnitOfWork:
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
    ) -> UnitOfWork:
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

    def cron_clear_active_run(self, cron_id: ULID) -> UnitOfWork:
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
