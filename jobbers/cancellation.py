"""
A worker's in-flight cancel state: one handle per running task, signalled by broadcast or by poll.

``StateManager.cancels`` holds the worker's ``CancelRegistry``. The task processor
registers each attempt (``cancel_event``), shields it once its function is done
(``shield_from_user_cancel``) and waits on it (``monitor_task_cancellation``); the worker
runs the broadcast listener and the stored-cancel poller. The Manager never uses it.
"""

from __future__ import annotations

import asyncio
import logging
from contextlib import contextmanager
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING

from opentelemetry import metrics

from jobbers.protocols import CancellationKind

if TYPE_CHECKING:
    from collections.abc import Iterator

    from ulid import ULID

    from jobbers.protocols import CancellationBusProtocol, TaskStateProtocol

logger = logging.getLogger(__name__)
meter = metrics.get_meter(__name__)
stored_cancels_found = meter.create_counter("stored_cancels_found", unit="1")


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
    # from then on a cancel cannot interrupt the task, so its outcome stands as it ran and
    # its post-processing runs in full. A user cancel still reaches the monitor, which
    # then cancels the task's DAG run instead (TaskProcessor.monitor_task_cancellation);
    # a DAG cancel is skipped (its run is already cancelling), and a STALE cancel (the
    # Cleaner marked the task STALLED) still gets through.
    shielded: bool = False
    # Set by the monitor when it stops the attempt for a user cancel, which the attempt
    # then writes itself (TaskProcessor._running): only the attempt writes its task.
    stopped_for_user: bool = False


class UserCancellationError(Exception):
    """Exception raised when a task is cancelled by user request."""

    pass


class StaleTaskCancelledError(Exception):
    """Raised when a worker is told to abort a task the Cleaner already marked STALLED."""

    pass


class CancelRegistry:
    """The cancel handles of the tasks this worker is running, and the two ways they are signalled."""

    def __init__(self, task_state: TaskStateProtocol, cancellation_bus: CancellationBusProtocol) -> None:
        self.task_state = task_state
        self.cancellation_bus = cancellation_bus
        self._handles: dict[ULID, _CancelHandle] = {}

    @contextmanager
    def cancel_event(self, task_id: ULID, dag_run_id: ULID | None = None) -> Iterator[None]:
        self._handles[task_id] = _CancelHandle(asyncio.Event(), dag_run_id)
        try:
            yield
        finally:
            self._handles.pop(task_id, None)

    def signal_cancel(self, task_id: ULID, reason: CancelReason = CancelReason.USER) -> bool:
        """Fire *task_id*'s cancel event with *reason*; return whether the task runs on this worker."""
        handle = self._handles.get(task_id)
        if handle is None:
            return False
        handle.reason = reason
        handle.event.set()
        return True

    def stop_for_user(self, task_id: ULID) -> bool:
        """
        Record that a user cancel stops *task_id*'s attempt; False if its function is already done.

        Checked and set in one step with no await, by the monitor, which then cancels the
        attempt at once: the attempt is suspended in its function's await (the shield is
        set in the same step as the function's return), so that is where it is stopped.
        """
        handle = self._handles.get(task_id)
        if handle is None or handle.shielded:
            return False
        handle.stopped_for_user = True
        return True

    def stopped_for_user(self, task_id: ULID) -> bool:
        """Whether the monitor stopped *task_id*'s attempt for a user cancel (``stop_for_user``)."""
        handle = self._handles.get(task_id)
        return handle is not None and handle.stopped_for_user

    def signal_cancel_dag(self, dag_run_id: ULID) -> int:
        """
        Fire the cancel event of every in-flight, unshielded task on this worker in dag_run_id.

        Returns how many it newly signalled: a handle already set (by the broadcast, or by
        a task's own stored request) is left as it is and not counted again.
        """
        n = 0
        for handle in self._handles.values():
            if handle.dag_run_id == dag_run_id and not handle.shielded and not handle.event.is_set():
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
        post-processing in full. A user cancel that arrives then cancels the task's DAG
        run, if it has one, so what it spawns is recorded CANCELLED; outside a DAG it is
        ignored.
        """
        handle = self._handles.get(task_id)
        if handle is not None:
            handle.shielded = True

    def cancel_reason(self, task_id: ULID) -> CancelReason | None:
        """Return the reason the last-fired cancel signal was raised for this task, if any."""
        handle = self._handles.get(task_id)
        return handle.reason if handle is not None else None

    async def monitor_task_cancellation(self, task_id: ULID) -> None:
        """Wait for a cancel signal for this task and raise the matching error when it arrives."""
        handle = self._handles.get(task_id)
        if handle is None:
            return
        await handle.event.wait()
        if handle.reason == CancelReason.STALE:
            logger.warning("Task %s aborted locally: already marked STALLED by cleaner.", task_id)
            raise StaleTaskCancelledError(f"Task {task_id} was marked stale by the cleaner.")
        # Cleared so the caller can wait again once it has handled a cancel that came too
        # late to stop the task (it is shielded, or its outcome was written first).
        handle.event.clear()
        logger.info("Received cancellation signal for task %s", task_id)
        raise UserCancellationError(f"Task {task_id} was cancelled by user request.")

    async def poll_stored_cancellations(self) -> int:
        """
        Signal each running task on this worker that a stored cancel names; return how many.

        Reads, in one round trip, the cancel requests on the leases of this worker's
        unshielded tasks and the cancel flags of their DAG runs: what a missed broadcast
        would have said. Shielded tasks are not asked about: their outcome is being
        written, which ends the lease the request is stored on, so the poll is best
        effort for them and the broadcast is what reaches them.
        """
        live = {task_id: h for task_id, h in self._handles.items() if not h.shielded}
        if not live:
            return 0
        runs = sorted({h.dag_run_id for h in live.values() if h.dag_run_id is not None})
        requested, cancelling = await self.task_state.get_cancel_requests(sorted(live), runs)
        signalled = 0
        for task_id in requested:
            if not live[task_id].event.is_set() and self.signal_cancel(task_id):
                signalled += 1
        for run in cancelling:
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
