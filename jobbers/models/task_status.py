from enum import StrEnum


class TaskStatus(StrEnum):
    """Enumeration of task statuses."""

    UNSUBMITTED = "unsubmitted"
    SUBMITTED = "submitted"
    STARTED = "started"
    COMPLETED = "completed"
    CANCELLED = "cancelled"  # cancelled by the user
    STALLED = "stalled"  # cancelled by the system
    FAILED = "failed"
    DROPPED = "dropped"
    SCHEDULED = "scheduled"  # waiting in the delay queue for a future retry
    # The function succeeded, but post-processing (submitting successors, fan-in reports,
    # fan-out dispatch, routing) did not finish. Results are kept; a resume redoes only
    # the post-processing, never the function.
    CONTINUATION_FAILED = "continuation_failed"

    @classmethod
    def from_bytes(cls, raw_status: bytes | None) -> "TaskStatus":
        if not raw_status:
            return cls.UNSUBMITTED
        return cls(raw_status.decode())

    def to_bytes(self) -> bytes:
        return self.value.encode()

    @classmethod
    def active_statuses(cls) -> set["TaskStatus"]:
        return {cls.SUBMITTED, cls.STARTED, cls.SCHEDULED}

    @classmethod
    def terminal_statuses(cls) -> set["TaskStatus"]:
        return {cls.COMPLETED, cls.FAILED, cls.CANCELLED, cls.STALLED, cls.DROPPED, cls.CONTINUATION_FAILED}

    @classmethod
    def stuck_statuses(cls) -> set["TaskStatus"]:
        """
        Terminal statuses that indicate a DAG run may need operator intervention to resume.

        A task in one of these statuses never calls ``generate_callbacks()``, so any
        ``FanInCallback``/``DynamicFanOutCallback`` it carries never fires — the DAG's
        collector is permanently blocked until the task is retried. Used to gate the
        automatic cleanup-on-completion sweep: a run containing a stuck task is left
        untouched (fan-in tracking, sibling task records) so it can be manually resumed,
        instead of being swept away as if it had completed normally.
        """
        return {cls.FAILED, cls.STALLED, cls.CANCELLED, cls.DROPPED, cls.CONTINUATION_FAILED}


_STUCK = frozenset(TaskStatus.stuck_statuses())

# Every status change ``StateManager.transition`` may write, as ``stored -> new``. Each is a
# compare-and-set on the stored status, so the pair says both what the writer expects to
# find and what it writes. The one adapter-level write that checks the stored status
# itself, submitting a task that is new or still UNSUBMITTED, does not go through it. A new pair here is a deliberate change: see
# tests/test_transitions.py.
ALLOWED_TRANSITIONS: dict[TaskStatus, frozenset[TaskStatus]] = {
    # A worker's claim of a task it popped, a cancel that beat every worker to it, and a
    # popped task put back unstarted (SUBMITTED -> SUBMITTED).
    TaskStatus.SUBMITTED: frozenset(
        {TaskStatus.SUBMITTED, TaskStatus.STARTED, TaskStatus.DROPPED, TaskStatus.CANCELLED}
    ),
    # The scheduler dispatching a due task, and a cancel before it is due.
    TaskStatus.SCHEDULED: frozenset({TaskStatus.SUBMITTED, TaskStatus.CANCELLED}),
    # A stored UNSUBMITTED task is a fan-out's collector saved at dispatch; it leaves that
    # status only by being submitted (an adapter-level write), never through transition.
    TaskStatus.UNSUBMITTED: frozenset(),
    # Every outcome of a running attempt. STARTED -> STARTED is a shutdown under the
    # CONTINUE policy, which saves the attempt as it stands.
    TaskStatus.STARTED: frozenset(
        {
            TaskStatus.STARTED,
            TaskStatus.COMPLETED,
            TaskStatus.FAILED,
            TaskStatus.SCHEDULED,
            TaskStatus.SUBMITTED,
            TaskStatus.CANCELLED,
            TaskStatus.STALLED,
            TaskStatus.CONTINUATION_FAILED,
        }
    ),
    # A completed task's post-processing: its close out of the run (COMPLETED again, with
    # the continuation marker cleared) or a continuation failure.
    TaskStatus.COMPLETED: frozenset({TaskStatus.COMPLETED, TaskStatus.CONTINUATION_FAILED}),
    # A stuck task goes back on its queue: a resume, a DLQ resubmit.
    **{status: frozenset({TaskStatus.SUBMITTED}) for status in _STUCK},
}
