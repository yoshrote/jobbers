"""Writes to another datastore that follow a task-state commit, recorded so a crash cannot lose them."""

from __future__ import annotations

import datetime as dt
import json
from dataclasses import dataclass
from enum import StrEnum

from ulid import ULID


class SagaWrite(StrEnum):
    """
    A write to a store outside the task state's transaction that nothing else would redo.

    Only the writes whose loss strands a task are recorded. A lost scheduler add leaves a
    task ``SCHEDULED`` that is never dispatched; a lost DLQ add leaves a failed task out
    of the dead letter queue. The others recover on their own: a lost enqueue is a task
    the Cleaner's unclaimed-task check puts back, and a removal that never ran leaves an
    entry the next reader drops (a scheduler dispatch or a claim loses its compare-and-
    set; a DLQ resubmit finds the task no longer stuck).
    """

    SCHEDULER_ADD = "scheduler_add"
    DLQ_ADD = "dlq_add"


@dataclass(frozen=True)
class PendingSagaWrite:
    """
    A saga write recorded in the task state's transaction, cleared once it has run.

    ``at`` is the write's own time argument: the ``run_at`` of a scheduler add, the
    ``failed_at`` of a DLQ add. ``token`` is minted per write, so clearing one never
    removes a newer write recorded for the same task (each task has at most one per
    kind: a later one replaces it).
    """

    kind: SagaWrite
    task_id: ULID
    token: str
    recorded_at: dt.datetime
    at: dt.datetime

    @classmethod
    def new(cls, kind: SagaWrite, task_id: ULID, at: dt.datetime) -> PendingSagaWrite:
        return cls(kind, task_id, str(ULID()), dt.datetime.now(dt.UTC), at)

    def dumps(self) -> str:
        """Serialise the fields a stored copy carries beyond its (kind, task_id) key."""
        return json.dumps(
            {"token": self.token, "recorded_at": self.recorded_at.isoformat(), "at": self.at.isoformat()}
        )

    @classmethod
    def loads(cls, kind: SagaWrite, task_id: ULID, raw: str | bytes) -> PendingSagaWrite:
        data = json.loads(raw)
        return cls(
            kind,
            task_id,
            data["token"],
            dt.datetime.fromisoformat(data["recorded_at"]),
            dt.datetime.fromisoformat(data["at"]),
        )
