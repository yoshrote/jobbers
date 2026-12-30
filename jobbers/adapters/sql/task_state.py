"""
SQLAlchemy task state adapter.

- `SQLTaskState` — TaskStateProtocol + AtomicTaskStateProtocol backed by SQLAlchemy.
  Uses SELECT FOR UPDATE (non-SQLite) in its compare-and-set saves instead of WATCH/MULTI.

Shared helpers used by sql/task_submit.py are also defined here and re-exported.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
from typing import TYPE_CHECKING, Any

from sqlalchemy import case, delete, func, insert, select, update
from sqlalchemy.exc import IntegrityError
from ulid import ULID

from jobbers.migrations.schema import (
    dag_fanouts,
    dag_run_outcomes,
    dag_run_pending,
    dag_runs,
    dag_scope_members,
    dag_scope_terminals,
    dag_scopes,
    fan_in_anchors,
    task_fan_in,
    task_queue,
    task_saga_writes,
    tasks,
)
from jobbers.models.dag import (
    DAGRunDetail,
    DagRunStatus,
    DAGRunSummary,
    ScopeCloseResult,
    dag_run_in_progress,
)
from jobbers.models.saga import PendingSagaWrite, SagaWrite
from jobbers.models.task import (
    PaginationOrder,
    Task,
    TaskAlreadyExistsError,
    TaskPagination,
    stored_task_matches,
)
from jobbers.models.task_status import TaskStatus
from jobbers.utils.sql_transaction import SQLTransactionBatch

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence

    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

    from jobbers.models.dag import DagRunOutcome, DAGRunPagination, FanoutInit
    from jobbers.protocols import TransactionHandle

logger = logging.getLogger(__name__)

# How many times transact_on_records replans after its create-only insert found the record
# another writer created; past that it raises (see transact_on_records).
_CREATE_CONFLICT_ATTEMPTS = 5


def _task_to_row(task: Task) -> dict[str, Any]:
    """Serialize a Task to a dict of column values."""
    data = task.model_dump(mode="json")
    return {
        "id": str(task.id),
        "name": task.name,
        "queue": task.queue,
        "version": task.version,
        "status": task.status.value,
        "retry_attempt": task.retry_attempt,
        "submitted_at": task.submitted_at,
        "retried_at": task.retried_at,
        "started_at": task.started_at,
        "completed_at": task.completed_at,
        "cron_id": str(task.cron_id) if task.cron_id is not None else None,
        "dag_run_id": str(task.dag_run_id) if task.dag_run_id is not None else None,
        "parameters": json.dumps(data.get("parameters", {})),
        "results": json.dumps(data.get("results", {})),
        "errors": json.dumps(data.get("errors", [])),
        "parent_ids": json.dumps(data.get("parent_ids", [])),
        "dag_callbacks": json.dumps(data.get("dag_callbacks", [])),
        "scope_id": str(task.scope_id) if task.scope_id is not None else None,
        "max_heartbeat_interval": data["max_heartbeat_interval"],
        "dead_letter_policy": task.dead_letter_policy.value,
        "continuation_pending": task.continuation_pending,
        "pending_fanout": json.dumps(data["pending_fanout"]) if task.pending_fanout is not None else None,
    }


def _fan_in_rows(dag_run_id: ULID, fan_in_key: str, predecessor_ids: set[ULID]) -> list[dict[str, Any]]:
    """Build the task_fan_in rows for one join; dag_run_id is what lets clean_dag_runs find them."""
    now = dt.datetime.now(dt.UTC)
    run = str(dag_run_id)
    return [
        {"fan_in_key": fan_in_key, "task_id": str(pid), "created_at": now, "dag_run_id": run}
        for pid in predecessor_ids
    ]


_IN_CHUNK = 500  # ids per IN (...): well under every backend's bound-parameter limit


def _chunks(ids: list[str]) -> list[list[str]]:
    """Split *ids* into IN-list sized chunks."""
    return [ids[i : i + _IN_CHUNK] for i in range(0, len(ids), _IN_CHUNK)]


def _ensure_utc(d: dt.datetime | None) -> dt.datetime | None:
    """SQLite returns naive datetimes even for DateTime(timezone=True) columns; re-attach UTC."""
    if d is None or d.tzinfo is not None:
        return d
    return d.replace(tzinfo=dt.UTC)


def _ensure_utc_nn(d: dt.datetime) -> dt.datetime:
    """Non-nullable variant of _ensure_utc."""
    return d if d.tzinfo is not None else d.replace(tzinfo=dt.UTC)


def _row_to_task(row: Any) -> Task:
    """Deserialize a tasks-table row to a Task."""
    data: dict[str, Any] = {
        "id": row.id,
        "name": row.name,
        "queue": row.queue,
        "version": row.version,
        "status": row.status,
        "retry_attempt": row.retry_attempt,
        "submitted_at": _ensure_utc(row.submitted_at),
        "retried_at": _ensure_utc(row.retried_at),
        "started_at": _ensure_utc(row.started_at),
        "heartbeat_at": _ensure_utc(row.heartbeat_at),
        "completed_at": _ensure_utc(row.completed_at),
        "cron_id": row.cron_id,
        "dag_run_id": row.dag_run_id,
        "parameters": json.loads(row.parameters) if row.parameters else {},
        "results": json.loads(row.results) if row.results else {},
        "errors": json.loads(row.errors) if row.errors else [],
        "parent_ids": json.loads(row.parent_ids) if row.parent_ids else [],
        "dag_callbacks": json.loads(row.dag_callbacks) if row.dag_callbacks else [],
        "scope_id": row.scope_id,
        "max_heartbeat_interval": row.max_heartbeat_interval,
        "dead_letter_policy": row.dead_letter_policy,
        "continuation_pending": bool(row.continuation_pending),
        "pending_fanout": json.loads(row.pending_fanout) if row.pending_fanout else None,
    }
    return Task.model_validate(data)


def _conflict_insert(session: AsyncSession) -> Callable[[Any], Any] | None:
    """Return this database's ``insert`` with ``ON CONFLICT``, or None where there is none here."""
    name = session.bind.dialect.name
    if name == "sqlite":
        from sqlalchemy.dialects.sqlite import insert as sqlite_insert

        return sqlite_insert
    if name == "postgresql":
        from sqlalchemy.dialects.postgresql import insert as pg_insert

        return pg_insert
    return None


async def _submit_rows(session: AsyncSession, task_list: list[Task], create_only: set[str]) -> None:
    """
    Write submitted tasks' records, queue entries and run membership: one statement per table.

    The bulk form of ``_insert_new_task``/``_upsert_task``, the queue upsert and
    ``_register_dag_run``. A record in *create_only* is inserted only if absent, and one
    that exists raises ``TaskAlreadyExistsError``; the others are upserted. On a database
    with no ``ON CONFLICT`` here it falls back to those, one task at a time.
    """
    if not task_list:
        return
    rows = [_task_to_row(t) for t in task_list]
    upsert_insert = _conflict_insert(session)
    if upsert_insert is None:
        for task, row in zip(task_list, rows, strict=True):
            if row["id"] in create_only:
                await _insert_new_task(session, row)
            else:
                await _upsert_task(session, row)
            await _enqueue_row(session, task)
            if task.submitted_at is not None:
                await _register_dag_run(session, task)
        return
    create = [r for r in rows if r["id"] in create_only]
    upsert = [r for r in rows if r["id"] not in create_only]
    if create:
        ins = upsert_insert(tasks)
        stmt = ins.on_conflict_do_nothing(index_elements=[tasks.c.id]).returning(tasks.c.id)
        written = {r.id for r in (await session.execute(stmt, create)).all()}
        for r in create:
            if r["id"] not in written:
                raise TaskAlreadyExistsError(ULID.from_str(r["id"]))
    if upsert:
        ins = upsert_insert(tasks)
        # The heartbeat is not in the row (``_task_to_row``), so no half of this moves it.
        stmt = ins.on_conflict_do_update(
            index_elements=[tasks.c.id], set_={k: ins.excluded[k] for k in upsert[0] if k != "id"}
        )
        await session.execute(stmt, upsert)
    ins = upsert_insert(task_queue)
    await session.execute(
        ins.on_conflict_do_update(
            index_elements=[task_queue.c.task_id],
            set_={"queue": ins.excluded.queue, "submitted_at": ins.excluded.submitted_at},
        ),
        [
            {
                "task_id": str(t.id),
                "queue": t.queue,
                "submitted_at": t.submitted_at or dt.datetime.now(dt.UTC),
            }
            for t in task_list
        ],
    )
    await _register_dag_runs(session, [t for t in task_list if t.submitted_at is not None])


async def _register_dag_runs(session: AsyncSession, task_list: list[Task]) -> None:
    """Register each task in its DAG run: the bulk form of ``_register_dag_run``."""
    members = [t for t in task_list if t.dag_run_id is not None]
    if not members:
        return
    upsert_insert = _conflict_insert(session)
    if upsert_insert is None:
        for t in members:
            await _register_dag_run(session, t)
        return
    runs: dict[str, Task] = {}
    for t in members:
        runs.setdefault(str(t.dag_run_id), t)
    ins = upsert_insert(dag_runs)
    await session.execute(
        ins.on_conflict_do_nothing(index_elements=[dag_runs.c.dag_run_id]),
        [
            {
                "dag_run_id": run_id,
                "submitted_at": t.submitted_at,
                "name": t.dag_run_name or "",
                "status": DagRunStatus.RUNNING.value,
                "completed_count": 0,
                "failed_count": 0,
            }
            for run_id, t in runs.items()
        ],
    )
    ins = upsert_insert(dag_run_pending)
    # A task submitted again after it closed (a resumed or resubmitted one) is pending again.
    await session.execute(
        ins.on_conflict_do_update(
            index_elements=[dag_run_pending.c.dag_run_id, dag_run_pending.c.task_id], set_={"closed": False}
        ),
        [{"dag_run_id": str(t.dag_run_id), "task_id": str(t.id), "closed": False} for t in members],
    )


async def _enqueue_row(session: AsyncSession, task: Task) -> None:
    """Insert or update the task's ``task_queue`` row."""
    submitted_at = task.submitted_at or dt.datetime.now(dt.UTC)
    result = await session.execute(
        update(task_queue)
        .where(task_queue.c.task_id == str(task.id))
        .values(queue=task.queue, submitted_at=submitted_at)
    )
    if result.rowcount == 0:  # type: ignore[attr-defined]
        await session.execute(
            insert(task_queue).values(task_id=str(task.id), queue=task.queue, submitted_at=submitted_at)
        )


async def _register_dag_run(session: AsyncSession, task: Task) -> None:
    """
    Register the task's DAG run in ``dag_runs`` and its pending entry, if it isn't already tracked.

    Operates on a session already inside an open transaction, so callers fold it into
    the transaction that writes the task's record: membership is task-state data, and
    a cancel that lists the run's tasks must find every task whose record committed.
    """
    if task.dag_run_id is None:
        return
    dag_run_id_str = str(task.dag_run_id)
    task_id_str = str(task.id)
    existing = await session.execute(select(dag_runs).where(dag_runs.c.dag_run_id == dag_run_id_str))
    if existing.first() is None:
        await session.execute(
            insert(dag_runs).values(
                dag_run_id=dag_run_id_str,
                submitted_at=task.submitted_at,
                name=task.dag_run_name or "",
                status=DagRunStatus.RUNNING.value,
                completed_count=0,
                failed_count=0,
            )
        )
    already_member = False
    async with session.begin_nested() as sp:
        try:
            await session.execute(
                insert(dag_run_pending).values(dag_run_id=dag_run_id_str, task_id=task_id_str)
            )
        except IntegrityError:
            await sp.rollback()
            already_member = True
    if already_member:
        # A task registered again after it closed is pending again, as on Redis's SADD
        # into the pending set: registering is idempotent, and never leaves a task both
        # pending and closed.
        await session.execute(
            update(dag_run_pending)
            .where(dag_run_pending.c.dag_run_id == dag_run_id_str, dag_run_pending.c.task_id == task_id_str)
            .values(closed=False)
        )


async def _insert_new_task(session: AsyncSession, row: dict[str, Any]) -> None:
    """
    Insert a new task row; raise TaskAlreadyExistsError if one with its id exists.

    The primary key decides, so of two submitters creating one id concurrently exactly
    one succeeds. Raising out of the caller's transaction rolls back everything it wrote.
    """
    try:
        async with session.begin_nested():
            await session.execute(insert(tasks).values(**row))
    except IntegrityError as exc:
        raise TaskAlreadyExistsError(ULID.from_str(row["id"])) from exc


async def _upsert_task(session: AsyncSession, row: dict[str, Any]) -> None:
    """INSERT or UPDATE a task row by id."""
    task_id = row["id"]
    # The heartbeat is a lease, written only by the heartbeat operations: ``_task_to_row``
    # leaves it out, so neither half of the upsert can create or move one from a copy of
    # the task (a DLQ entry, an older read).
    non_pk = {k: v for k, v in row.items() if k != "id"}
    result = await session.execute(update(tasks).where(tasks.c.id == task_id).values(**non_pk))
    if result.rowcount == 0:  # type: ignore[attr-defined]
        await session.execute(insert(tasks).values(**row))


class SQLTaskState:
    """
    TaskStateProtocol + AtomicTaskStateProtocol backed by SQLAlchemy.

    Tables: ``tasks`` / ``task_fan_in`` / ``dag_runs``.  Uses ``SQLTransactionBatch``
    for staged writes.  ``atomic_save_if_status`` uses ``SELECT FOR UPDATE``
    (non-SQLite) instead of Redis WATCH/MULTI — no retry loop required.
    """

    def __init__(self, session_factory: async_sessionmaker[AsyncSession], dsn: str = "") -> None:
        self._sf = session_factory
        self._dsn = dsn

    @property
    def backend_key(self) -> str:
        """Stable identifier shared by all SQL adapters pointing to the same database."""
        return self._dsn or str(id(self._sf))

    @property
    def _use_for_update(self) -> bool:
        return "sqlite" not in self._dsn

    def pipeline(self, transaction: bool = True) -> SQLTransactionBatch:
        """Return a new SQLTransactionBatch for staged atomic writes."""
        return SQLTransactionBatch(self._sf)

    # ── AtomicTaskStateProtocol: staged writes ─────────────────────────────

    def stage_save(self, pipe: TransactionHandle, task: Task) -> None:
        """Stage an INSERT-or-UPDATE for this task (an INSERT for one the transaction read as absent)."""
        row = _task_to_row(task)
        assert isinstance(pipe, SQLTransactionBatch)  # noqa: S101
        batch = pipe

        async def _do_upsert(s: AsyncSession) -> None:
            if row["id"] in batch.create_only:
                await _insert_new_task(s, row)
            else:
                await _upsert_task(s, row)

        pipe.add_op(_do_upsert)

    def _stage_enqueue(self, pipe: SQLTransactionBatch, task: Task) -> None:
        """Stage an INSERT-or-UPDATE in task_queue."""
        queued = task.model_copy()
        if queued.submitted_at is None:
            queued.submitted_at = dt.datetime.now(dt.UTC)

        async def _enqueue(s: AsyncSession) -> None:
            await _enqueue_row(s, queued)

        pipe.add_op(_enqueue)

    def stage_requeue(self, pipe: TransactionHandle, task: Task) -> None:
        """
        Stage a save + re-enqueue in task_queue.

        A DAG task's recorded outcome is dropped in the same transaction: a task going
        back on its queue is running again, whatever path sent it (a resume, a DLQ
        resubmit, a retry), so the failure it was counted for no longer stands.
        """
        assert isinstance(pipe, SQLTransactionBatch)  # noqa: S101
        self.stage_save(pipe, task)
        self._stage_enqueue(pipe, task)
        if task.dag_run_id is not None:
            self.stage_forget_dag_run_task_outcomes(pipe, task.dag_run_id, [task.id])

    def stage_submit_task(self, pipe: TransactionHandle, task: Task) -> None:
        """
        Stage a save + enqueue in task_queue + DAG-run registration.

        Back-to-back submits (a spawn's fresh tasks, a fan-out's arms) merge into one op of
        one statement per table (``_submit_rows``), not three or four per task.
        """
        assert isinstance(pipe, SQLTransactionBatch)  # noqa: S101
        batch = pipe

        async def _submit_all(s: AsyncSession, items: list[Task]) -> list[object]:
            await _submit_rows(s, items, batch.create_only)
            # One result per op this stands for: save, enqueue, and registration if any.
            return [None] * sum(
                3 if t.dag_run_id is not None and t.submitted_at is not None else 2 for t in items
            )

        pipe.add_mergeable("submit", task.model_copy(), _submit_all)

    def stage_register_dag_run(self, pipe: TransactionHandle, task: Task) -> None:
        """Stage the task's DAG-run registration (run row, pending membership) onto *pipe*."""
        if task.dag_run_id is None or task.submitted_at is None:
            return
        assert isinstance(pipe, SQLTransactionBatch)  # noqa: S101
        registered = task.model_copy()

        async def _register(s: AsyncSession) -> None:
            await _register_dag_runs(s, [registered])

        pipe.add_op(_register)

    def stage_remove_from_queue(self, pipe: TransactionHandle, task: Task) -> None:
        """Stage a DELETE from task_queue; task record in tasks is preserved."""
        task_id_str = str(task.id)
        assert isinstance(pipe, SQLTransactionBatch)  # noqa: S101

        async def _remove(s: AsyncSession) -> None:
            await s.execute(delete(task_queue).where(task_queue.c.task_id == task_id_str))

        pipe.add_op(_remove)

    def stage_init_fan_in(
        self,
        pipe: TransactionHandle,
        dag_run_id: ULID,
        fan_in_key: str,
        predecessor_ids: set[ULID],
        ttl: int | None = None,
    ) -> None:
        """Stage INSERT of predecessor task-ids into task_fan_in (ttl is ignored: the Cleaner removes the rows)."""
        rows = _fan_in_rows(dag_run_id, fan_in_key, predecessor_ids)
        assert isinstance(pipe, SQLTransactionBatch)  # noqa: S101

        async def _insert_fan_in(s: AsyncSession) -> None:
            await self._init_fan_in_in_session(s, dag_run_id, fan_in_key, rows)

        pipe.add_op(_insert_fan_in)

    @staticmethod
    async def _init_fan_in_in_session(
        session: AsyncSession, dag_run_id: ULID, fan_in_key: str, rows: list[dict[str, Any]]
    ) -> None:
        """
        Insert a fan-in's predecessors, resetting any already there to not-completed.

        Re-initialising a set starts it over, as Redis's HSET does, so the two backends
        agree. ``StateManager.spawn`` stages a join only in the transaction that creates the
        tasks feeding it, so no report into an existing set is lost by the reset.
        """
        async with session.begin_nested() as sp:
            try:
                await session.execute(
                    insert(fan_in_anchors).values(fan_in_key=fan_in_key, dag_run_id=str(dag_run_id))
                )
            except IntegrityError:
                await sp.rollback()
        for row in rows:
            existing = False
            async with session.begin_nested() as sp:
                try:
                    await session.execute(insert(task_fan_in).values(**row))
                except IntegrityError:
                    await sp.rollback()
                    existing = True
            if existing:
                await session.execute(
                    update(task_fan_in)
                    .where(task_fan_in.c.fan_in_key == fan_in_key, task_fan_in.c.task_id == row["task_id"])
                    .values(completed=False)
                )

    async def read_for_watch(self, pipe: TransactionHandle, task_id: ULID) -> Task | None:
        """Read a task inside the batch transaction, locking the row on backends that support FOR UPDATE."""
        return await self._read_in_batch(pipe, task_id, lock=self._use_for_update)

    async def _read_many_in_batch(
        self, pipe: TransactionHandle, task_ids: Sequence[ULID], *, lock: bool
    ) -> dict[ULID, Task | None]:
        """
        Read the tasks in *pipe*'s transaction, one query per 500 ids, in id order.

        Locked (``FOR UPDATE``) where the backend has it, in id order, the order every
        writer takes task rows in. Every id is a key of the result; an absent one maps to None.
        """
        assert isinstance(pipe, SQLTransactionBatch)  # noqa: S101
        session = await pipe._get_session()
        ids = sorted(set(task_ids))
        found: dict[ULID, Task | None] = dict.fromkeys(ids)
        for chunk in _chunks([str(t) for t in ids]):
            stmt = select(tasks).where(tasks.c.id.in_(chunk)).order_by(tasks.c.id)
            if lock:
                stmt = stmt.with_for_update()
            for row in (await session.execute(stmt)).all():
                task = _row_to_task(row)
                found[task.id] = task
        return found

    async def _read_in_batch(self, pipe: TransactionHandle, task_id: ULID, *, lock: bool) -> Task | None:
        assert isinstance(pipe, SQLTransactionBatch)  # noqa: S101
        session = await pipe._get_session()
        stmt = select(tasks).where(tasks.c.id == str(task_id))
        if lock:
            stmt = stmt.with_for_update()
        # The session stays open for the writes staged after this read; the caller that
        # opened the batch closes it on every exit (see atomic_save_if_status_results).
        row = (await session.execute(stmt)).first()
        return _row_to_task(row) if row is not None else None

    def stage_set_heartbeat(self, pipe: TransactionHandle, task: Task) -> None:
        """Stage an UPDATE that sets heartbeat_at: the claim's lease."""
        task_id_str, beat = str(task.id), task.heartbeat_at
        assert beat is not None  # noqa: S101
        assert isinstance(pipe, SQLTransactionBatch)  # noqa: S101

        async def _set(s: AsyncSession) -> None:
            await s.execute(
                update(tasks)
                .where(tasks.c.id == task_id_str)
                .values(heartbeat_at=beat, cancel_requested=False)
            )

        pipe.add_op(_set)

    def stage_remove_heartbeat(self, pipe: TransactionHandle, task: Task) -> None:
        """Stage an UPDATE that clears heartbeat_at for this task, and the lease's cancel request."""
        task_id_str = str(task.id)
        assert isinstance(pipe, SQLTransactionBatch)  # noqa: S101

        async def _clear(s: AsyncSession) -> None:
            await s.execute(
                update(tasks)
                .where(tasks.c.id == task_id_str)
                .values(heartbeat_at=None, cancel_requested=False)
            )

        pipe.add_op(_clear)

    def stage_record_saga_write(self, pipe: TransactionHandle, write: PendingSagaWrite) -> None:
        """Stage replacing the (kind, task) saga-write row with *write*."""
        assert isinstance(pipe, SQLTransactionBatch)  # noqa: S101
        key = (task_saga_writes.c.kind == write.kind.value, task_saga_writes.c.task_id == str(write.task_id))
        row = {
            "kind": write.kind.value,
            "task_id": str(write.task_id),
            "token": write.token,
            "recorded_at": write.recorded_at,
            "at": write.at,
        }

        async def _record(s: AsyncSession) -> None:
            await s.execute(delete(task_saga_writes).where(*key))
            await s.execute(insert(task_saga_writes).values(**row))

        pipe.add_op(_record)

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

        Uses SELECT FOR UPDATE (non-SQLite) to lock the row for the duration of the
        transaction — no retry loop required, unlike the Redis WATCH/MULTI path.
        Returns False -- nothing staged or committed -- if the stored status no longer
        matches ``expected``, or ``require`` rejects the stored task.
        """
        return (
            await self.atomic_save_if_status_results(
                task, expected, stage_extra, require=require, unless_cancelling=unless_cancelling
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
        """``atomic_save_if_status``, returning the batch's per-op results (save first), or None if not applied."""
        pipe = self.pipeline(transaction=True)
        try:
            current = await self.read_for_watch(pipe, task.id)
            if not stored_task_matches(current, expected, require):
                return None
            if unless_cancelling is not None and await self._run_cancelling_locked(pipe, unless_cancelling):
                return None
            if expected is None:
                # A create: insert, never upsert. The row was absent when read, but an absent
                # row cannot be locked, so another creator may have written it since; an
                # upsert would then overwrite that task (one a worker may have started).
                # Later saves of the same task in *stage_extra* (a requeue) stay upserts:
                # by then this insert wrote the row.
                row = _task_to_row(task)

                async def _insert(s: AsyncSession) -> None:
                    await s.execute(insert(tasks).values(**row))

                pipe.add_op(_insert)
            else:
                self.stage_save(pipe, task)
            stage_extra(pipe)
            try:
                return list(await pipe.execute())
            except IntegrityError:
                # A create (expected None) racing another create of the same id: the row did
                # not exist when read (an absent row cannot be locked), and the primary key
                # lets only one insert through. The whole transaction rolled back.
                if expected is None:
                    return None
                raise
        finally:
            # The reads opened the batch's session and its transaction. Every exit but
            # execute() (which closes it itself, making this a no-op) leaves it open, a
            # BaseException included: a cancelled worker would otherwise hold the
            # connection, and on SQLite a read transaction, until garbage collection.
            await pipe.abort()

    async def _run_cancelling_locked(self, pipe: TransactionHandle, dag_run_id: ULID) -> bool:
        """Read the run's cancel flag in *pipe*'s transaction, locking its ``dag_runs`` row (after any task row)."""
        assert isinstance(pipe, SQLTransactionBatch)  # noqa: S101
        session = await pipe._get_session()
        stmt = select(dag_runs.c.cancelled_at).where(dag_runs.c.dag_run_id == str(dag_run_id))
        if self._use_for_update:
            stmt = stmt.with_for_update()
        row = (await session.execute(stmt)).first()
        return row is not None and row.cancelled_at is not None

    async def save_task(self, task: Task) -> None:
        """Persist a task directly (non-staged)."""
        async with self._sf() as session:
            async with session.begin():
                await _upsert_task(session, _task_to_row(task))

    async def get_task(self, task_id: ULID) -> Task | None:
        """Fetch a single task by id."""
        async with self._sf() as session:
            result = await session.execute(select(tasks).where(tasks.c.id == str(task_id)))
            row = result.first()
            return _row_to_task(row) if row is not None else None

    async def get_tasks_bulk(self, task_ids: list[ULID]) -> list[Task | None]:
        """Fetch multiple tasks in a single query."""
        if not task_ids:
            return []
        id_strs = [str(t) for t in task_ids]
        async with self._sf() as session:
            result = await session.execute(select(tasks).where(tasks.c.id.in_(id_strs)))
            rows = {row.id: row for row in result.all()}
        return [_row_to_task(rows[s]) if s in rows else None for s in id_strs]

    async def task_exists(self, task_id: ULID) -> bool:
        async with self._sf() as session:
            result = await session.execute(
                select(func.count()).select_from(tasks).where(tasks.c.id == str(task_id))
            )
            return (result.scalar() or 0) > 0

    async def get_active_tasks(self, queues: set[str]) -> list[Task]:
        """Return tasks that have a non-null heartbeat_at for the given queues."""
        if not queues:
            return []
        async with self._sf() as session:
            result = await session.execute(
                select(tasks).where(
                    tasks.c.queue.in_(queues),
                    tasks.c.heartbeat_at.is_not(None),
                )
            )
            return [_row_to_task(row) for row in result.all()]

    async def get_frozen_continuations(self, completed_before: dt.datetime) -> list[Task]:
        """Return DAG tasks whose post-processing never finished (see TaskStateProtocol)."""
        async with self._sf() as session:
            result = await session.execute(
                select(tasks).where(
                    tasks.c.status == TaskStatus.COMPLETED.value,
                    tasks.c.continuation_pending.is_(True),
                    tasks.c.dag_run_id.is_not(None),
                    tasks.c.completed_at < completed_before,
                )
            )
            return [_row_to_task(row) for row in result.all()]

    async def get_stale_tasks(self, queues: set[str], stale_time: dt.timedelta) -> AsyncGenerator[Task, None]:
        """Yield STARTED tasks whose heartbeat is older than ``stale_time``."""
        if not queues:
            return
        cutoff = dt.datetime.now(dt.UTC) - stale_time
        async with self._sf() as session:
            result = await session.execute(
                select(tasks).where(
                    tasks.c.queue.in_(queues),
                    tasks.c.status == TaskStatus.STARTED.value,
                    tasks.c.heartbeat_at < cutoff,
                )
            )
            for row in result.all():
                yield _row_to_task(row)

    async def get_unqueued_submitted_tasks(
        self, queues: set[str], submitted_before: dt.datetime
    ) -> list[Task]:
        """Find SUBMITTED tasks in *queues*, submitted before the cutoff, with no ``task_queue`` row."""
        if not queues:
            return []
        queued = select(task_queue.c.task_id).where(task_queue.c.task_id == tasks.c.id).exists()
        async with self._sf() as session:
            result = await session.execute(
                select(tasks).where(
                    tasks.c.queue.in_(queues),
                    tasks.c.status == TaskStatus.SUBMITTED.value,
                    tasks.c.submitted_at < submitted_before,
                    ~queued,
                )
            )
            return [_row_to_task(row) for row in result.all()]

    async def get_all_tasks(self, pagination: TaskPagination) -> list[Task]:
        """Return a paginated list of tasks matching the filter criteria."""
        stmt = select(tasks).where(tasks.c.queue == pagination.queue)
        if pagination.task_name is not None:
            stmt = stmt.where(tasks.c.name == pagination.task_name)
        if pagination.task_version is not None:
            stmt = stmt.where(tasks.c.version == pagination.task_version)
        if pagination.status is not None:
            stmt = stmt.where(tasks.c.status == pagination.status.value)
        if pagination.start is not None:
            stmt = stmt.where(tasks.c.id > str(pagination.start))
        order_col = (
            tasks.c.submitted_at if pagination.order_by == PaginationOrder.SUBMITTED_AT else tasks.c.id
        )
        stmt = stmt.order_by(order_col).limit(pagination.limit).offset(pagination.offset)
        async with self._sf() as session:
            result = await session.execute(stmt)
            return [_row_to_task(row) for row in result.all()]

    async def update_task_heartbeat(self, task: Task) -> None:
        assert task.heartbeat_at  # noqa: S101
        async with self._sf() as session:
            async with session.begin():
                await session.execute(
                    update(tasks).where(tasks.c.id == str(task.id)).values(heartbeat_at=task.heartbeat_at)
                )

    async def refresh_task_heartbeat(self, task: Task) -> None:
        """Move heartbeat_at if the task has one; never set it on a task without (see protocol)."""
        assert task.heartbeat_at  # noqa: S101
        async with self._sf() as session:
            async with session.begin():
                await session.execute(
                    update(tasks)
                    .where(tasks.c.id == str(task.id), tasks.c.heartbeat_at.is_not(None))
                    .values(heartbeat_at=task.heartbeat_at)
                )

    async def remove_task_heartbeat(self, task: Task) -> None:
        async with self._sf() as session:
            async with session.begin():
                await session.execute(
                    update(tasks)
                    .where(tasks.c.id == str(task.id))
                    .values(heartbeat_at=None, cancel_requested=False)
                )

    async def request_task_cancel(self, task: Task) -> bool:
        """Set cancel_requested on the task's row if it holds a heartbeat lease."""
        async with self._sf() as session:
            async with session.begin():
                result = await session.execute(
                    update(tasks)
                    .where(tasks.c.id == str(task.id), tasks.c.heartbeat_at.is_not(None))
                    .values(cancel_requested=True)
                )
                return bool(result.rowcount)  # type: ignore[attr-defined]

    async def get_cancel_requests(
        self, task_ids: Sequence[ULID], dag_run_ids: Sequence[ULID]
    ) -> tuple[set[ULID], set[ULID]]:
        """Read the requested ids among *task_ids* and the cancelling runs among *dag_run_ids*."""
        requested: set[ULID] = set()
        cancelling: set[ULID] = set()
        if not task_ids and not dag_run_ids:
            return requested, cancelling
        async with self._sf() as session:
            for chunk in _chunks([str(t) for t in task_ids]):
                rows = await session.execute(
                    select(tasks.c.id).where(tasks.c.id.in_(chunk), tasks.c.cancel_requested.is_(True))
                )
                requested.update(ULID.from_str(r.id) for r in rows)
            for chunk in _chunks([str(r) for r in dag_run_ids]):
                rows = await session.execute(
                    select(dag_runs.c.dag_run_id).where(
                        dag_runs.c.dag_run_id.in_(chunk), dag_runs.c.cancelled_at.is_not(None)
                    )
                )
                cancelling.update(ULID.from_str(r.dag_run_id) for r in rows)
        return requested, cancelling

    async def clear_saga_write(self, write: PendingSagaWrite) -> None:
        """Delete the write's row if it still carries the write's token."""
        async with self._sf() as session:
            async with session.begin():
                await session.execute(
                    delete(task_saga_writes).where(
                        task_saga_writes.c.kind == write.kind.value,
                        task_saga_writes.c.task_id == str(write.task_id),
                        task_saga_writes.c.token == write.token,
                    )
                )

    async def get_saga_writes(
        self, kind: SagaWrite, recorded_before: dt.datetime, limit: int = 500
    ) -> list[PendingSagaWrite]:
        """Read the kind's rows recorded before the cutoff, oldest first."""
        async with self._sf() as session:
            rows = await session.execute(
                select(task_saga_writes)
                .where(
                    task_saga_writes.c.kind == kind.value, task_saga_writes.c.recorded_at < recorded_before
                )
                .order_by(task_saga_writes.c.recorded_at)
                .limit(limit)
            )
            return [
                PendingSagaWrite(
                    kind,
                    ULID.from_str(r.task_id),
                    r.token,
                    _ensure_utc_nn(r.recorded_at),
                    _ensure_utc_nn(r.at),
                )
                for r in rows
            ]

    # ── Fan-in ─────────────────────────────────────────────────────────────

    async def init_fan_in(
        self, dag_run_id: ULID, fan_in_key: str, predecessor_ids: set[ULID], ttl: int | None = None
    ) -> None:
        """Persist fan-in predecessor set (ttl is ignored: clean_dag_runs removes the rows with the run)."""
        rows = _fan_in_rows(dag_run_id, fan_in_key, predecessor_ids)
        async with self._sf() as session:
            async with session.begin():
                await self._init_fan_in_in_session(session, dag_run_id, fan_in_key, rows)

    async def fan_in_complete(self, dag_run_id: ULID, fan_in_key: str, task_id: ULID) -> int:
        """
        Mark task_id complete in the fan-in set and return remaining (incomplete) count.

        Returns -1 if task_id was not a member or was already completed. dag_run_id is
        unused for SQL — fan_in_key is already unique.
        """
        async with self._sf() as session:
            async with session.begin():
                # Lock this fan-in group's anchor row as a mutex before reading/writing
                # task_fan_in, mirroring close_dag_run_task's dag_runs lock: without it,
                # two predecessors completing concurrently under Postgres READ COMMITTED
                # can each run their COUNT before the other's UPDATE commits, so both see
                # a stale remaining > 0 and the collector never fires. No-op on SQLite.
                lock_stmt = select(fan_in_anchors.c.fan_in_key).where(
                    fan_in_anchors.c.fan_in_key == fan_in_key
                )
                if self._use_for_update:
                    lock_stmt = lock_stmt.with_for_update()
                await session.execute(lock_stmt)

                result = await session.execute(
                    update(task_fan_in)
                    .where(
                        task_fan_in.c.fan_in_key == fan_in_key,
                        task_fan_in.c.task_id == str(task_id),
                        task_fan_in.c.completed == False,  # noqa: E712
                    )
                    .values(completed=True)
                )
                if result.rowcount == 0:  # type: ignore[attr-defined]
                    return -1
                count_result = await session.execute(
                    select(func.count())
                    .select_from(task_fan_in)
                    .where(
                        task_fan_in.c.fan_in_key == fan_in_key,
                        task_fan_in.c.completed == False,  # noqa: E712
                    )
                )
                return count_result.scalar() or 0

    async def get_fan_in_remaining(self, dag_run_id: ULID, fan_in_key: str) -> int | None:
        """Count the join's predecessors that have not reported, or None if it has no rows."""
        async with self._sf() as session:
            row = (
                await session.execute(
                    select(
                        func.count(),
                        func.sum(case((task_fan_in.c.completed == False, 1), else_=0)),  # noqa: E712
                    ).where(task_fan_in.c.fan_in_key == fan_in_key)
                )
            ).one()
            total, pending = row
            return None if not total else int(pending or 0)

    async def get_fan_in_members(self, dag_run_id: ULID, fan_in_key: str) -> list[ULID]:
        """Return all predecessor IDs for a fan-in key (dag_run_id unused for SQL)."""
        async with self._sf() as session:
            result = await session.execute(
                select(task_fan_in.c.task_id).where(task_fan_in.c.fan_in_key == fan_in_key)
            )
            return [ULID.from_str(row.task_id) for row in result.all()]

    # ── Arm-instance scopes ─────────────────────────────────────────────────

    async def _register_in_session(
        self,
        session: AsyncSession,
        dag_run_id: ULID,
        scope_id: ULID,
        task_ids: list[ULID],
        *,
        registrant: ULID | None,
    ) -> None:
        """Register *task_ids* pending in *scope_id* inside *session* (see register_scope_tasks)."""
        run_str, scope_str = str(dag_run_id), str(scope_id)
        await self._lock_scope(session, run_str, scope_str)
        added = 0
        for tid in task_ids:
            tid_str = str(tid)
            row = (
                await session.execute(
                    select(dag_scope_members.c.pending).where(
                        dag_scope_members.c.scope_id == scope_str, dag_scope_members.c.task_id == tid_str
                    )
                )
            ).first()
            if row is None:
                await session.execute(
                    insert(dag_scope_members).values(
                        scope_id=scope_str,
                        task_id=tid_str,
                        dag_run_id=run_str,
                        pending=True,
                        marked=False,
                    )
                )
                added += 1
            elif not row.pending:
                await session.execute(
                    update(dag_scope_members)
                    .where(dag_scope_members.c.scope_id == scope_str, dag_scope_members.c.task_id == tid_str)
                    .values(pending=True)
                )
                added += 1  # closed, now pending again
        if added:
            await session.execute(
                update(dag_scopes)
                .where(dag_scopes.c.scope_id == scope_str)
                .values(pending_count=dag_scopes.c.pending_count + added)
            )
        if registrant is not None:
            reg_str = str(registrant)
            marked = await session.execute(
                update(dag_scope_members)
                .where(dag_scope_members.c.scope_id == scope_str, dag_scope_members.c.task_id == reg_str)
                .values(marked=True)
            )
            if marked.rowcount == 0:  # type: ignore[attr-defined]
                await session.execute(
                    insert(dag_scope_members).values(
                        scope_id=scope_str, task_id=reg_str, dag_run_id=run_str, pending=False, marked=True
                    )
                )

    async def _lock_scope(self, session: AsyncSession, run_str: str, scope_str: str) -> None:
        """Create the scope's row if needed, then lock it: the mutex for its pending count."""
        exists = (
            await session.execute(select(dag_scopes.c.scope_id).where(dag_scopes.c.scope_id == scope_str))
        ).first()
        if exists is None:
            async with session.begin_nested() as sp:
                try:
                    await session.execute(
                        insert(dag_scopes).values(scope_id=scope_str, dag_run_id=run_str, pending_count=0)
                    )
                except IntegrityError:
                    await sp.rollback()  # a concurrent registrant created it first
        lock = select(dag_scopes.c.scope_id).where(dag_scopes.c.scope_id == scope_str)
        if self._use_for_update:
            lock = lock.with_for_update()
        await session.execute(lock)

    async def init_fanout(self, dag_run_id: ULID, fanout: FanoutInit, ttl: int | None = None) -> None:
        """Record a dispatching fan-out and its instance scopes in one transaction (see TaskStateProtocol)."""
        async with self._sf() as session:
            async with session.begin():
                await self._init_fanout_in_session(session, dag_run_id, fanout)

    async def stage_init_fanout(
        self, pipe: TransactionHandle, dag_run_id: ULID, fanout: FanoutInit, ttl: int | None = None
    ) -> None:
        """Stage ``init_fanout`` into *pipe*'s transaction (see AtomicTaskStateProtocol)."""
        assert isinstance(pipe, SQLTransactionBatch)  # noqa: S101

        async def _do_init(s: AsyncSession) -> None:
            await self._init_fanout_in_session(s, dag_run_id, fanout)

        pipe.add_op(_do_init)

    async def _init_fanout_in_session(
        self, session: AsyncSession, dag_run_id: ULID, fanout: FanoutInit
    ) -> None:
        run_str = str(dag_run_id)
        fanout_str = str(fanout.fanout_id)
        if fanout.instances:
            await session.execute(
                insert(dag_fanouts).values(
                    fanout_id=fanout_str, dag_run_id=run_str, open_instances=len(fanout.instances)
                )
            )
        for inst in fanout.instances:
            await session.execute(
                insert(dag_scopes).values(
                    scope_id=str(inst.scope_id),
                    dag_run_id=run_str,
                    fanout_id=fanout_str,
                    item_index=inst.item_index,
                    pending_count=1,
                )
            )
            await session.execute(
                insert(dag_scope_members).values(
                    scope_id=str(inst.scope_id),
                    task_id=str(inst.root_task_id),
                    dag_run_id=run_str,
                    pending=True,
                    marked=False,
                )
            )
        if fanout.parent_scope_id is not None:
            await self._register_in_session(
                session,
                dag_run_id,
                fanout.parent_scope_id,
                [fanout.fanout_id],
                registrant=fanout.registrant,
            )

    async def transact_on_records(
        self,
        task_ids: list[ULID],
        plan: Callable[
            [list[Task | None], frozenset[ULID]], Callable[[TransactionHandle], Awaitable[None]] | None
        ],
        *,
        runs: Sequence[ULID] = (),
    ) -> bool:
        """Lock the records, then the runs' rows, read them, and stage *plan*'s writes (see protocol)."""
        for attempt in range(1, _CREATE_CONFLICT_ATTEMPTS + 1):
            try:
                return await self._transact_once(task_ids, plan, runs)
            except TaskAlreadyExistsError:
                # A record read as absent was created by another writer before this commit:
                # the insert refused to overwrite it and everything rolled back. Plan again
                # from a fresh read, as Redis does after a WatchError. The fresh read finds
                # the record, so a second conflict needs yet another creator in between; one
                # that keeps recurring is a bug (a read that misses a stored row), raised
                # rather than retried forever.
                if attempt == _CREATE_CONFLICT_ATTEMPTS:
                    raise
        raise AssertionError("unreachable")  # pragma: no cover

    async def _transact_once(
        self,
        task_ids: list[ULID],
        plan: Callable[
            [list[Task | None], frozenset[ULID]], Callable[[TransactionHandle], Awaitable[None]] | None
        ],
        runs: Sequence[ULID],
    ) -> bool:
        pipe = self.pipeline(transaction=True)
        try:
            return await self._plan_and_commit(pipe, task_ids, plan, runs)
        finally:
            # As in atomic_save_if_status_results: close what the reads opened on any exit
            # but execute(), a BaseException included.
            await pipe.abort()

    async def _plan_and_commit(
        self,
        pipe: SQLTransactionBatch,
        task_ids: list[ULID],
        plan: Callable[
            [list[Task | None], frozenset[ULID]], Callable[[TransactionHandle], Awaitable[None]] | None
        ],
        runs: Sequence[ULID],
    ) -> bool:
        # Task rows first, in id order, as every status change locks its task row before
        # ``dag_runs``: the opposite order deadlocks against it on Postgres.
        by_id = await self._read_many_in_batch(pipe, task_ids, lock=self._use_for_update)
        cancelling: frozenset[ULID] = frozenset()
        if runs:
            session = await pipe._get_session()
            run_strs = sorted({str(r) for r in runs})
            stmt = (
                select(dag_runs.c.dag_run_id, dag_runs.c.cancelled_at)
                .where(dag_runs.c.dag_run_id.in_(run_strs))
                .order_by(dag_runs.c.dag_run_id)
            )
            if self._use_for_update:
                stmt = stmt.with_for_update()
            rows = (await session.execute(stmt)).all()
            cancelling = frozenset(ULID.from_str(r.dag_run_id) for r in rows if r.cancelled_at is not None)
            # An absent row could not be locked, and a creator holding a run row may have
            # written it before we got the row: read it again. Unlocked, so no task row is
            # locked after ``dag_runs``; nothing but another anchored creator writes a
            # record this fresh, and the anchor now excludes those.
            absent = [t for t, task in by_id.items() if task is None]
            if absent:
                by_id.update(await self._read_many_in_batch(pipe, absent, lock=False))
        stored = [by_id[t] for t in task_ids]
        # The plan decides from these reads, so its writes are held to them: a record read
        # as absent is created by an insert, which fails if another writer got there first.
        pipe.create_only = {str(t) for t, task in by_id.items() if task is None}
        stage = plan(stored, cancelling)
        if stage is not None:
            await stage(pipe)
        await pipe.execute()
        return stage is not None

    async def stage_register_scope_tasks(
        self,
        pipe: TransactionHandle,
        dag_run_id: ULID,
        scope_id: ULID,
        task_ids: list[ULID],
        *,
        registrant: ULID | None,
    ) -> None:
        """Stage ``register_scope_tasks`` into *pipe*'s transaction (see AtomicTaskStateProtocol)."""
        if not task_ids and registrant is None:
            return
        assert isinstance(pipe, SQLTransactionBatch)  # noqa: S101
        ids = list(task_ids)

        async def _register(s: AsyncSession) -> None:
            await self._register_in_session(s, dag_run_id, scope_id, ids, registrant=registrant)

        pipe.add_op(_register)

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
        async with self._sf() as session:
            async with session.begin():
                await self._register_in_session(
                    session, dag_run_id, scope_id, task_ids, registrant=registrant
                )

    async def close_scope_task(
        self, dag_run_id: ULID, scope_id: ULID, task_id: ULID, *, terminal_id: ULID | None
    ) -> ScopeCloseResult:
        """Close *task_id* in its scope and cascade to its fan-out (see TaskStateProtocol)."""
        run_str, scope_str, task_str = str(dag_run_id), str(scope_id), str(task_id)
        async with self._sf() as session:
            async with session.begin():
                lock = select(dag_scopes).where(dag_scopes.c.scope_id == scope_str)
                if self._use_for_update:
                    lock = lock.with_for_update()
                scope_row = (await session.execute(lock)).first()
                member = (
                    await session.execute(
                        select(dag_scope_members).where(
                            dag_scope_members.c.scope_id == scope_str,
                            dag_scope_members.c.task_id == task_str,
                            dag_scope_members.c.pending == True,  # noqa: E712
                        )
                    )
                ).first()
                if scope_row is None or member is None:
                    return ScopeCloseResult(remaining=-1)
                await session.execute(
                    update(dag_scope_members)
                    .where(dag_scope_members.c.scope_id == scope_str, dag_scope_members.c.task_id == task_str)
                    .values(pending=False, marked=False)
                )
                if not member.marked and terminal_id is not None and scope_row.fanout_id is not None:
                    async with session.begin_nested() as sp:
                        try:
                            await session.execute(
                                insert(dag_scope_terminals).values(
                                    scope_id=scope_str,
                                    task_id=str(terminal_id),
                                    dag_run_id=run_str,
                                    fanout_id=scope_row.fanout_id,
                                    item_index=scope_row.item_index,
                                )
                            )
                        except IntegrityError:
                            await sp.rollback()  # already recorded
                remaining = scope_row.pending_count - 1
                await session.execute(
                    update(dag_scopes)
                    .where(dag_scopes.c.scope_id == scope_str)
                    .values(pending_count=remaining)
                )
                if remaining > 0 or scope_row.fanout_id is None:
                    return ScopeCloseResult(remaining=remaining)
                fanout_lock = select(dag_fanouts.c.open_instances).where(
                    dag_fanouts.c.fanout_id == scope_row.fanout_id
                )
                if self._use_for_update:
                    fanout_lock = fanout_lock.with_for_update()
                fanout_row = (await session.execute(fanout_lock)).first()
                if fanout_row is None:
                    return ScopeCloseResult(remaining=0)
                still_open = fanout_row.open_instances - 1
                await session.execute(
                    update(dag_fanouts)
                    .where(dag_fanouts.c.fanout_id == scope_row.fanout_id)
                    .values(open_instances=still_open)
                )
                if still_open > 0:
                    return ScopeCloseResult(remaining=0)
                return ScopeCloseResult(remaining=0, completed_fanout=ULID.from_str(scope_row.fanout_id))

    async def get_scope_fanout(self, dag_run_id: ULID, scope_id: ULID) -> tuple[ULID, int] | None:
        """Return the scope's fan-out and its open-instance count (see TaskStateProtocol)."""
        async with self._sf() as session:
            row = (
                await session.execute(
                    select(dag_scopes.c.fanout_id, dag_fanouts.c.open_instances)
                    .select_from(
                        dag_scopes.outerjoin(dag_fanouts, dag_fanouts.c.fanout_id == dag_scopes.c.fanout_id)
                    )
                    .where(dag_scopes.c.scope_id == str(scope_id))
                )
            ).first()
            if row is None or row.fanout_id is None:
                return None
            return ULID.from_str(row.fanout_id), int(row.open_instances or 0)

    async def get_fanout_terminals(self, dag_run_id: ULID, fanout_id: ULID) -> list[ULID]:
        """Return the fan-out's terminals, in item order then id order (see TaskStateProtocol)."""
        async with self._sf() as session:
            result = await session.execute(
                select(dag_scope_terminals.c.task_id)
                .where(dag_scope_terminals.c.fanout_id == str(fanout_id))
                .order_by(dag_scope_terminals.c.item_index, dag_scope_terminals.c.task_id)
            )
            return [ULID.from_str(row.task_id) for row in result.all()]

    async def reopen_scope_task(self, dag_run_id: ULID, scope_id: ULID, task_id: ULID) -> None:
        """Clear the stuck task's registrant mark ahead of a resume."""
        async with self._sf() as session:
            async with session.begin():
                await self._reopen_in_session(session, scope_id, task_id)

    def stage_reopen_scope_task(
        self, pipe: TransactionHandle, dag_run_id: ULID, scope_id: ULID, task_id: ULID
    ) -> None:
        """Stage ``reopen_scope_task`` onto *pipe* (no execute)."""
        assert isinstance(pipe, SQLTransactionBatch)  # noqa: S101

        async def _reopen(s: AsyncSession) -> None:
            await self._reopen_in_session(s, scope_id, task_id)

        pipe.add_op(_reopen)

    @staticmethod
    async def _reopen_in_session(session: AsyncSession, scope_id: ULID, task_id: ULID) -> None:
        await session.execute(
            update(dag_scope_members)
            .where(dag_scope_members.c.scope_id == str(scope_id), dag_scope_members.c.task_id == str(task_id))
            .values(marked=False)
        )

    # ── DAG run index ───────────────────────────────────────────────────────

    async def get_dag_runs(self, pagination: DAGRunPagination) -> tuple[list[DAGRunSummary], int]:
        """Return a paginated list of DAG runs ordered by submission time."""
        async with self._sf() as session:
            total_result = await session.execute(select(func.count()).select_from(dag_runs))
            total: int = total_result.scalar() or 0
            result = await session.execute(
                select(dag_runs)
                .order_by(dag_runs.c.submitted_at)
                .limit(pagination.limit)
                .offset(pagination.offset)
            )
            entries = [
                DAGRunSummary(
                    dag_run_id=ULID.from_str(row.dag_run_id),
                    name=row.name,
                    # Once cancellation is requested, the raw "status" column is
                    # superseded here -- see get_dag_run's docstring for why this list
                    # view can't afford to distinguish CANCELLING from CANCELLED cheaply.
                    status=(
                        DagRunStatus.CANCELLING if row.cancelled_at is not None else DagRunStatus(row.status)
                    ),
                    submitted_at=_ensure_utc_nn(row.submitted_at),
                )
                for row in result.all()
            ]
        return entries, total

    async def get_dag_run(self, dag_run_id: ULID) -> DAGRunDetail | None:
        """Return DAGRunDetail for a DAG run, or None."""
        dag_run_id_str = str(dag_run_id)
        async with self._sf() as session:
            run_result = await session.execute(
                select(dag_runs).where(dag_runs.c.dag_run_id == dag_run_id_str)
            )
            run_row = run_result.first()
            if run_row is None:
                return None
            # A run's tasks are the tasks registered in it (pending or closed), as on Redis:
            # not every row carrying its dag_run_id. A fan-out's collector is saved at
            # dispatch, UNSUBMITTED, and joins the run only when it is submitted.
            task_result = await session.execute(
                select(dag_run_pending.c.task_id).where(dag_run_pending.c.dag_run_id == dag_run_id_str)
            )
            # ULIDs sort lexicographically by creation time; sort here so task_ids
            # is chronologically ordered regardless of the row order SQL returns.
            task_ids = sorted(ULID.from_str(row.task_id) for row in task_result.all())
        status = DagRunStatus(run_row.status)
        if run_row.cancelled_at is not None:
            # Once cancellation is requested, the raw "status" column (still being
            # written by record_dag_run_task_terminal's running/partial_failure/failed
            # recompute) is superseded here: a cancelled/cancelling run reports
            # CANCELLED once every registered task has reached a terminal outcome,
            # CANCELLING until then. Cancelled tasks never leave dag_run_pending (see
            # finalize_dag_run_task), so "pending count reaches 0" can't be used as the
            # settled signal -- completed+failed reaching the full task count can.
            settled = (run_row.completed_count + run_row.failed_count) >= len(task_ids)
            status = DagRunStatus.CANCELLED if settled else DagRunStatus.CANCELLING
        return DAGRunDetail(
            dag_run_id=dag_run_id,
            name=run_row.name,
            status=status,
            submitted_at=_ensure_utc_nn(run_row.submitted_at),
            task_ids=task_ids,
        )

    async def mark_dag_run_cancelling(self, dag_run_id: ULID) -> bool:
        """Record that cancellation was requested for this run, if it exists (see protocol)."""
        dag_run_id_str = str(dag_run_id)
        now = dt.datetime.now(dt.UTC)
        async with self._sf() as session:
            async with session.begin():
                await session.execute(
                    update(dag_runs)
                    .where(dag_runs.c.dag_run_id == dag_run_id_str, dag_runs.c.cancelled_at.is_(None))
                    .values(cancelled_at=now)
                )
                found = await session.execute(
                    select(dag_runs.c.dag_run_id).where(dag_runs.c.dag_run_id == dag_run_id_str)
                )
                return found.first() is not None

    async def is_dag_run_cancelling(self, dag_run_id: ULID) -> bool:
        """Cheap check: has cancellation been requested for this run."""
        dag_run_id_str = str(dag_run_id)
        async with self._sf() as session:
            result = await session.execute(
                select(dag_runs.c.cancelled_at).where(dag_runs.c.dag_run_id == dag_run_id_str)
            )
            row = result.first()
            return row is not None and row.cancelled_at is not None

    async def clear_dag_run_cancellation(self, dag_run_id: ULID) -> None:
        """Clear a previously-set cancellation marker. No-op if it wasn't set or the run is missing."""
        dag_run_id_str = str(dag_run_id)
        async with self._sf() as session:
            async with session.begin():
                await session.execute(
                    update(dag_runs).where(dag_runs.c.dag_run_id == dag_run_id_str).values(cancelled_at=None)
                )

    async def dag_run_fan_in_alive(self, dag_run_id: ULID) -> bool:
        """
        Report that SQL fan-in tracking is always alive, since it has no TTL.

        clean_dag_runs deletes fan-in and scope rows together with the run's own row, so
        StateManager.can_resume_dag_run's earlier get_dag_run check already covers the
        "tracking is gone" case.
        """
        return True

    async def refresh_dag_run_fan_in_ttl(self, dag_run_id: ULID, ttl: int | None = None) -> None:
        """No-op: SQL fan-in tracking has no TTL to refresh (see dag_run_fan_in_alive)."""

    async def discard_dag_run_fan_ins(self, dag_run_id: ULID) -> None:
        """Delete the run's fan-in rows and their anchors (see ``TaskStateProtocol``)."""
        async with self._sf() as session:
            async with session.begin():
                for table in (task_fan_in, fan_in_anchors):
                    await session.execute(delete(table).where(table.c.dag_run_id == str(dag_run_id)))

    async def clean_dag_runs(
        self, now: dt.datetime, max_age: dt.timedelta, *, include_in_progress: bool = False
    ) -> list[tuple[ULID, str]]:
        """
        Delete each idle DAG run whose last task finished more than ``max_age`` ago, whole.

        Same rules as the Redis backends (``SharedTaskAdapterMixin.clean_dag_runs``): the
        run's own rows, its tracking and its tasks' rows go together, and a run is kept
        while a pending task is in flight or until ``max_age`` has passed since its last
        task finished. ``include_in_progress`` goes by submission age alone. Returns the
        scheduled tasks deleted (see ``TaskStateProtocol.clean_dag_runs``).
        """
        cutoff = now - max_age
        async with self._sf() as session:
            async with session.begin():
                aged = await session.execute(
                    select(dag_runs.c.dag_run_id).where(dag_runs.c.submitted_at < cutoff)
                )
                aged_ids = [row.dag_run_id for row in aged.all()]
                if not aged_ids:
                    return []
                held: set[str] = set()
                if not include_in_progress:
                    if self._use_for_update:
                        # Lock the runs' task rows (id order, as a spawn or a resume takes
                        # them) before reading their statuses: a resume committing between
                        # this read and the delete would otherwise have its requeued tasks
                        # deleted with the run. One that commits first is read as in flight;
                        # one that comes after waits, then finds its task gone. SQLite needs
                        # no lock: BEGIN IMMEDIATE holds the write lock from the start.
                        await session.execute(
                            select(tasks.c.id)
                            .where(tasks.c.dag_run_id.in_(aged_ids))
                            .order_by(tasks.c.id)
                            .with_for_update()
                        )
                    # A pending member with no tasks row reads as None: a lost record, not in flight.
                    pending = await session.execute(
                        select(dag_run_pending.c.dag_run_id, tasks.c.status)
                        .select_from(
                            dag_run_pending.outerjoin(tasks, tasks.c.id == dag_run_pending.c.task_id)
                        )
                        .where(
                            dag_run_pending.c.dag_run_id.in_(aged_ids),
                            dag_run_pending.c.closed.is_(False),
                        )
                    )
                    statuses: dict[str, list[TaskStatus | None]] = {}
                    for row in pending.all():
                        statuses.setdefault(row.dag_run_id, []).append(
                            TaskStatus(row.status) if row.status else None
                        )
                    held = {run_id for run_id, sts in statuses.items() if dag_run_in_progress(sts)}
                    recent = await session.execute(
                        select(tasks.c.dag_run_id)
                        .where(tasks.c.dag_run_id.in_(aged_ids), tasks.c.completed_at >= cutoff)
                        .distinct()
                    )
                    held.update(row.dag_run_id for row in recent.all())
                stale_ids = [run_id for run_id in aged_ids if run_id not in held]
                if not stale_ids:
                    return []
                scheduled_rows = await session.execute(
                    select(tasks.c.id, tasks.c.queue).where(
                        tasks.c.dag_run_id.in_(stale_ids), tasks.c.status == TaskStatus.SCHEDULED.value
                    )
                )
                scheduled = [(ULID.from_str(row.id), row.queue) for row in scheduled_rows.all()]
                for table in (
                    dag_runs,
                    dag_run_pending,
                    dag_run_outcomes,
                    dag_fanouts,
                    dag_scopes,
                    dag_scope_members,
                    dag_scope_terminals,
                    task_fan_in,
                    fan_in_anchors,
                    tasks,  # task_queue rows cascade
                ):
                    await session.execute(delete(table).where(table.c.dag_run_id.in_(stale_ids)))
        return scheduled

    async def register_dag_run_task(self, dag_run_id: ULID, task_id: ULID, *, closed: bool) -> None:
        """Add task_id straight to the run's membership rows (see TaskStateProtocol)."""
        async with self._sf() as session:
            async with session.begin():
                async with session.begin_nested() as sp:
                    try:
                        await session.execute(
                            insert(dag_run_pending).values(
                                dag_run_id=str(dag_run_id), task_id=str(task_id), closed=closed
                            )
                        )
                    except IntegrityError:
                        # Already a member: idempotent, same as the Redis SADD.
                        await sp.rollback()

    def stage_register_dag_run_task(
        self, pipe: TransactionHandle, dag_run_id: ULID, task_id: ULID, *, closed: bool
    ) -> None:
        """Stage register_dag_run_task's membership insert onto pipe (see AtomicTaskStateProtocol)."""
        assert isinstance(pipe, SQLTransactionBatch)  # noqa: S101
        dag_run_id_str = str(dag_run_id)
        task_id_str = str(task_id)

        async def _register(s: AsyncSession) -> None:
            async with s.begin_nested() as sp:
                try:
                    await s.execute(
                        insert(dag_run_pending).values(
                            dag_run_id=dag_run_id_str, task_id=task_id_str, closed=closed
                        )
                    )
                except IntegrityError:
                    # Already a member: idempotent, same as the Redis SADD.
                    await sp.rollback()

        pipe.add_op(_register)

    async def _close_in_session(self, session: AsyncSession, dag_run_id: ULID, task_id: ULID) -> int:
        """
        Close task_id out of the run's pending rows inside *session*; return the remaining count.

        Shared by ``close_dag_run_task`` (its own transaction) and
        ``stage_close_dag_run_task`` (a caller's batch), so the two cannot drift.
        Returns -1 if task_id was not pending. The close that leaves nothing pending also
        marks the run complete when it recorded no failure, in the same transaction, so
        no crash can leave a run with nothing pending still reporting 'running'.
        """
        dag_run_id_str = str(dag_run_id)
        # Lock the run's single dag_runs row as a mutex before reading/writing
        # dag_run_pending. Without this, two siblings closing concurrently under
        # READ COMMITTED (e.g. Postgres) can each run their COUNT before the
        # other's UPDATE commits, so both compute a stale remaining > 0 and the
        # fast-path sweep never fires. Locking this one anchor row serializes
        # closers for the run without taking a lock proportional to the run's
        # size (locking every dag_run_pending row would itself serialize what
        # should be independent, concurrent completions). This is a no-op on
        # SQLite, which has no concurrent-writer MVCC race to guard against here.
        lock_stmt = select(dag_runs.c.dag_run_id).where(dag_runs.c.dag_run_id == dag_run_id_str)
        if self._use_for_update:
            lock_stmt = lock_stmt.with_for_update()
        await session.execute(lock_stmt)

        result = await session.execute(
            update(dag_run_pending)
            .where(
                dag_run_pending.c.dag_run_id == dag_run_id_str,
                dag_run_pending.c.task_id == str(task_id),
                dag_run_pending.c.closed == False,  # noqa: E712
            )
            .values(closed=True)
        )
        if result.rowcount == 0:  # type: ignore[attr-defined]
            return -1
        count_result = await session.execute(
            select(func.count())
            .select_from(dag_run_pending)
            .where(
                dag_run_pending.c.dag_run_id == dag_run_id_str,
                dag_run_pending.c.closed == False,  # noqa: E712
            )
        )
        remaining = count_result.scalar() or 0
        if remaining == 0:
            await session.execute(
                update(dag_runs)
                .where(dag_runs.c.dag_run_id == dag_run_id_str, dag_runs.c.failed_count == 0)
                .values(status=DagRunStatus.COMPLETE.value)
            )
        return remaining

    async def close_dag_run_task(self, dag_run_id: ULID, task_id: ULID) -> int:
        """
        Mark task_id resolved in the DAG run's pending set and return the remaining count.

        Returns -1 if task_id was not pending (already closed, or the run's pending
        rows were swept by clean_dag_runs).
        """
        async with self._sf() as session:
            async with session.begin():
                return await self._close_in_session(session, dag_run_id, task_id)

    def stage_close_dag_run_task(self, pipe: TransactionHandle, dag_run_id: ULID, task_id: ULID) -> None:
        """
        Stage close_dag_run_task onto pipe (AtomicDagRunProtocol).

        The op's result is ``[removed, remaining]``, the same shape the Redis Lua script
        returns (``[0, -1]`` when the task was not pending), so ``StateManager`` reads it
        the same way on every backend. The anchor-row lock is taken inside the batch's
        transaction; staged after ``stage_record_dag_run_task_terminal``, whose UPDATE
        already holds that row, it re-acquires a lock this transaction owns.
        """
        assert isinstance(pipe, SQLTransactionBatch)  # noqa: S101

        async def _close(s: AsyncSession) -> list[int]:
            remaining = await self._close_in_session(s, dag_run_id, task_id)
            return [0, -1] if remaining == -1 else [1, remaining]

        pipe.add_op(_close)

    async def _outcomes_in_session(
        self, session: AsyncSession, dag_run_id: ULID, mode: str, task_ids: list[ULID]
    ) -> None:
        """
        Record (*mode* ``failed``/``completed``) or forget (``forget``) per-task outcomes.

        The run's ``failed_count``/``completed_count`` move by what changed (so a write
        costs the same however large the run) and its status is recomputed, but only when
        a row changed: recording an outcome twice is a no-op. The run's ``dag_runs`` row is locked first, as in ``_close_in_session``,
        so concurrent writers for one run serialise and each counts the other's rows. A
        missing run (already swept) is a no-op.
        """
        dag_run_id_str = str(dag_run_id)
        lock_stmt = select(dag_runs.c.failed_count, dag_runs.c.completed_count).where(
            dag_runs.c.dag_run_id == dag_run_id_str
        )
        if self._use_for_update:
            lock_stmt = lock_stmt.with_for_update()
        run_row = (await session.execute(lock_stmt)).first()
        if run_row is None:
            return
        ids = [str(t) for t in task_ids]
        existing = {
            row.task_id: row.outcome
            for row in (
                await session.execute(
                    select(dag_run_outcomes.c.task_id, dag_run_outcomes.c.outcome).where(
                        dag_run_outcomes.c.dag_run_id == dag_run_id_str,
                        dag_run_outcomes.c.task_id.in_(ids),
                    )
                )
            ).all()
        }
        if mode == "forget":
            if not existing:
                return
            changed = list(existing)
        else:
            changed = [t for t in ids if existing.get(t) != mode]
            if not changed:
                return
        await session.execute(
            delete(dag_run_outcomes).where(
                dag_run_outcomes.c.dag_run_id == dag_run_id_str,
                dag_run_outcomes.c.task_id.in_(changed),
            )
        )
        if mode != "forget":
            await session.execute(
                insert(dag_run_outcomes),
                [{"dag_run_id": dag_run_id_str, "task_id": t, "outcome": mode} for t in changed],
            )
        # The counts move by exactly what this write changed: each changed task leaves its
        # old outcome (if any) and takes the new one (none, to forget). The run's row is
        # locked above, so no other outcome write lands between the read and this, and
        # the stored counts stay equal to a recount of the outcome rows. Recounting them
        # here instead read every outcome of the run on every write: n^2 rows for a run of n.
        new = None if mode == "forget" else mode
        failed = int(run_row.failed_count or 0)
        completed = int(run_row.completed_count or 0)
        for t in changed:
            old = existing.get(t)
            failed += (new == "failed") - (old == "failed")
            completed += (new == "completed") - (old == "completed")
        if failed == 0:
            status = DagRunStatus.RUNNING
        else:
            status = DagRunStatus.PARTIAL_FAILURE if completed else DagRunStatus.FAILED
        await session.execute(
            update(dag_runs)
            .where(dag_runs.c.dag_run_id == dag_run_id_str)
            .values(failed_count=failed, completed_count=completed, status=status.value)
        )

    def stage_record_dag_run_task_terminal(
        self, pipe: TransactionHandle, dag_run_id: ULID, task_id: ULID, outcome: DagRunOutcome
    ) -> None:
        """Stage ``record_dag_run_task_terminal`` onto pipe (AtomicDagRunTerminalProtocol)."""
        assert isinstance(pipe, SQLTransactionBatch)  # noqa: S101

        async def _record(s: AsyncSession) -> None:
            await self._outcomes_in_session(s, dag_run_id, outcome, [task_id])

        pipe.add_op(_record)

    async def record_dag_run_task_terminal(
        self, dag_run_id: ULID, task_id: ULID, outcome: DagRunOutcome
    ) -> None:
        """Record *task_id*'s outcome in its run, replacing any earlier one, and recompute the run's status."""
        async with self._sf() as session:
            async with session.begin():
                await self._outcomes_in_session(session, dag_run_id, outcome, [task_id])

    def stage_forget_dag_run_task_outcomes(
        self, pipe: TransactionHandle, dag_run_id: ULID, task_ids: list[ULID]
    ) -> None:
        """Stage ``forget_dag_run_task_outcomes`` onto pipe (no execute)."""
        assert isinstance(pipe, SQLTransactionBatch)  # noqa: S101

        async def _forget(s: AsyncSession) -> None:
            await self._outcomes_in_session(s, dag_run_id, "forget", task_ids)

        pipe.add_op(_forget)

    async def forget_dag_run_task_outcomes(self, dag_run_id: ULID, task_ids: list[ULID]) -> None:
        """Drop the recorded outcomes of tasks about to run again, and recompute the run's status."""
        if not task_ids:
            return
        async with self._sf() as session:
            async with session.begin():
                await self._outcomes_in_session(session, dag_run_id, "forget", task_ids)

    # ── Lifecycle ───────────────────────────────────────────────────────────

    async def ensure_index(self) -> None:
        """No-op: indexes are created by run_migrations."""

    async def drop_stale_indexes(self) -> list[str]:
        """No-op: SQL indexes are managed by run_migrations, not versioned per-generation."""
        return []

    async def delete_tasks_if(
        self, task_ids: Sequence[ULID], deletable: Callable[[Task], bool]
    ) -> list[Task]:
        """
        Delete each task whose row, read under its lock, satisfies *deletable* (see ``TaskStateProtocol``).

        Rows are locked in id order, as every other guarded write takes them; the queue
        row cascades with the task row, and the heartbeat and cancel request live on it.
        """
        ids = sorted({str(t) for t in task_ids})
        if not ids:
            return []
        deleted: list[Task] = []
        async with self._sf() as session:
            async with session.begin():
                for chunk in _chunks(ids):
                    stmt = select(tasks).where(tasks.c.id.in_(chunk)).order_by(tasks.c.id)
                    if self._use_for_update:
                        stmt = stmt.with_for_update()
                    rows = (await session.execute(stmt)).all()
                    deleted.extend(t for t in map(_row_to_task, rows) if deletable(t))
                for chunk in _chunks([str(t.id) for t in deleted]):
                    await session.execute(delete(tasks).where(tasks.c.id.in_(chunk)))
        return deleted

    async def clean_terminal_tasks(self, now: dt.datetime, max_age: dt.timedelta) -> None:
        """Delete terminal tasks older than ``max_age``; DAG tasks go with their run (clean_dag_runs)."""
        cutoff = now - max_age
        statuses = [s.value for s in TaskStatus.terminal_statuses()]
        async with self._sf() as session:
            async with session.begin():
                await session.execute(
                    delete(tasks).where(
                        tasks.c.status.in_(statuses),
                        tasks.c.completed_at < cutoff,
                        tasks.c.dag_run_id.is_(None),  # deleted with its run by clean_dag_runs
                    )
                )
