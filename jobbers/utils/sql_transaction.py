"""
SQLTransactionBatch — a TransactionHandle backed by a SQLAlchemy session.

Collects async callables staged by ``stage_*`` adapter methods and executes them
all within a single database transaction when ``execute()`` is called.  Satisfies
``TransactionHandle`` structurally: it exposes ``async execute() -> list[object]``.

Like a Redis pipeline, ``execute()`` returns one result per staged op, in staging
order. Most ops return ``None``; an op whose caller needs a value back (the staged
``close_dag_run_task``'s remaining count) returns it.

Ops staged with ``add_mergeable`` under one kind, back to back, run as one op over all
their items (a bulk ``INSERT`` instead of one statement per task), in the place of the
first: nothing staged between them, so nothing else moves relative to them. A merged op
returns one result per op it stands for, so the results keep their shape.

Usage::

    batch = SQLTransactionBatch(session_factory)
    adapter.stage_save(batch, task)
    adapter.stage_submit_task(batch, task)
    await batch.execute()  # commits atomically; rollback on any error
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


class _MergedOp:
    """Consecutive ``add_mergeable`` items of one kind, run together."""

    def __init__(
        self,
        kind: str,
        run: Callable[[AsyncSession, list[Any]], Awaitable[list[object]]],
    ) -> None:
        self.kind = kind
        self.run = run
        self.items: list[Any] = []

    async def __call__(self, session: AsyncSession) -> list[object]:
        return await self.run(session, self.items)


class SQLTransactionBatch:
    """Staged SQL operations executed in a single transaction."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory
        self._session: AsyncSession | None = None
        self._ops: list[Callable[[AsyncSession], Awaitable[object]]] = []
        # Ids of records the transaction decided are absent: a staged save of one inserts
        # rather than upserts, so a row another writer created meanwhile makes the commit
        # fail (``TaskAlreadyExistsError``) instead of being overwritten. Set by
        # ``SQLTaskState.transact_on_records``, which then plans again from a fresh read.
        self.create_only: set[str] = set()

    async def _get_session(self) -> AsyncSession:
        """Return the open session, creating and beginning a transaction if needed."""
        if self._session is None:
            self._session = self._session_factory()
            await self._session.begin()
        return self._session

    async def abort(self) -> None:
        """Close and discard the session after a failure outside execute()'s own try/finally."""
        if self._session is not None:
            await self._session.close()
            self._session = None

    def add_op(self, op: Callable[[AsyncSession], Awaitable[object]]) -> None:
        """Append a coroutine-returning callable to the batch; its return value is its result."""
        self._ops.append(op)

    def add_mergeable(
        self,
        kind: str,
        item: Any,
        run: Callable[[AsyncSession, list[Any]], Awaitable[list[object]]],
    ) -> None:
        """
        Stage *item*; back-to-back items of one *kind* run as one op, ``run(session, items)``.

        *run* returns one result per op the items stand for (see the module docstring).
        """
        last = self._ops[-1] if self._ops else None
        if not (isinstance(last, _MergedOp) and last.kind == kind):
            last = _MergedOp(kind, run)
            self._ops.append(last)
        last.items.append(item)

    async def execute(self) -> list[object]:
        """Run all staged operations in order and commit; rollback on any error. Returns each op's result."""
        session = await self._get_session()
        results: list[object] = []
        try:
            for op in self._ops:
                result = await op(session)
                if isinstance(op, _MergedOp):
                    results.extend(cast("list[object]", result))
                else:
                    results.append(result)
            await session.commit()
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()
            self._session = None
        return results
