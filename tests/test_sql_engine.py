"""
SQLite transactions roll back whole, savepoints included (``create_sql_engine``).

Python's SQLite driver sends no ``BEGIN`` before a ``SAVEPOINT``, so a savepoint that ran
first opened the transaction itself and committed it when it ended: a transaction that
then failed kept everything written up to there. The crash-point sweep found it as a
fan-out dispatch killed partway through leaving its collector's record behind, which a
resume read as proof the fan-out had run.
"""

from __future__ import annotations

import asyncio

import pytest
from sqlalchemy import Column, Integer, MetaData, Table, insert, select
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine
from ulid import ULID

from jobbers.adapters.sql.task_state import SQLTaskState
from jobbers.models.task import Task, TaskAlreadyExistsError
from jobbers.utils.sql_engine import create_sql_engine

_md = MetaData()
_rows = Table("rows", _md, Column("id", Integer, primary_key=True))


async def _rows_left_after_a_failed_transaction(engine: AsyncEngine) -> int:
    async with engine.begin() as conn:
        await conn.run_sync(_md.create_all)
    factory = async_sessionmaker(engine)
    session = factory()
    try:
        await session.execute(select(_rows))  # a read first, as transact_on_records does
        async with session.begin_nested():
            await session.execute(insert(_rows).values(id=1))
        raise RuntimeError("the transaction fails after the savepoint")
    except RuntimeError:
        await session.rollback()
    finally:
        await session.close()
    async with factory() as check:
        return len((await check.execute(select(_rows))).all())


@pytest.mark.asyncio
@pytest.mark.parametrize("where", ["memory", "file"])
async def test_a_failed_transaction_keeps_nothing_its_savepoint_wrote(where, tmp_path):
    url = "sqlite+aiosqlite:///:memory:" if where == "memory" else f"sqlite+aiosqlite:///{tmp_path / 'j.db'}"
    engine = create_sql_engine(url)
    try:
        assert await _rows_left_after_a_failed_transaction(engine) == 0
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_the_driver_alone_commits_a_savepoint_early():
    """Pins the quirk create_sql_engine works around: drop the hooks and the row survives."""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    try:
        assert await _rows_left_after_a_failed_transaction(engine) == 1
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_foreign_keys_are_on():
    engine = create_sql_engine("sqlite+aiosqlite:///:memory:")
    try:
        async with engine.connect() as conn:
            assert (await conn.exec_driver_sql("PRAGMA foreign_keys")).scalar() == 1
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_a_create_conflict_that_keeps_recurring_raises(session_factory, monkeypatch):
    """transact_on_records replans after a create conflict, but not forever."""
    state = SQLTaskState(session_factory)
    attempts = 0

    async def _always_conflicts(*args, **kwargs):
        nonlocal attempts
        attempts += 1
        raise TaskAlreadyExistsError(ULID())

    monkeypatch.setattr(state, "_transact_once", _always_conflicts)
    task = Task(id=ULID(), name="t", version=0)
    with pytest.raises(TaskAlreadyExistsError):
        await state.transact_on_records([task.id], lambda stored, cancelling: None)
    assert attempts == 5


@pytest.mark.asyncio
async def test_two_transactions_that_read_then_write_both_commit(tmp_path):
    """
    Two concurrent read-then-write transactions take turns instead of one failing.

    Under a deferred BEGIN both read, then both try to write, and SQLite refuses the second
    at once (``database is locked``) to avoid a deadlock: a redo's spawn and its heartbeat
    refresh failed that way. BEGIN IMMEDIATE makes the second wait for the first.
    """
    engine = create_sql_engine(f"sqlite+aiosqlite:///{tmp_path / 'j.db'}")
    try:
        async with engine.begin() as conn:
            await conn.run_sync(_md.create_all)
        factory = async_sessionmaker(engine)
        second_started = asyncio.Event()

        async def first() -> None:
            async with factory() as s, s.begin():
                await s.execute(select(_rows))
                await second_started.wait()
                await asyncio.sleep(0.2)  # the second is now trying to begin, or has read
                await s.execute(insert(_rows).values(id=1))

        async def second() -> None:
            await asyncio.sleep(0.05)  # after the first has read
            second_started.set()
            async with factory() as s, s.begin():
                await s.execute(select(_rows))
                await s.execute(insert(_rows).values(id=2))

        await asyncio.gather(first(), second())
        async with factory() as check:
            assert sorted(r.id for r in (await check.execute(select(_rows))).all()) == [1, 2]
    finally:
        await engine.dispose()
