"""Create SQLAlchemy async engines whose transactions really are transactions on SQLite."""

from __future__ import annotations

import os
from typing import Any

from sqlalchemy import event
from sqlalchemy.engine import Connection, make_url
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine


def jobbers_sql_path() -> str:
    """Return the URL of Jobbers' own SQL database: ``$SQL_PATH``, or a SQLite file."""
    return os.environ.get("SQL_PATH", "sqlite+aiosqlite:///jobbers.db")


def create_sql_engine(url: Any, **kwargs: Any) -> AsyncEngine:
    """
    Create an async engine, making SQLite emit ``BEGIN`` itself.

    Python's SQLite driver opens a transaction only before a write, never before a
    ``SAVEPOINT``. So a savepoint (``session.begin_nested()``) that ran first opened the
    transaction itself, and leaving it committed: everything written up to there survived
    a rollback of the transaction around it. Every create-only insert, run registration and
    fan-in insert runs in a savepoint, so a failed transaction could keep half its writes.

    The fix is SQLAlchemy's documented recipe for pysqlite/aiosqlite: turn the driver's own
    transaction handling off and send ``BEGIN`` when SQLAlchemy starts a transaction.

    It sends ``BEGIN IMMEDIATE``, which takes SQLite's write lock at the start, so
    transactions take turns (waiting up to the driver's busy timeout, 5 s by default). A
    deferred ``BEGIN`` takes it at the first write, and two transactions that both read
    and then write (a guarded read, then the write it decides) find SQLite refusing the
    second at once rather than waiting, to avoid a deadlock: ``database is locked``.
    SQLite allows one writer at a time anyway; a deployment that needs more uses Postgres.
    Foreign keys are switched on, as SQLite leaves them off by default. Other databases are
    untouched.
    """
    engine = create_async_engine(url, **kwargs)
    if make_url(url).get_backend_name() == "sqlite":
        install_sqlite_transactions(engine)
    return engine


def _on_connect(dbapi_conn: Any, connection_record: object) -> None:
    dbapi_conn.isolation_level = None
    cursor = dbapi_conn.cursor()
    cursor.execute("PRAGMA foreign_keys=ON")
    cursor.close()


def _on_begin(conn: Connection) -> None:
    conn.exec_driver_sql("BEGIN IMMEDIATE")


def install_sqlite_transactions(engine: AsyncEngine) -> None:
    """Install the SQLite connect and begin hooks on *engine* (see ``create_sql_engine``)."""
    event.listen(engine.sync_engine, "connect", _on_connect)
    event.listen(engine.sync_engine, "begin", _on_begin)


def sends_its_own_begin(engine: AsyncEngine) -> bool:
    """Whether *engine* has the hooks ``install_sqlite_transactions`` adds."""
    return event.contains(engine.sync_engine, "begin", _on_begin)
