"""Migration runner: applies the Jobbers schema to the SQL database."""

from __future__ import annotations

import asyncio
import os
from typing import TYPE_CHECKING

import redis.asyncio as redis
from sqlalchemy import inspect
from sqlalchemy.schema import CreateColumn

from jobbers.migrations.schema import TABLE_GROUPS, metadata
from jobbers.utils.sql_engine import create_sql_engine

if TYPE_CHECKING:
    from sqlalchemy import Connection, Table
    from sqlalchemy.ext.asyncio import AsyncEngine


class SchemaMismatchError(RuntimeError):
    """The database has a table this release cannot bring up to date by adding to it."""


async def run_migrations(
    engine: AsyncEngine,
    features: set[str] | None = None,
) -> None:
    """
    Create tables and indexes, and bring existing tables up to date (idempotent).

    ``create_all`` creates a missing table but never changes an existing one, so after it
    runs, ``_upgrade_existing_tables`` adds whatever an existing table lacks: columns this
    release added (each is nullable or has a server default, so existing rows get a value)
    and indexes. Anything it cannot fix by adding raises ``SchemaMismatchError`` before
    changing anything; see that function for what counts.

    ``features`` controls which table groups are created:

    - ``None`` (default) — create all tables (backward-compatible behaviour).
    - A set of feature names (``"routing"``, ``"task_state"``, ``"dead_letter"``,
      ``"task_schedule"``, ``"cron_dag"``) — create only the tables for those
      features. An empty set creates nothing (distinct from ``None`` -- this is
      what an all-non-SQL deployment should get).
    """
    tables: list[Table] | None
    if features is None:
        tables = None
    else:
        tables = [t for f in features for t in TABLE_GROUPS.get(f, [])]
    async with engine.begin() as conn:
        await conn.run_sync(lambda c: _upgrade_existing_tables(c, tables))
        await conn.run_sync(lambda c: metadata.create_all(c, tables=tables))


def _upgrade_existing_tables(conn: Connection, tables: list[Table] | None) -> None:
    """
    Add the columns and indexes an existing table lacks, or refuse with what is wrong.

    Refused, before anything is changed:

    - a missing column that is NOT NULL with no server default: existing rows would have
      no value for it;
    - a column the schema no longer has that is NOT NULL with no default: every insert,
      which does not name it, would fail.

    Column types are not compared (reflected types differ from declared ones by dialect),
    and a column the schema no longer has that is nullable or has a default is left
    alone: inserts don't need it, and dropping data is not this function's call.
    """
    inspector = inspect(conn)
    problems: list[str] = []
    to_add: list[tuple[Table, list[str]]] = []
    for table in tables if tables is not None else list(metadata.sorted_tables):
        if not inspector.has_table(table.name):
            continue  # create_all creates it whole
        existing = {c["name"]: c for c in inspector.get_columns(table.name)}
        adds: list[str] = []
        for column in table.columns:
            if column.name in existing:
                continue
            if not column.nullable and column.server_default is None:
                problems.append(
                    f"{table.name}.{column.name} is missing and is NOT NULL with no server default"
                )
            else:
                adds.append(column.name)
        for name, info in existing.items():
            if name not in table.c and not info["nullable"] and info.get("default") is None:
                problems.append(
                    f"{table.name}.{name} is no longer in the schema but is NOT NULL with no default"
                )
        if adds:
            to_add.append((table, adds))
    if problems:
        raise SchemaMismatchError(
            "The database schema cannot be upgraded in place; recreate the database or fix these by hand: "
            + "; ".join(problems)
        )
    for table, adds in to_add:
        for name in adds:
            ddl = CreateColumn(table.c[name]).compile(dialect=conn.dialect)
            conn.exec_driver_sql(
                f"ALTER TABLE {conn.dialect.identifier_preparer.format_table(table)} ADD COLUMN {ddl}"
            )
    for table in tables if tables is not None else list(metadata.sorted_tables):
        if inspector.has_table(table.name):
            for index in table.indexes:
                index.create(conn, checkfirst=True)


async def ensure_redis_json_routing_indexes(redis_url: str) -> None:
    """Create the RedisJSON routing backend's RediSearch indexes (idempotent)."""
    from jobbers.adapters.redis_json import RedisJSONRoutingBackend
    from jobbers.db import REDIS_PROTOCOL_VERSION

    # socket_timeout=None: see the matching comment in db.py:get_client().
    client = redis.from_url(
        redis_url, protocol=REDIS_PROTOCOL_VERSION, legacy_responses=False, socket_timeout=None
    )
    try:
        await RedisJSONRoutingBackend(client).ensure_indexes()
    finally:
        await client.close()


async def run_cli() -> None:
    """CLI entry point: apply the schema to the configured database, plus any RedisJSON indexes."""
    from jobbers.db import needed_sql_features

    db_path = os.environ.get("SQL_PATH", "sqlite+aiosqlite:///jobbers.db")
    engine = create_sql_engine(db_path)
    try:
        await run_migrations(engine, features=needed_sql_features())
    finally:
        await engine.dispose()

    if os.environ.get("ROUTING_BACKEND", "sql") == "redis_json":
        redis_url = os.environ.get("REDIS_URL", "redis://localhost:6379")
        await ensure_redis_json_routing_indexes(redis_url)


def main() -> None:
    """Run the synchronous entry point used by the ``jobbers_migrate`` console script."""
    asyncio.run(run_cli())


if __name__ == "__main__":
    main()
