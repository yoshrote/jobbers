"""
Migration runner: applies the Jobbers schema, then app migrations.

``jobbers_migrate`` first creates the core Jobbers tables (``create_all``, as before),
then applies each loaded app's migrations in dependency order. Apps are chosen the same
way as for the runners: ``--app`` > ``JOBBERS_APPS`` > the ``JOBBERS_CONFIG`` file.

- ``--status`` prints app / expected / applied / pending and changes nothing.
- ``--dry-run`` prints what would be applied and changes nothing.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
from typing import TYPE_CHECKING, TextIO

import redis.asyncio as redis
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from jobbers.migrations.schema import TABLE_GROUPS, metadata

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlalchemy import Table

    from jobbers.apps.migrations import AppMigrationStatus

logger = logging.getLogger(__name__)


async def run_migrations(
    engine: AsyncEngine,
    features: set[str] | None = None,
) -> None:
    """
    Create tables and indexes (idempotent — safe to call on an existing database).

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
        await conn.run_sync(lambda c: metadata.create_all(c, tables=tables))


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


async def migrate_core() -> None:
    """Apply the core Jobbers schema to the configured database, plus any RedisJSON indexes."""
    from jobbers.db import needed_sql_features

    db_path = os.environ.get("SQL_PATH", "sqlite+aiosqlite:///jobbers.db")
    engine = create_async_engine(db_path)
    try:
        await run_migrations(engine, features=needed_sql_features())
    finally:
        await engine.dispose()

    if os.environ.get("ROUTING_BACKEND", "sql") == "redis_json":
        redis_url = os.environ.get("REDIS_URL", "redis://localhost:6379")
        await ensure_redis_json_routing_indexes(redis_url)


def format_status_table(statuses: Sequence[AppMigrationStatus]) -> str:
    """Render app migration statuses as a plain-text table."""
    header = ("APP", "EXPECTED", "APPLIED", "PENDING", "STATUS")
    rows = [
        (
            st.app,
            str(st.expected),
            str(st.applied_version),
            ",".join(map(str, st.pending_ids)) or "-",
            st.status.value + (f" (unknown ids: {','.join(map(str, st.ahead_ids))})" if st.ahead_ids else ""),
        )
        for st in statuses
    ]
    if not rows:
        return "No apps loaded."
    widths = [max(len(r[i]) for r in [header, *rows]) for i in range(len(header))]
    lines = ["  ".join(cell.ljust(w) for cell, w in zip(r, widths)).rstrip() for r in [header, *rows]]
    for st in statuses:
        lines.extend(f"  {st.app}: {err}" for err in st.errors)
    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    from jobbers.apps.loader import add_app_arguments

    parser = argparse.ArgumentParser(
        prog="jobbers_migrate", description="Apply the Jobbers schema and app migrations"
    )
    add_app_arguments(parser, task_module=False)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--status", action="store_true", help="Show app migration status and exit")
    mode.add_argument("--dry-run", action="store_true", help="Show what would be applied; change nothing")
    return parser


async def run_cli(args: argparse.Namespace | None = None, out: TextIO | None = None) -> int:
    """
    CLI entry point; returns the process exit code.

    With no apps configured this is exactly the old behaviour: core schema only.
    """
    from jobbers.apps.environment import environment_migrator
    from jobbers.apps.loader import load_apps

    args = args if args is not None else build_parser().parse_args([])
    out = out or sys.stdout
    runtime = load_apps("migrate", args.apps)
    apps = runtime.apps

    if args.status:
        async with environment_migrator(with_routing_backend=False) as migrator:
            statuses = [await migrator.status(app) for app in apps]
        print(format_status_table(statuses), file=out)
        return 0

    if args.dry_run:
        print("Dry run: nothing will be changed.", file=out)
        print("Would ensure core Jobbers tables (create_all).", file=out)
    else:
        await migrate_core()

    if not apps:
        return 0

    # A dry run only reads ledgers, so it must not run hooks: they may write data or
    # call external services.
    if not args.dry_run:
        await runtime.startup()
    try:
        async with environment_migrator() as migrator:
            for app in apps:
                done = await migrator.apply(app, dry_run=args.dry_run)
                verb = "would apply" if args.dry_run else "applied"
                if done:
                    for m in done:
                        print(f"{app.name}: {verb} {m.id} ({m.name}) [{m.target}]", file=out)
                else:
                    print(f"{app.name}: up to date (schema version {app.schema_version})", file=out)
    finally:
        if not args.dry_run:
            await runtime.shutdown()
    return 0


def main(argv: Sequence[str] | None = None) -> None:
    """Run the synchronous entry point used by the ``jobbers_migrate`` console script."""
    from jobbers.apps import AppError

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    args = build_parser().parse_args(argv)
    try:
        code = asyncio.run(run_cli(args))
    except AppError as exc:
        print(f"jobbers_migrate: {exc}", file=sys.stderr)
        code = 1
    sys.exit(code)


if __name__ == "__main__":
    main()
