"""Build an :class:`~jobbers.apps.migrations.AppMigrator` for this deployment's configured stores."""

from __future__ import annotations

import contextlib
import logging
from typing import TYPE_CHECKING

from jobbers.apps.migrations import AppMigrator

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

logger = logging.getLogger(__name__)


@contextlib.asynccontextmanager
async def environment_migrator() -> AsyncIterator[AppMigrator]:
    """
    Yield an :class:`AppMigrator` wired to ``SQL_PATH`` and ``REDIS_URL``.

    Connections are created lazily (nothing connects until a ledger or store is used) and
    closed on exit.
    """
    import redis.asyncio as aioredis

    from jobbers import db

    engine = db.build_sql_engine()
    client = aioredis.from_url(
        db.DEFAULT_REDIS_URL, protocol=db.REDIS_PROTOCOL_VERSION, legacy_responses=False, socket_timeout=None
    )
    migrator = AppMigrator(sql_engine=engine, redis=client)
    try:
        yield migrator
    finally:
        await migrator.close()
        await engine.dispose()
        await client.aclose()
