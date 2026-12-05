"""Build an :class:`~jobbers.apps.migrations.AppMigrator` for this deployment's configured stores."""

from __future__ import annotations

import contextlib
import logging
import os
from typing import TYPE_CHECKING

from jobbers.apps.migrations import AppMigrator

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    import redis.asyncio as redis
    from sqlalchemy.ext.asyncio import AsyncEngine

    from jobbers.protocols import RoutingBackendProtocol

logger = logging.getLogger(__name__)


def routing_kind() -> str:
    """Return the routing backend kind in use: a pre-registered backend's kind, else ``$ROUTING_BACKEND``."""
    from jobbers import db

    pre = db._pre_registered_routing_backend
    if pre is not None:
        return routing_kind_of(pre)
    return os.environ.get("ROUTING_BACKEND", "sql")


def routing_kind_of(backend: object) -> str:
    """Map a routing backend instance to its kind; unknown classes give their class name."""
    from jobbers.adapters.redis import RedisRoutingBackend
    from jobbers.adapters.redis_json import RedisJSONRoutingBackend
    from jobbers.adapters.sql import SQLRoutingBackend
    from jobbers.adapters.static import StaticRoutingBackend

    # Most specific first, in case one backend class subclasses another.
    kinds: list[tuple[type, str]] = [
        (StaticRoutingBackend, "static"),
        (RedisJSONRoutingBackend, "redis_json"),
        (RedisRoutingBackend, "redis"),
        (SQLRoutingBackend, "sql"),
    ]
    for cls, kind in kinds:
        if isinstance(backend, cls):
            return kind
    return type(backend).__name__


@contextlib.asynccontextmanager
async def environment_migrator(*, with_routing_backend: bool = True) -> AsyncIterator[AppMigrator]:
    """
    Yield an :class:`AppMigrator` wired to ``SQL_PATH``, ``REDIS_URL`` and ``ROUTING_BACKEND``.

    Connections are created lazily (nothing connects until a ledger or store is used) and
    closed on exit. With ``with_routing_backend=False`` only ledgers are available, which is
    all a status read (the startup schema check) needs.
    """
    import redis.asyncio as aioredis

    from jobbers import db
    from jobbers.adapters.redis import RedisRoutingNotifications

    engine = db.create_sql_engine()
    client = aioredis.from_url(
        db.DEFAULT_REDIS_URL, protocol=db.REDIS_PROTOCOL_VERSION, legacy_responses=False, socket_timeout=None
    )
    kind = routing_kind()
    backend: RoutingBackendProtocol | None = None
    if with_routing_backend:
        backend = _routing_backend(kind, engine, client)
    migrator = AppMigrator(
        sql_engine=engine,
        redis=client,
        routing_backend=backend,
        routing_kind=kind,
        routing_notifications=RedisRoutingNotifications(client),
    )
    try:
        yield migrator
    finally:
        await migrator.close()
        await engine.dispose()
        await client.aclose()


def _routing_backend(kind: str, engine: AsyncEngine, client: redis.Redis) -> RoutingBackendProtocol | None:
    from sqlalchemy.ext.asyncio import async_sessionmaker

    from jobbers import db
    from jobbers.adapters.redis import RedisRoutingBackend
    from jobbers.adapters.redis_json import RedisJSONRoutingBackend
    from jobbers.adapters.sql import SQLRoutingBackend

    if db._pre_registered_routing_backend is not None:
        return db._pre_registered_routing_backend
    match kind:
        case "sql":
            return SQLRoutingBackend(async_sessionmaker(engine, expire_on_commit=False))
        case "redis":
            return RedisRoutingBackend(client)
        case "redis_json":
            return RedisJSONRoutingBackend(client)
        case _:
            return None
