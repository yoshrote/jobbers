from __future__ import annotations

import os
from typing import TYPE_CHECKING

import redis.asyncio as redis
from sqlalchemy import event
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from jobbers.adapters import (
    RedisDeadQueue,
    RedisJSONDeadQueue,
    RedisJSONTaskState,
    RedisJSONTaskSubmit,
    RedisTaskState,
    RedisTaskSubmit,
)
from jobbers.adapters.redis import (
    RedisCancellationBus,
    RedisCronDAGScheduler,
    RedisRoutingBackend,
    RedisRoutingNotifications,
    RedisTaskScheduler,
)
from jobbers.adapters.redis_json import RedisJSONRoutingBackend
from jobbers.adapters.sql import SQLRoutingBackend
from jobbers.adapters.static import StaticCronDAGScheduler, StaticRoutingBackend
from jobbers.migrations.runner import run_migrations

if TYPE_CHECKING:
    from jobbers.protocols import (
        DeadQueueProtocol,
        RoutingBackendProtocol,
        TaskStateProtocol,
        TaskSubmitProtocol,
    )
    from jobbers.state_manager import StateManager

DEFAULT_REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379")
REDIS_PROTOCOL_VERSION = 3

# Backend feature flags.
TASK_BACKEND = os.environ.get("TASK_BACKEND", "redis_json")
DLQ_BACKEND = os.environ.get("DLQ_BACKEND", "redis")
TASK_SCHEDULER_BACKEND = os.environ.get("TASK_SCHEDULER_BACKEND", "redis")
CRON_DAG_SCHEDULER_BACKEND = os.environ.get("CRON_DAG_SCHEDULER_BACKEND", "redis")
FORCE_SAGA_MODE = os.environ.get("FORCE_SAGA_MODE", "false").lower() == "true"

# SQLAlchemy engine-construction kwargs recognized as SQL_PATH query params (popped off
# the URL before it reaches the DBAPI driver -- see _get_or_create_sql).
_SQL_POOL_URL_PARAMS: dict[str, type[int] | type[float]] = {
    "pool_size": int,
    "max_overflow": int,
    "pool_timeout": float,
}


def needed_sql_features() -> set[str]:
    """Return the SQL table groups actually required, based on which backends are currently set to "sql"."""
    features: set[str] = set()
    if os.environ.get("ROUTING_BACKEND", "sql") == "sql":
        features.add("routing")
    if TASK_BACKEND == "sql":
        features.add("task_state")
    if DLQ_BACKEND == "sql":
        features.add("dead_letter")
    if TASK_SCHEDULER_BACKEND == "sql":
        features.add("task_schedule")
    if CRON_DAG_SCHEDULER_BACKEND == "sql":
        features.add("cron_dag")
    return features


_client: redis.Redis | None = None
_state_manager: StateManager | None = None
_engine: AsyncEngine | None = None
_session_factory: async_sessionmaker[AsyncSession] | None = None
_task_adapter: TaskStateProtocol | None = None
_pre_registered_routing_backend: RoutingBackendProtocol | None = None


def get_client() -> redis.Redis:
    global _client
    if _client is None:
        # socket_timeout=None: redis-py 8.0 changed this default from None to 5
        # seconds, which races the server-side timeout on blocking commands
        # (e.g. TaskGenerator's BZPOPMIN with timeout=0, meaning "block
        # forever") -- the client-side read would time out first. See
        # https://github.com/redis/redis-py/issues/4091.
        _client = redis.from_url(
            DEFAULT_REDIS_URL, protocol=REDIS_PROTOCOL_VERSION, legacy_responses=False, socket_timeout=None
        )
    return _client


async def set_client(new_client: redis.Redis) -> redis.Redis:
    global _client
    if _client is not None:
        await _client.close()

    _client = new_client
    return _client


async def close_client() -> None:
    global _client
    if _client is not None:
        await _client.close()
        _client = None


def get_session_factory() -> async_sessionmaker[AsyncSession]:
    global _session_factory
    if _session_factory is None:
        raise RuntimeError("Session factory not initialized. Call init_state_manager() first.")
    return _session_factory


async def close_sqlite_conn() -> None:
    global _engine, _session_factory
    if _engine is not None:
        await _engine.dispose()
        _engine = None
        _session_factory = None


def create_redis_task_state(client: redis.Redis) -> RedisTaskState | RedisJSONTaskState:
    """Create the Redis task state adapter for the configured backend."""
    if TASK_BACKEND == "redis":
        return RedisTaskState(client)
    return RedisJSONTaskState(client)


def create_redis_task_submit(
    client: redis.Redis, state: RedisTaskState | RedisJSONTaskState
) -> RedisTaskSubmit | RedisJSONTaskSubmit:
    """Create the Redis task submit adapter paired with the given state adapter."""
    if isinstance(state, RedisTaskState):
        return RedisTaskSubmit(client, state)
    return RedisJSONTaskSubmit(client, state)


def create_dead_queue(client: redis.Redis, task_adapter: TaskStateProtocol) -> DeadQueueProtocol:
    """Create a dead-queue adapter matched to the task adapter backend."""
    if TASK_BACKEND == "redis":
        return RedisDeadQueue(client, task_adapter)
    return RedisJSONDeadQueue(client, task_adapter)


def get_task_adapter() -> TaskStateProtocol:
    """Return the singleton task adapter (must call init_state_manager first)."""
    if _task_adapter is None:
        raise RuntimeError("Task adapter not initialized. Call init_state_manager() first.")
    return _task_adapter


def register_routing_backend(backend: RoutingBackendProtocol) -> None:
    """
    Pre-register a routing backend for library/programmatic use.

    Call this before init_state_manager(). When set, it takes priority over
    the ROUTING_BACKEND environment variable.
    """
    global _pre_registered_routing_backend
    _pre_registered_routing_backend = backend


async def _get_or_create_sql(features: set[str]) -> async_sessionmaker[AsyncSession]:
    """Initialize the shared SQLAlchemy engine and session factory (idempotent)."""
    global _engine, _session_factory
    if _session_factory is not None and _engine is not None:
        await run_migrations(_engine, features=features)
        return _session_factory

    db_path = os.environ.get("SQL_PATH", "sqlite+aiosqlite:///jobbers.db")
    _engine = create_sql_engine(db_path)
    await run_migrations(_engine, features=features)
    _session_factory = async_sessionmaker(_engine, expire_on_commit=False)
    return _session_factory


def create_sql_engine(db_path: str | None = None) -> AsyncEngine:
    """Create an async engine for *db_path* (default ``$SQL_PATH``), honouring pool URL params."""
    db_path = db_path or os.environ.get("SQL_PATH", "sqlite+aiosqlite:///jobbers.db")
    # SQLAlchemy's async engine pool (AsyncAdaptedQueuePool) defaults to pool_size=5,
    # max_overflow=10 -- a ceiling of 15 connections per process, far tighter than
    # redis-py's 100-connection default. Unlike redis-py, SQLAlchemy doesn't natively
    # support tuning these via a URL query param -- unrecognized query params are
    # forwarded straight to the DBAPI driver's connect() call, which rejects them
    # (asyncpg raises TypeError on an unknown `pool_size` kwarg). To keep the same
    # `?pool_size=...&max_overflow=...&pool_timeout=...` convention SQL_PATH shares with
    # REDIS_URL, pop the recognized params off the URL ourselves before constructing the
    # engine, passing them as explicit kwargs instead. SQLite's pool (StaticPool) doesn't
    # accept these kwargs at all, hence the guard.
    engine_kwargs: dict[str, int | float] = {}
    url = make_url(db_path)
    if url.query and "sqlite" not in db_path:
        remaining_query = dict(url.query)
        for param, cast in _SQL_POOL_URL_PARAMS.items():
            if param in remaining_query:
                engine_kwargs[param] = cast(remaining_query.pop(param))  # type: ignore[arg-type]
        url = url.set(query=remaining_query)
    engine = create_async_engine(url, **engine_kwargs)
    is_sqlite = db_path.startswith("sqlite")

    @event.listens_for(engine.sync_engine, "connect")
    def set_sqlite_pragma(dbapi_conn: object, connection_record: object) -> None:
        if is_sqlite:
            cursor = dbapi_conn.cursor()  # type: ignore[attr-defined]
            cursor.execute("PRAGMA foreign_keys=ON")
            cursor.close()

    return engine


async def _create_routing_backend(client: redis.Redis) -> RoutingBackendProtocol:
    """Create the routing backend, initializing SQL only when needed."""
    if _pre_registered_routing_backend is not None:
        return _pre_registered_routing_backend

    backend_type = os.environ.get("ROUTING_BACKEND", "sql")
    backend: RoutingBackendProtocol

    match backend_type:
        case "redis":
            backend = RedisRoutingBackend(client)
        case "redis_json":
            backend = RedisJSONRoutingBackend(client)
            await backend.ensure_indexes()
        case "sql":
            sf = await _get_or_create_sql({"routing"})
            backend = SQLRoutingBackend(sf)
        case "static":
            static_config_file = os.environ.get("STATIC_CONFIG_FILE")
            backend = (
                StaticRoutingBackend.from_file(static_config_file)
                if static_config_file
                else StaticRoutingBackend()
            )
        case _:
            raise ValueError(f"Unknown routing backend type: {backend_type}")

    return backend


async def init_state_manager() -> StateManager:
    global _state_manager, _task_adapter
    from jobbers.state_manager import StateManager

    client = get_client()

    # Determine which SQL features are needed so we run only the required migrations.
    sql_features = needed_sql_features()

    routing_backend = await _create_routing_backend(client)

    # Task state adapter (blob persistence) + submit adapter (enqueue/pop)
    task_submit: TaskSubmitProtocol
    if TASK_BACKEND == "sql":
        from jobbers.adapters.sql import SQLTaskState, SQLTaskSubmit

        sf = await _get_or_create_sql(sql_features)
        dsn = os.environ.get("SQL_PATH", "sqlite+aiosqlite:///jobbers.db")
        _task_adapter = SQLTaskState(sf, dsn=dsn)
        task_submit = SQLTaskSubmit(sf, dsn=dsn)
    else:
        _task_adapter = create_redis_task_state(client)
        task_submit = create_redis_task_submit(client, _task_adapter)

    # Dead-letter queue
    if DLQ_BACKEND == "sql":
        from jobbers.adapters.sql import SQLDeadQueue

        sf = await _get_or_create_sql(sql_features)
        dsn = os.environ.get("SQL_PATH", "sqlite+aiosqlite:///jobbers.db")
        dead_queue: DeadQueueProtocol = SQLDeadQueue(sf, dsn=dsn)
    else:
        dead_queue = create_dead_queue(client, _task_adapter)

    # Task scheduler
    if TASK_SCHEDULER_BACKEND == "sql":
        from jobbers.adapters.sql import SQLTaskScheduler

        sf = await _get_or_create_sql(sql_features)
        dsn = os.environ.get("SQL_PATH", "sqlite+aiosqlite:///jobbers.db")
        task_scheduler: RedisTaskScheduler | SQLTaskScheduler = SQLTaskScheduler(
            sf, routing_backend.get_all_queues, dsn=dsn
        )
    else:
        task_scheduler = RedisTaskScheduler(client, _task_adapter, routing_backend.get_all_queues)

    if CRON_DAG_SCHEDULER_BACKEND == "sql":
        from jobbers.adapters.sql import SQLCronDAGScheduler

        sf = await _get_or_create_sql(sql_features)
        dsn = os.environ.get("SQL_PATH", "sqlite+aiosqlite:///jobbers.db")
        cron_dag_scheduler: RedisCronDAGScheduler | SQLCronDAGScheduler | StaticCronDAGScheduler = (
            SQLCronDAGScheduler(sf, dsn=dsn)
        )
    elif CRON_DAG_SCHEDULER_BACKEND == "static":
        cron_dag_scheduler = StaticCronDAGScheduler()
    else:
        cron_dag_scheduler = RedisCronDAGScheduler(client)

    _state_manager = StateManager(
        routing_backend,
        task_state=_task_adapter,
        task_submit=task_submit,
        dead_queue=dead_queue,
        task_scheduler=task_scheduler,
        cron_dag_scheduler=cron_dag_scheduler,
        cancellation_bus=RedisCancellationBus(client),
        routing_notifications=RedisRoutingNotifications(client),
        force_saga=FORCE_SAGA_MODE,
    )
    await _task_adapter.ensure_index()
    await _state_manager.dead_queue.ensure_index()
    return _state_manager


def get_state_manager() -> StateManager:
    if _state_manager is None:
        raise RuntimeError("State manager not initialized. Call init_state_manager() first.")
    return _state_manager
