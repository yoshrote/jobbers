"""
Versioned, forward-only app migrations and the ledger that records them.

Every app declares an ordered list of migrations. Each migration has an ``id`` that is
unique within the app and never reused, a ``name``, and a ``target`` naming the store it
changes:

- ``"sql"`` — :class:`SQLMigration`, runs in a transaction on the app's target engine
  (the Jobbers ``SQL_PATH`` engine, or the URL in the app setting named by
  ``JobbersApp(migration_engine=...)``).
- ``"redis"`` — :class:`RedisMigration`, gets the Redis client.

Migrations cover only the app's own state. An app defines no queues, roles or routing:
those belong to the deployment, and whoever submits a task names its queue.

The **ledger** lives in the store a migration targets, so it moves with the data:

- SQL: table ``jobbers_app_migrations(app, migration_id, name, checksum, applied_at, app_version)``
- Redis: hash ``jobbers:app_migrations:{app}`` mapping ``migration_id`` → JSON

Applying takes a lock first (in-process lock, plus a Postgres advisory lock / SQLite
``BEGIN IMMEDIATE`` / Redis ``SET NX`` with a TTL), re-reads the ledger under the lock and
skips anything already applied, so concurrent deploy jobs never double-apply.
"""

from __future__ import annotations

import asyncio
import contextlib
import datetime as dt
import hashlib
import inspect
import json
import logging
import secrets
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from sqlalchemy import Column, DateTime, Integer, MetaData, PrimaryKeyConstraint, String, Table, select, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from jobbers.apps.app import AppError
from jobbers.utils.sql_engine import sends_its_own_begin

if TYPE_CHECKING:
    import redis.asyncio as redis
    from sqlalchemy.engine import Connection

    from jobbers.apps.app import JobbersApp

logger = logging.getLogger(__name__)

LEDGER_TABLE_NAME = "jobbers_app_migrations"
REDIS_LEDGER_KEY = "jobbers:app_migrations:{app}"
REDIS_LOCK_KEY = "jobbers:app_migrations_lock:{app}"


class MigrationTarget(StrEnum):
    """The store a migration changes (and whose ledger records it)."""

    SQL = "sql"
    REDIS = "redis"


class MigrationError(AppError):
    """A migration failed, or the migration environment is misconfigured."""


class MigrationLockError(MigrationError):
    """Timed out waiting for another process's migration lock."""


# ── Migration model ───────────────────────────────────────────────────────────


@runtime_checkable
class Migration(Protocol):
    """One forward-only migration step."""

    id: int
    name: str
    target: str

    async def up(self, ctx: MigrationContext) -> None: ...


#: A callable may carry its checksum material under this attribute instead of having its
#: source read: ``create_table``/``drop_table`` set it to their tables' DDL.
CHECKSUM_ATTR = "__jobbers_checksum__"


def _source_of(obj: Any) -> str:
    try:
        return inspect.getsource(obj)
    except (OSError, TypeError):
        return getattr(obj, "__qualname__", repr(obj))


def _table_ddl(table: Table) -> str:
    """Return a table's ``CREATE TABLE`` and ``CREATE INDEX`` statements, or its repr if they won't compile."""
    from sqlalchemy.schema import CreateIndex, CreateTable

    try:
        parts = [str(CreateTable(table).compile()).strip()]
        parts += sorted(str(CreateIndex(ix).compile()).strip() for ix in table.indexes)
    except Exception:  # a dialect-specific type the default dialect cannot render
        return repr(table)
    return "\n".join(parts)


def _render_value(value: Any, depth: int = 0) -> str | None:
    """Render data a migration captures; ``None`` for anything that is not data (functions, modules)."""
    if isinstance(value, Table):
        return _table_ddl(value)
    if value is None or isinstance(value, (str, bytes, int, float)):
        return repr(value)
    if depth >= 3:
        return None
    if isinstance(value, (list, tuple, set, frozenset)):
        items = [_render_value(v, depth + 1) for v in value]
        if any(i is None for i in items):
            return None
        rendered = [i for i in items if i is not None]
        return "[" + ", ".join(sorted(rendered) if isinstance(value, (set, frozenset)) else rendered) + "]"
    if isinstance(value, dict):
        pairs = [(_render_value(k, depth + 1), _render_value(v, depth + 1)) for k, v in value.items()]
        if any(k is None or v is None for k, v in pairs):
            return None
        return "{" + ", ".join(sorted(f"{k}: {v}" for k, v in pairs)) + "}"
    return None


def checksum_material_of(func: Any) -> str:
    """
    Return what a migration's ``up`` does, for its checksum: its source plus captured data.

    Source text alone missed whatever ``up`` closes over or reads from module scope: a
    ``create_table(widgets)`` closure hashed Jobbers' own helper rather than the table, and
    ``lambda conn: conn.exec_driver_sql(SQL)`` hashed the lambda but not ``SQL``. So the
    values it captures (nonlocals and referenced globals that are data: strings, numbers,
    tables as their DDL, and collections of those) are hashed with the source. Functions,
    classes and modules it refers to are not: an upgrade of a library it calls must not
    mark every applied migration as edited. A callable can supply its own material under
    :data:`CHECKSUM_ATTR`.
    """
    explicit = getattr(func, CHECKSUM_ATTR, None)
    if isinstance(explicit, str):
        return explicit
    parts = [_source_of(func)]
    try:
        captured = inspect.getclosurevars(func)
    except TypeError:  # not a Python function (a builtin, a callable object)
        return parts[0]
    for scope, names in (("nonlocal", captured.nonlocals), ("global", captured.globals)):
        for name in sorted(names):
            rendered = _render_value(names[name])
            if rendered is not None:
                parts.append(f"{scope} {name} = {rendered}")
    return "\n".join(parts)


def migration_checksum(migration: Migration) -> str:
    """Hash of a migration's identity and, where available, what its ``up`` does."""
    material = getattr(migration, "checksum_material", None)
    body = material() if callable(material) else ""
    raw = f"{migration.id}\0{migration.name}\0{migration.target}\0{body}"
    return hashlib.sha256(raw.encode()).hexdigest()


SQLUp = Callable[["Connection"], Any] | Callable[[AsyncConnection], Awaitable[Any]]


class SQLMigration:
    """
    Run ``up`` in a transaction on the app's target SQL engine.

    ``up`` is either a sync callable taking a SQLAlchemy ``Connection`` (run through
    ``run_sync``, convenient for ``MetaData``/``Table`` DDL) or an ``async`` callable taking
    an ``AsyncConnection``. The ledger row is written in the same transaction.

    ``when`` names a boolean field of the app's settings: the migration is part of the app
    only in a deployment that turns it on (``JobbersApp.migrations``).
    """

    target = MigrationTarget.SQL.value

    def __init__(self, id: int, name: str, up: SQLUp, *, when: str | None = None) -> None:
        self.id = id
        self.name = name
        self.when = when
        self._up = up

    def __repr__(self) -> str:
        return f"SQLMigration(id={self.id}, name={self.name!r})"

    def checksum_material(self) -> str:
        return checksum_material_of(self._up)

    async def up(self, ctx: MigrationContext) -> None:
        conn = ctx.connection
        if inspect.iscoroutinefunction(self._up):
            await self._up(conn)  # type: ignore[arg-type]
        else:
            await conn.run_sync(self._up)  # type: ignore[arg-type]


class RedisMigration:
    """
    Run ``async up(client)`` against the Jobbers Redis client (e.g. to create an index).

    ``when`` is as for :class:`SQLMigration`.
    """

    target = MigrationTarget.REDIS.value

    def __init__(
        self, id: int, name: str, up: Callable[[redis.Redis], Awaitable[Any]], *, when: str | None = None
    ) -> None:
        self.id = id
        self.name = name
        self.when = when
        self._up = up

    def __repr__(self) -> str:
        return f"RedisMigration(id={self.id}, name={self.name!r})"

    def checksum_material(self) -> str:
        return checksum_material_of(self._up)

    async def up(self, ctx: MigrationContext) -> None:
        await self._up(ctx.redis)


def create_table(*tables: Table) -> Callable[[Connection], None]:
    """``SQLMigration`` helper: ``SQLMigration(1, "widgets", up=create_table(widgets))``."""
    if not tables:
        raise ValueError("create_table() needs at least one Table")

    def _create(conn: Connection) -> None:
        for t in tables:
            t.create(conn, checkfirst=True)

    _create.__qualname__ = f"create_table({', '.join(t.name for t in tables)})"
    setattr(_create, CHECKSUM_ATTR, "create_table\n" + "\n".join(_table_ddl(t) for t in tables))
    return _create


def drop_table(*tables: Table) -> Callable[[Connection], None]:
    """``SQLMigration`` helper that drops tables if they exist."""

    def _drop(conn: Connection) -> None:
        for t in tables:
            t.drop(conn, checkfirst=True)

    _drop.__qualname__ = f"drop_table({', '.join(t.name for t in tables)})"
    setattr(_drop, CHECKSUM_ATTR, "drop_table\n" + "\n".join(t.name for t in tables))
    return _drop


def validate_migrations(app_name: str, migrations: Iterable[Any]) -> list[Any]:
    """Check ids/names/targets and return the migrations sorted by id."""
    out: list[Any] = []
    seen: set[int] = set()
    targets = {t.value for t in MigrationTarget}
    for m in migrations:
        mid = getattr(m, "id", None)
        if not isinstance(mid, int) or isinstance(mid, bool) or mid < 1:
            raise MigrationError(f"App {app_name!r}: migration ids must be positive ints, got {mid!r}")
        if mid in seen:
            raise MigrationError(f"App {app_name!r}: duplicate migration id {mid}")
        if not getattr(m, "name", None):
            raise MigrationError(f"App {app_name!r}: migration {mid} needs a name")
        if getattr(m, "target", None) not in targets:
            raise MigrationError(
                f"App {app_name!r}: migration {mid} has unknown target {getattr(m, 'target', None)!r}"
            )
        if not callable(getattr(m, "up", None)):
            raise MigrationError(f"App {app_name!r}: migration {mid} has no up()")
        seen.add(mid)
        out.append(m)
    return sorted(out, key=lambda m: m.id)


# ── Ledger ────────────────────────────────────────────────────────────────────

ledger_metadata = MetaData()
ledger_table = Table(
    LEDGER_TABLE_NAME,
    ledger_metadata,
    Column("app", String(255), nullable=False),
    Column("migration_id", Integer, nullable=False),
    Column("name", String(255), nullable=False),
    Column("checksum", String(64), nullable=False),
    Column("applied_at", DateTime(timezone=True), nullable=False),
    Column("app_version", String(64), nullable=False),
    PrimaryKeyConstraint("app", "migration_id"),
)


@dataclass(frozen=True)
class AppliedMigration:
    """One ledger entry."""

    migration_id: int
    name: str
    checksum: str
    applied_at: dt.datetime
    app_version: str


class LedgerSession(Protocol):
    """A locked session on one ledger, open for the duration of one migration."""

    async def applied(self) -> dict[int, AppliedMigration]: ...
    async def record(self, migration: Migration, checksum: str, app_version: str) -> None: ...


class MigrationLedger(Protocol):
    """Where applied migrations for one store are recorded."""

    @property
    def key(self) -> str: ...
    async def applied(self, app: str) -> dict[int, AppliedMigration]: ...
    def session(self, app: str) -> contextlib.AbstractAsyncContextManager[tuple[LedgerSession, Any]]: ...


def _now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def _advisory_key(scope: str) -> int:
    digest = hashlib.sha256(f"jobbers_app_migrations:{scope}".encode()).digest()
    return int.from_bytes(digest[:8], "big", signed=True)


#: The advisory-lock scope for creating the ledger table itself. Not a valid app name
#: ([a-z][a-z0-9_]*), so it can never share a lock with one app's migrations.
_LEDGER_TABLE_SCOPE = "<ledger table>"


class _SQLLedgerSession:
    def __init__(self, conn: AsyncConnection, app: str) -> None:
        self._conn = conn
        self._app = app

    async def applied(self) -> dict[int, AppliedMigration]:
        return await _read_sql_ledger(self._conn, self._app)

    async def record(self, migration: Migration, checksum: str, app_version: str) -> None:
        await self._conn.execute(
            ledger_table.insert().values(
                app=self._app,
                migration_id=migration.id,
                name=migration.name,
                checksum=checksum,
                applied_at=_now(),
                app_version=app_version,
            )
        )


async def _read_sql_ledger(conn: AsyncConnection, app: str) -> dict[int, AppliedMigration]:
    exists = await conn.run_sync(lambda c: c.dialect.has_table(c, LEDGER_TABLE_NAME))
    if not exists:
        return {}
    rows = await conn.execute(select(ledger_table).where(ledger_table.c.app == app))
    out: dict[int, AppliedMigration] = {}
    for r in rows.mappings():
        applied_at = r["applied_at"]
        if applied_at is not None and applied_at.tzinfo is None:
            applied_at = applied_at.replace(tzinfo=dt.UTC)
        out[r["migration_id"]] = AppliedMigration(
            r["migration_id"], r["name"], r["checksum"], applied_at, r["app_version"]
        )
    return out


class SQLLedger:
    """Ledger table on a SQL engine; sessions are one serialised transaction each."""

    def __init__(self, engine: AsyncEngine) -> None:
        self.engine = engine
        self._locks: dict[str, asyncio.Lock] = {}
        self._table_lock = asyncio.Lock()
        self._table_ready = False

    @property
    def key(self) -> str:
        return f"sql:{self.engine.url.render_as_string(hide_password=True)}"

    async def applied(self, app: str) -> dict[int, AppliedMigration]:
        async with self.engine.connect() as conn:
            return await _read_sql_ledger(conn, app)

    async def _begin_locked(self, conn: AsyncConnection, scope: str) -> None:
        """Start a transaction on *conn* that holds the lock for *scope* until it ends."""
        dialect = conn.dialect.name
        if dialect == "sqlite" and not sends_its_own_begin(self.engine):
            # A plain pysqlite/aiosqlite engine only BEGINs lazily before DML, so DDL would
            # autocommit outside our transaction. BEGIN IMMEDIATE makes it one transaction
            # and takes the write lock up front, which serialises every scope at once.
            # Jobbers' own engines (jobbers.utils.sql_engine) send it from their begin hook,
            # so for those starting the transaction is enough.
            await conn.exec_driver_sql("BEGIN IMMEDIATE")
        else:
            await conn.begin()
        if dialect == "postgresql":
            await conn.execute(text("SELECT pg_advisory_xact_lock(:k)"), {"k": _advisory_key(scope)})

    async def _ensure_table(self) -> None:
        """
        Create the ledger table if it is missing, under a lock that covers every app.

        The table is shared by all apps on this database, so creating it under one app's
        lock let two apps migrating at once both find it absent and both CREATE it, and
        the loser failed its migration with a duplicate-key error (Postgres). Done once per
        ledger, before any app's lock is taken: each app's lock then guards only its rows.
        """
        if self._table_ready:
            return
        async with self._table_lock:
            if self._table_ready:
                return
            async with self.engine.connect() as conn:
                await self._begin_locked(conn, _LEDGER_TABLE_SCOPE)
                try:
                    await conn.run_sync(lambda c: ledger_table.create(c, checkfirst=True))
                except BaseException:
                    await conn.rollback()
                    raise
                await conn.commit()
            self._table_ready = True

    @contextlib.asynccontextmanager
    async def session(self, app: str) -> AsyncIterator[tuple[LedgerSession, Any]]:
        await self._ensure_table()
        lock = self._locks.setdefault(app, asyncio.Lock())
        async with lock, self.engine.connect() as conn:
            await self._begin_locked(conn, app)
            try:
                yield _SQLLedgerSession(conn, app), conn
            except BaseException:
                await conn.rollback()
                raise
            else:
                await conn.commit()


_RELEASE_LOCK_LUA = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('del', KEYS[1])
end
return 0
"""


_RENEW_LOCK_LUA = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('pexpire', KEYS[1], ARGV[2])
end
return 0
"""

# Write the ledger entry only while we still own the lock, atomically.
_RECORD_IF_LOCKED_LUA = """
if redis.call('get', KEYS[1]) ~= ARGV[1] then
    return 0
end
redis.call('hset', KEYS[2], ARGV[2], ARGV[3])
return 1
"""


class _RedisLedgerSession:
    def __init__(self, client: redis.Redis, app: str, lock_key: str, token: str) -> None:
        self._client = client
        self._app = app
        self._lock_key = lock_key
        self._token = token

    async def applied(self) -> dict[int, AppliedMigration]:
        return await _read_redis_ledger(self._client, self._app)

    async def record(self, migration: Migration, checksum: str, app_version: str) -> None:
        entry = {
            "name": migration.name,
            "checksum": checksum,
            "applied_at": _now().isoformat(),
            "app_version": app_version,
        }
        written = await self._client.eval(
            _RECORD_IF_LOCKED_LUA,
            2,
            self._lock_key,
            REDIS_LEDGER_KEY.format(app=self._app),
            self._token,
            str(migration.id),
            json.dumps(entry),
        )
        if not written:
            raise MigrationLockError(
                f"Lost migration lock {self._lock_key!r} while applying app {self._app!r} migration "
                f"{migration.id}; another process may have applied it concurrently. Check the ledger "
                "and the migration's effects before re-running."
            )


async def _read_redis_ledger(client: redis.Redis, app: str) -> dict[int, AppliedMigration]:
    raw: dict[Any, Any] = await client.hgetall(REDIS_LEDGER_KEY.format(app=app))
    out: dict[int, AppliedMigration] = {}
    for k, v in raw.items():
        mid = int(k.decode() if isinstance(k, bytes) else k)
        data = json.loads(v)
        out[mid] = AppliedMigration(
            mid,
            data["name"],
            data["checksum"],
            dt.datetime.fromisoformat(data["applied_at"]),
            data["app_version"],
        )
    return out


class RedisLedger:
    """
    Ledger hash in Redis; sessions hold a ``SET NX PX`` lock per app.

    The lock is renewed in the background while a session is open, so a migration that
    runs longer than ``lock_ttl`` keeps it; the TTL only matters if this process dies. The
    ledger entry is written only if the lock is still ours.
    """

    def __init__(
        self, client: redis.Redis, *, lock_ttl: float = 300.0, lock_timeout: float = 600.0, poll: float = 0.05
    ) -> None:
        self.client = client
        self.lock_ttl = lock_ttl
        self.lock_timeout = lock_timeout
        self.poll = poll
        self._locks: dict[str, asyncio.Lock] = {}

    @property
    def key(self) -> str:
        return "redis"

    async def applied(self, app: str) -> dict[int, AppliedMigration]:
        return await _read_redis_ledger(self.client, app)

    @contextlib.asynccontextmanager
    async def session(self, app: str) -> AsyncIterator[tuple[LedgerSession, Any]]:
        lock = self._locks.setdefault(app, asyncio.Lock())
        async with lock:
            key = REDIS_LOCK_KEY.format(app=app)
            token = secrets.token_hex(16)
            deadline = time.monotonic() + self.lock_timeout
            while not await self.client.set(key, token, nx=True, px=int(self.lock_ttl * 1000)):
                if time.monotonic() >= deadline:
                    raise MigrationLockError(
                        f"Timed out after {self.lock_timeout}s waiting for migration lock {key!r} "
                        "(another jobbers_migrate may be running)"
                    )
                await asyncio.sleep(self.poll)
            # Keep the lock alive for as long as the migration runs, however long that is.
            # Stopped with an event rather than cancel(): a cancel landing inside a redis-py
            # call can surface as an ordinary exception and be retried instead of stopping.
            stop = asyncio.Event()
            renewer = asyncio.create_task(self._renew(key, token, stop))
            try:
                yield _RedisLedgerSession(self.client, app, key, token), self.client
            finally:
                stop.set()
                await renewer
                await self.client.eval(_RELEASE_LOCK_LUA, 1, key, token)

    async def _renew(self, key: str, token: str, stop: asyncio.Event) -> None:
        """Extend the lock's TTL every third of a TTL until *stop* is set or the lock is lost."""
        ttl_ms = int(self.lock_ttl * 1000)
        while True:
            try:
                await asyncio.wait_for(stop.wait(), timeout=self.lock_ttl / 3)
                return
            except TimeoutError:
                pass
            try:
                still_held = await self.client.eval(_RENEW_LOCK_LUA, 1, key, token, ttl_ms)
            except Exception:
                logger.exception("Failed to renew migration lock %r; retrying", key)
                continue
            if not still_held:
                # record() refuses to write the ledger without the lock, so just stop.
                logger.error("Migration lock %r was lost (expired or taken)", key)
                return


# ── Status ────────────────────────────────────────────────────────────────────


class MigrationState(StrEnum):
    """Whether one declared migration is recorded in its ledger."""

    APPLIED = "applied"
    PENDING = "pending"
    UNKNOWN = "unknown"  # ledger could not be read


class AppMigrationStatusKind(StrEnum):
    """Overall migration status of an app."""

    UP_TO_DATE = "up_to_date"
    PENDING = "pending"
    AHEAD = "ahead"
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class MigrationStatus:
    """One declared migration and whether the ledger has it."""

    id: int
    name: str
    target: str
    state: MigrationState
    applied_at: dt.datetime | None = None
    checksum_mismatch: bool = False


@dataclass
class AppMigrationStatus:
    """Expected vs applied migrations for one app."""

    app: str
    expected: int
    migrations: list[MigrationStatus] = field(default_factory=list)
    unknown_applied: list[AppliedMigration] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    @property
    def applied_ids(self) -> list[int]:
        ids = {m.id for m in self.migrations if m.state == MigrationState.APPLIED}
        ids.update(a.migration_id for a in self.unknown_applied)
        return sorted(ids)

    @property
    def applied_version(self) -> int:
        """Highest applied id (0 if none)."""
        return max(self.applied_ids, default=0)

    @property
    def pending_ids(self) -> list[int]:
        return [m.id for m in self.migrations if m.state == MigrationState.PENDING]

    @property
    def ahead_ids(self) -> list[int]:
        return sorted(a.migration_id for a in self.unknown_applied)

    @property
    def status(self) -> AppMigrationStatusKind:
        if self.errors:
            return AppMigrationStatusKind.UNKNOWN
        if self.pending_ids:
            return AppMigrationStatusKind.PENDING
        if self.ahead_ids:
            return AppMigrationStatusKind.AHEAD
        return AppMigrationStatusKind.UP_TO_DATE


# ── Context and migrator ──────────────────────────────────────────────────────


class MigrationContext:
    """What a migration's ``up`` gets: the app, its settings, and the target store's handle."""

    def __init__(
        self,
        app: JobbersApp,
        migrator: AppMigrator,
        target: str,
        handle: Any,
    ) -> None:
        self.app = app
        self.migrator = migrator
        self.target = target
        self._handle = handle

    @property
    def settings(self) -> Any:
        return self.app.settings

    @property
    def connection(self) -> AsyncConnection:
        """The open transaction on the app's target engine (``sql`` migrations only)."""
        if not isinstance(self._handle, AsyncConnection):
            raise MigrationError(f"{self.target!r} migrations have no SQL connection")
        return self._handle

    @property
    def redis(self) -> redis.Redis:
        """The Redis client (``redis`` migrations)."""
        if self.migrator.redis is None:
            raise MigrationError("No Redis client is configured for migrations")
        return self.migrator.redis


def _default_engine_factory(url: str) -> AsyncEngine:
    from jobbers.db import build_sql_engine

    return build_sql_engine(url)


class AppMigrator:
    """
    Reads ledgers and applies app migrations.

    Give it the stores the deployment uses: the Jobbers SQL engine and the Redis client.
    Engines it creates for apps with their own ``migration_engine`` URL are disposed by
    :meth:`close` (or ``async with``).
    """

    def __init__(
        self,
        *,
        sql_engine: AsyncEngine | None = None,
        redis: redis.Redis | None = None,
        engine_factory: Callable[[str], AsyncEngine] | None = None,
    ) -> None:
        self.sql_engine = sql_engine
        self.redis = redis
        # Default: Jobbers' own engine setup (pool URL params, SQLite BEGIN IMMEDIATE and FKs).
        self._engine_factory = engine_factory or _default_engine_factory
        self._own_engines: dict[str, AsyncEngine] = {}
        self._ledgers: dict[str, MigrationLedger] = {}

    async def __aenter__(self) -> AppMigrator:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    async def close(self) -> None:
        for engine in self._own_engines.values():
            await engine.dispose()
        self._own_engines.clear()

    # ── store selection

    def engine_for(self, app: JobbersApp) -> AsyncEngine:
        """Return the app's target SQL engine: its ``migration_engine`` setting, else the Jobbers engine."""
        try:
            url = app.migration_engine_url()
        except AppError as exc:
            raise MigrationError(str(exc)) from exc
        if url is not None:
            if url not in self._own_engines:
                self._own_engines[url] = self._engine_factory(url)
            return self._own_engines[url]
        if self.sql_engine is None:
            raise MigrationError(f"App {app.name!r} has SQL migrations but no SQL engine is configured")
        return self.sql_engine

    def _sql_ledger(self, engine: AsyncEngine) -> MigrationLedger:
        led = SQLLedger(engine)
        return self._ledgers.setdefault(led.key, led)

    def _redis_ledger(self) -> MigrationLedger:
        if self.redis is None:
            raise MigrationError("Redis migrations need a Redis client, but none is configured")
        return self._ledgers.setdefault("redis", RedisLedger(self.redis))

    def ledger_for(self, app: JobbersApp, target: str) -> MigrationLedger:
        """Return the ledger recording *target* migrations for *app*."""
        if target == MigrationTarget.SQL:
            return self._sql_ledger(self.engine_for(app))
        if target == MigrationTarget.REDIS:
            return self._redis_ledger()
        raise MigrationError(f"Unknown migration target {target!r}")

    # ── reading

    async def status(self, app: JobbersApp) -> AppMigrationStatus:
        """Compare *app*'s declared migrations with its ledgers. Never raises for ledger errors."""
        result = AppMigrationStatus(app=app.name, expected=app.schema_version)
        applied: dict[int, AppliedMigration] = {}
        ledgers: dict[str, MigrationLedger] = {}
        for target in dict.fromkeys(m.target for m in app.migrations):
            try:
                led = self.ledger_for(app, target)
            except Exception as exc:
                result.errors.append(f"{target}: {exc}")
                continue
            ledgers[led.key] = led
        for led in ledgers.values():
            try:
                applied.update(await led.applied(app.name))
            except Exception as exc:
                result.errors.append(f"{led.key}: {exc}")

        declared = {m.id for m in app.migrations}
        for m in app.migrations:
            entry = applied.get(m.id)
            if entry is not None:
                state = MigrationState.APPLIED
            elif result.errors:
                state = MigrationState.UNKNOWN
            else:
                state = MigrationState.PENDING
            result.migrations.append(
                MigrationStatus(
                    id=m.id,
                    name=m.name,
                    target=m.target,
                    state=state,
                    applied_at=entry.applied_at if entry else None,
                    checksum_mismatch=entry is not None and entry.checksum != migration_checksum(m),
                )
            )
        result.unknown_applied = [a for mid, a in sorted(applied.items()) if mid not in declared]
        return result

    # ── applying

    async def apply(self, app: JobbersApp, *, dry_run: bool = False) -> list[Migration]:
        """
        Apply *app*'s pending migrations in id order.

        Returns those applied (or, with *dry_run*, those that would be). Already-applied
        migrations are skipped.
        """
        if dry_run:
            st = await self.status(app)
            if st.errors:
                raise MigrationError(f"Cannot read ledger for app {app.name!r}: {'; '.join(st.errors)}")
            pending = set(st.pending_ids)
            return [m for m in app.migrations if m.id in pending]

        done: list[Migration] = []
        for m in app.migrations:
            if await self._apply_one(app, m):
                done.append(m)
        return done

    async def _apply_one(self, app: JobbersApp, m: Migration) -> bool:
        ledger = self.ledger_for(app, m.target)
        checksum = migration_checksum(m)
        try:
            async with ledger.session(app.name) as (sess, handle):
                existing = (await sess.applied()).get(m.id)
                if existing is not None:
                    if existing.checksum != checksum:
                        logger.warning(
                            "App %s migration %d (%s) changed after it was applied (checksum mismatch)",
                            app.name,
                            m.id,
                            m.name,
                        )
                    return False
                logger.info("Applying app %s migration %d (%s) on %s", app.name, m.id, m.name, ledger.key)
                await m.up(MigrationContext(app, self, m.target, handle))
                await sess.record(m, checksum, app.version)
                return True
        except MigrationLockError:
            raise
        except Exception as exc:
            # Lost a race with another process that applied it meanwhile?
            with contextlib.suppress(Exception):
                if m.id in await ledger.applied(app.name):
                    logger.info("App %s migration %d was applied concurrently; skipping", app.name, m.id)
                    return False
            raise MigrationError(f"App {app.name!r} migration {m.id} ({m.name}) failed: {exc}") from exc


def migration_targets(apps: Sequence[JobbersApp]) -> set[str]:
    """All targets used by *apps*' migrations."""
    return {m.target for a in apps for m in a.migrations}
