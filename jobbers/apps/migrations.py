"""
Versioned, forward-only app migrations and the ledger that records them.

Every app declares an ordered list of migrations. Each migration has an ``id`` that is
unique within the app and never reused, a ``name``, and a ``target`` naming the store it
changes:

- ``"sql"`` — :class:`SQLMigration`, runs in a transaction on the app's target engine
  (the Jobbers ``SQL_PATH`` engine, or the URL in the app setting named by
  ``JobbersApp(migration_engine=...)``).
- ``"redis"`` — :class:`RedisMigration`, gets the Redis client.
- ``"routing"`` — :class:`RoutingDefaults`, seeds queues and routing via the routing backend.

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
import re
import secrets
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from sqlalchemy import Column, DateTime, Integer, MetaData, PrimaryKeyConstraint, String, Table, select, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from jobbers.apps.app import AppError
from jobbers.models.queue_config import QueueConfig, RatePeriod
from jobbers.models.task_routing import RoutingConfig, RoutingStrategy

if TYPE_CHECKING:
    import redis.asyncio as redis
    from sqlalchemy.engine import Connection

    from jobbers.apps.app import JobbersApp
    from jobbers.protocols import RoutingBackendProtocol, RoutingNotificationProtocol

logger = logging.getLogger(__name__)

LEDGER_TABLE_NAME = "jobbers_app_migrations"
REDIS_LEDGER_KEY = "jobbers:app_migrations:{app}"
REDIS_LOCK_KEY = "jobbers:app_migrations_lock:{app}"


class MigrationTarget(StrEnum):
    """The store a migration changes (and whose ledger records it)."""

    SQL = "sql"
    REDIS = "redis"
    ROUTING = "routing"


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


def _source_of(obj: Any) -> str:
    try:
        return inspect.getsource(obj)
    except (OSError, TypeError):
        return getattr(obj, "__qualname__", repr(obj))


def migration_checksum(migration: Migration) -> str:
    """Hash of a migration's identity and, where available, the source of its ``up``."""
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
    """

    target = MigrationTarget.SQL.value

    def __init__(self, id: int, name: str, up: SQLUp) -> None:
        self.id = id
        self.name = name
        self._up = up

    def __repr__(self) -> str:
        return f"SQLMigration(id={self.id}, name={self.name!r})"

    def checksum_material(self) -> str:
        return _source_of(self._up)

    async def up(self, ctx: MigrationContext) -> None:
        conn = ctx.connection
        if inspect.iscoroutinefunction(self._up):
            await self._up(conn)  # type: ignore[arg-type]
        else:
            await conn.run_sync(self._up)  # type: ignore[arg-type]


class RedisMigration:
    """Run ``async up(client)`` against the Jobbers Redis client (e.g. to create an index)."""

    target = MigrationTarget.REDIS.value

    def __init__(self, id: int, name: str, up: Callable[[redis.Redis], Awaitable[Any]]) -> None:
        self.id = id
        self.name = name
        self._up = up

    def __repr__(self) -> str:
        return f"RedisMigration(id={self.id}, name={self.name!r})"

    def checksum_material(self) -> str:
        return _source_of(self._up)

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
    return _create


def drop_table(*tables: Table) -> Callable[[Connection], None]:
    """``SQLMigration`` helper that drops tables if they exist."""

    def _drop(conn: Connection) -> None:
        for t in tables:
            t.drop(conn, checkfirst=True)

    _drop.__qualname__ = f"drop_table({', '.join(t.name for t in tables)})"
    return _drop


# ── Routing defaults ("config via ops") ──────────────────────────────────────

_RATE_RE = re.compile(r"^\s*(\d+)\s*/\s*(\d*)\s*(second|minute|hour|day)s?\s*$")


def parse_rate(rate: str) -> tuple[int, int, RatePeriod]:
    """Parse ``"60/minute"`` or ``"5/2 hours"`` into ``(numerator, denominator, period)``."""
    m = _RATE_RE.match(rate)
    if not m:
        raise ValueError(f"Invalid rate {rate!r}: expected e.g. '60/minute' or '5/2 hours'")
    numerator, denominator, period = int(m.group(1)), int(m.group(2) or 1), RatePeriod(m.group(3))
    if numerator < 1 or denominator < 1:
        raise ValueError(f"Invalid rate {rate!r}: numbers must be positive")
    return numerator, denominator, period


@dataclass(frozen=True)
class QueueDefault:
    """A queue an app wants to exist: created if absent, never modified if present."""

    name: str
    max_concurrent: int | None = 10
    rate: str | None = None  # "60/minute", "5/2 hours"

    def to_queue_config(self) -> QueueConfig:
        numerator = denominator = None
        period = None
        if self.rate is not None:
            numerator, denominator, period = parse_rate(self.rate)
        return QueueConfig(
            name=self.name,
            max_concurrent=self.max_concurrent,
            rate_numerator=numerator,
            rate_denominator=denominator,
            rate_period=period,
        )


RouteSpec = Sequence[str] | Mapping[str, Any]


class RoutingDefaults:
    """
    Seed the queues, role memberships and task routing an app needs, without overriding operators.

    - ``queues`` — each :class:`QueueDefault` is created only if no queue of that name exists.
    - ``roles`` — ``{role: [queues]}``: a missing role is created with those queues; an
      existing role gains any of those queues it lacks (nothing is ever removed). Without
      a role, no worker consumes a new queue.
    - ``routing`` — ``{"task[@version]": [queue, ...] | {"queues": [...], "weights": [...]}}``.
      Task names may be qualified (``email.send``) or local to the app (``send``). Without
      ``@version`` the rule applies to every version of that task declared on the app.
      One queue is ``single`` routing; several are ``weighted`` (equal weights unless given).
      A rule is written only if the task version has no routing config yet.

    Runs through the routing backend's normal write APIs. On the ``static`` backend it is a
    no-op that logs a warning (and is treated as applied by the schema check).
    """

    target = MigrationTarget.ROUTING.value

    def __init__(
        self,
        id: int,
        queues: Sequence[QueueDefault] = (),
        routing: Mapping[str, RouteSpec] | None = None,
        roles: Mapping[str, Sequence[str]] | None = None,
        name: str = "routing defaults",
    ) -> None:
        self.id = id
        self.name = name
        self.queues = list(queues)
        self.routing = dict(routing or {})
        self.roles = {r: list(qs) for r, qs in (roles or {}).items()}
        for q in self.queues:
            q.to_queue_config()  # validate early (rate syntax, limits)
        for key, spec in self.routing.items():
            self._route_config("", 0, spec, key)  # validate early

    def __repr__(self) -> str:
        return f"RoutingDefaults(id={self.id}, queues={[q.name for q in self.queues]})"

    def checksum_material(self) -> str:
        return json.dumps(
            {
                "queues": [q.to_queue_config().model_dump(mode="json") for q in self.queues],
                "routing": {k: v if isinstance(v, Mapping) else list(v) for k, v in self.routing.items()},
                "roles": self.roles,
            },
            sort_keys=True,
        )

    @staticmethod
    def _route_config(task_name: str, version: int, spec: RouteSpec, key: str) -> RoutingConfig:
        if isinstance(spec, Mapping):
            queues = list(spec.get("queues") or [])
            weights = spec.get("weights")
        else:
            if isinstance(spec, str):
                raise ValueError(f"Routing for {key!r} must be a list of queues, not a string")
            queues, weights = list(spec), None
        if not queues:
            raise ValueError(f"Routing for {key!r} needs at least one queue")
        if len(queues) == 1:
            return RoutingConfig(
                task_name=task_name, task_version=version, strategy=RoutingStrategy.SINGLE, queues=queues
            )
        return RoutingConfig(
            task_name=task_name,
            task_version=version,
            strategy=RoutingStrategy.WEIGHTED,
            queues=queues,
            weights=list(weights) if weights is not None else [1.0] * len(queues),
        )

    def _resolve_routes(self, app: JobbersApp) -> list[RoutingConfig]:
        declared: dict[str, list[int]] = {}
        for t in app.tasks:
            declared.setdefault(t.qualified_name, []).append(t.version)
        out: list[RoutingConfig] = []
        for key, spec in self.routing.items():
            name, _, ver = key.partition("@")
            if name not in declared and app.qualified_name(name) in declared:
                name = app.qualified_name(name)
            if ver:
                versions = [int(ver)]
            elif name in declared:
                versions = sorted(declared[name])
            else:
                raise MigrationError(
                    f"App {app.name!r} routing default {key!r}: not a task of this app; give an explicit @version"
                )
            out.extend(self._route_config(name, v, spec, key) for v in versions)
        return out

    async def up(self, ctx: MigrationContext) -> None:
        from jobbers.adapters.static import StaticRoutingBackend

        backend = ctx.migrator.routing_backend
        if ctx.migrator.routing_kind == "static" or isinstance(backend, StaticRoutingBackend):
            logger.warning(
                "App %s: routing defaults (migration %d) skipped on the static routing backend; "
                "add queues %s and routing for %s to the static config instead",
                ctx.app.name,
                self.id,
                [q.name for q in self.queues],
                list(self.routing),
            )
            return
        backend = ctx.routing_backend
        notify = ctx.migrator.routing_notifications
        routes = self._resolve_routes(ctx.app)

        for q in self.queues:
            if await backend.create_queue_config(q.to_queue_config()):
                logger.info("App %s: created queue %s", ctx.app.name, q.name)
            else:
                logger.info("App %s: queue %s already exists; leaving it unchanged", ctx.app.name, q.name)

        for role, wanted in self.roles.items():
            if await backend.create_role(role, set(wanted)):
                logger.info("App %s: created role %s with %s", ctx.app.name, role, sorted(wanted))
            else:
                current = await backend.get_queues(role)
                missing = set(wanted) - current
                if not missing:
                    continue
                await backend.save_role(role, current | missing)
                logger.info("App %s: added %s to role %s", ctx.app.name, sorted(missing), role)
            if notify is not None:
                await _notify(notify.bump_refresh_tag(role), f"POST /roles/{role}/refresh")

        changed_routing = False
        for rc in routes:
            if await backend.get_routing_config(rc.task_name, rc.task_version) is not None:
                logger.info(
                    "App %s: routing for %s v%d already set; leaving it unchanged",
                    ctx.app.name,
                    rc.task_name,
                    rc.task_version,
                )
                continue
            await backend.save_routing_config(rc)
            changed_routing = True
        if changed_routing and notify is not None:
            await _notify(notify.bump_routing_version(), "restart the workers")


async def _notify(call: Awaitable[Any], fallback: str) -> None:
    """Send a routing change notification; a failure only warns (the change itself is saved)."""
    try:
        await call
    except Exception as exc:
        logger.warning(
            "Routing defaults saved, but notifying workers failed (%s); %s to pick it up", exc, fallback
        )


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
    def session(
        self, app: str, *, exclusive: bool = True
    ) -> contextlib.AbstractAsyncContextManager[tuple[LedgerSession, Any]]: ...


def _now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def _advisory_key(app: str) -> int:
    digest = hashlib.sha256(f"jobbers_app_migrations:{app}".encode()).digest()
    return int.from_bytes(digest[:8], "big", signed=True)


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

    @property
    def key(self) -> str:
        return f"sql:{self.engine.url.render_as_string(hide_password=True)}"

    async def applied(self, app: str) -> dict[int, AppliedMigration]:
        async with self.engine.connect() as conn:
            return await _read_sql_ledger(conn, app)

    @contextlib.asynccontextmanager
    async def session(self, app: str, *, exclusive: bool = True) -> AsyncIterator[tuple[LedgerSession, Any]]:
        """
        Open a locked ledger transaction for one migration.

        With *exclusive* (``sql`` migrations) the migration runs inside this transaction.
        Without it (``routing`` migrations, whose writes go through the routing backend's
        own connections) SQLite's write lock is not taken up front, so those writes can't
        deadlock against it; such migrations must be idempotent.
        """
        lock = self._locks.setdefault(app, asyncio.Lock())
        async with lock, self.engine.connect() as conn:
            dialect = conn.dialect.name
            if dialect == "sqlite" and exclusive:
                # pysqlite/aiosqlite only BEGIN lazily before DML, so DDL would autocommit
                # outside our transaction. BEGIN IMMEDIATE makes the whole migration one
                # transaction and takes the write lock up front, serialising processes.
                await conn.exec_driver_sql("BEGIN IMMEDIATE")
            elif dialect == "postgresql":
                await conn.execute(text("SELECT pg_advisory_xact_lock(:k)"), {"k": _advisory_key(app)})
            try:
                await conn.run_sync(lambda c: ledger_table.create(c, checkfirst=True))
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
    async def session(self, app: str, *, exclusive: bool = True) -> AsyncIterator[tuple[LedgerSession, Any]]:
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
        """The Redis client (``redis`` migrations, and routing ledgers kept in Redis)."""
        if self.migrator.redis is None:
            raise MigrationError("No Redis client is configured for migrations")
        return self.migrator.redis

    @property
    def routing_backend(self) -> RoutingBackendProtocol:
        if self.migrator.routing_backend is None:
            raise MigrationError("No routing backend is configured for migrations")
        return self.migrator.routing_backend


def _default_engine_factory(url: str) -> AsyncEngine:
    from jobbers.db import create_sql_engine

    return create_sql_engine(url)


class AppMigrator:
    """
    Reads ledgers and applies app migrations.

    Give it the stores the deployment uses: the Jobbers SQL engine, the Redis client, and
    the routing backend (plus its kind: ``sql`` / ``redis`` / ``redis_json`` / ``static``).
    Engines it creates for apps with their own ``migration_engine`` URL are disposed by
    :meth:`close` (or ``async with``).
    """

    def __init__(
        self,
        *,
        sql_engine: AsyncEngine | None = None,
        redis: redis.Redis | None = None,
        routing_backend: RoutingBackendProtocol | None = None,
        routing_kind: str | None = None,
        routing_notifications: RoutingNotificationProtocol | None = None,
        engine_factory: Callable[[str], AsyncEngine] | None = None,
    ) -> None:
        self.sql_engine = sql_engine
        self.redis = redis
        self.routing_backend = routing_backend
        self.routing_kind = routing_kind
        self.routing_notifications = routing_notifications
        # Default: Jobbers' own engine setup (SQL_PATH-style pool params, SQLite FK pragma).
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
        if app.migration_engine:
            url = getattr(app.settings, app.migration_engine, None)
            if url is not None and hasattr(url, "get_secret_value"):
                url = url.get_secret_value()
            if url:
                url = str(url)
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

    def ledger_for(self, app: JobbersApp, target: str) -> MigrationLedger | None:
        """Return the ledger recording *target* migrations for *app*; ``None`` if not tracked."""
        if target == MigrationTarget.SQL:
            return self._sql_ledger(self.engine_for(app))
        if target == MigrationTarget.REDIS:
            return self._redis_ledger()
        if target == MigrationTarget.ROUTING:
            return self._routing_ledger()
        raise MigrationError(f"Unknown migration target {target!r}")

    def _routing_ledger(self) -> MigrationLedger | None:
        kind = self.routing_kind
        if kind == "static":
            return None
        if kind == "sql":
            if self.sql_engine is None:
                raise MigrationError("Routing migrations need the Jobbers SQL engine (ROUTING_BACKEND=sql)")
            return self._sql_ledger(self.sql_engine)
        if kind in ("redis", "redis_json"):
            return self._redis_ledger()
        raise MigrationError(f"Routing migrations need a known routing backend kind, got {kind!r}")

    # ── reading

    async def status(self, app: JobbersApp) -> AppMigrationStatus:
        """Compare *app*'s declared migrations with its ledgers. Never raises for ledger errors."""
        result = AppMigrationStatus(app=app.name, expected=app.schema_version)
        applied: dict[int, AppliedMigration] = {}
        untracked_targets: set[str] = set()
        ledgers: dict[str, MigrationLedger] = {}
        for target in dict.fromkeys(m.target for m in app.migrations):
            try:
                led = self.ledger_for(app, target)
            except Exception as exc:
                result.errors.append(f"{target}: {exc}")
                continue
            if led is None:
                untracked_targets.add(target)
            else:
                ledgers[led.key] = led
        for led in ledgers.values():
            try:
                applied.update(await led.applied(app.name))
            except Exception as exc:
                result.errors.append(f"{led.key}: {exc}")

        declared = {m.id for m in app.migrations}
        for m in app.migrations:
            entry = applied.get(m.id)
            if m.target in untracked_targets:
                state = MigrationState.APPLIED  # e.g. routing defaults on the static backend
            elif entry is not None:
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
        if ledger is None:
            # Untracked target (routing on the static backend): run for its side effects/warnings.
            await m.up(MigrationContext(app, self, m.target, None))
            return False
        try:
            exclusive = m.target != MigrationTarget.ROUTING
            async with ledger.session(app.name, exclusive=exclusive) as (sess, handle):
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
