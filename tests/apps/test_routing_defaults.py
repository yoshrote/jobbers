from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from jobbers.adapters.redis import RedisRoutingBackend
from jobbers.adapters.redis_json import RedisJSONRoutingBackend
from jobbers.adapters.sql import SQLRoutingBackend
from jobbers.adapters.static import StaticRoutingBackend
from jobbers.apps import AppDefinitionError, JobbersApp
from jobbers.apps.migrations import (
    AppMigrationStatusKind,
    AppMigrator,
    MigrationError,
    QueueDefault,
    RoutingDefaults,
    parse_rate,
)
from jobbers.migrations.runner import run_migrations
from jobbers.models.queue_config import QueueConfig, RatePeriod
from jobbers.models.task_routing import RoutingConfig, RoutingStrategy
from jobbers.registry import clear_registry


@pytest.fixture(autouse=True)
def _clean():
    clear_registry()
    yield
    clear_registry()


@pytest_asyncio.fixture(params=["sql", "redis", "redis_json"], ids=["sql", "redis", "redis_json"])
async def routing_migrator(request, redis, tmp_path):
    """Yield an AppMigrator wired to each dynamic routing backend, with the ledger in the same store."""
    notify = AsyncMock()
    if request.param == "sql":
        # File-backed so the ledger connection and the backend's sessions share one DB.
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'routing.db'}")
        await run_migrations(engine, features={"routing"})
        backend = SQLRoutingBackend(async_sessionmaker(engine, expire_on_commit=False))
        migrator = AppMigrator(
            sql_engine=engine, routing_backend=backend, routing_kind="sql", routing_notifications=notify
        )
        yield migrator
        await engine.dispose()
        return
    if request.param == "redis":
        backend = RedisRoutingBackend(redis)
    else:
        backend = RedisJSONRoutingBackend(redis)
        await backend.ensure_indexes()
    yield AppMigrator(
        redis=redis, routing_backend=backend, routing_kind=request.param, routing_notifications=notify
    )


def _email_app(**routing_kwargs) -> JobbersApp:
    kwargs = {
        "queues": [QueueDefault("email", max_concurrent=5, rate="60/minute")],
        "routing": {"email.send": ["email"]},
        "roles": {"default": ["email"]},
    }
    kwargs.update(routing_kwargs)
    app = JobbersApp(name="email", version="1.0", migrations=[RoutingDefaults(1, **kwargs)])

    @app.task(name="send", version=1)
    async def send() -> None:  # pragma: no cover
        pass

    @app.task(name="send", version=2)
    async def send_v2() -> None:  # pragma: no cover
        pass

    return app


# ── Parsing / validation ──────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("rate", "expected"),
    [
        ("60/minute", (60, 1, RatePeriod.MINUTE)),
        ("5/2 hours", (5, 2, RatePeriod.HOUR)),
        (" 1 / day ", (1, 1, RatePeriod.DAY)),
    ],
)
def test_parse_rate(rate, expected) -> None:
    assert parse_rate(rate) == expected


@pytest.mark.parametrize("rate", ["60", "x/minute", "0/minute", "1/0 minute", "1/fortnight"])
def test_parse_rate_rejects(rate) -> None:
    with pytest.raises(ValueError, match="Invalid rate"):
        parse_rate(rate)


def test_invalid_definitions_rejected_early() -> None:
    with pytest.raises(ValueError, match="Invalid rate"):
        RoutingDefaults(1, queues=[QueueDefault("q", rate="lots")])
    with pytest.raises(ValueError, match="needs at least one queue"):
        RoutingDefaults(1, routing={"t": []})
    with pytest.raises(ValueError, match="not a string"):
        RoutingDefaults(1, routing={"t": "email"})
    with pytest.raises(AppDefinitionError):
        JobbersApp(name="x", version="1", migrations=[RoutingDefaults(0)])


def test_checksum_material_is_stable() -> None:
    a = RoutingDefaults(1, queues=[QueueDefault("q")], routing={"t@1": ["q"]})
    b = RoutingDefaults(1, queues=[QueueDefault("q")], routing={"t@1": ["q"]})
    c = RoutingDefaults(1, queues=[QueueDefault("q", max_concurrent=3)], routing={"t@1": ["q"]})
    assert a.checksum_material() == b.checksum_material() != c.checksum_material()


# ── Contract across routing backends ──────────────────────────────────────────


@pytest.mark.asyncio
async def test_seeds_queue_role_and_routing_and_records_ledger(routing_migrator) -> None:
    app = _email_app()
    backend = routing_migrator.routing_backend
    assert (await routing_migrator.status(app)).pending_ids == [1]

    assert [m.id for m in await routing_migrator.apply(app)] == [1]

    q = await backend.get_queue_config("email")
    assert q == QueueConfig(
        name="email", max_concurrent=5, rate_numerator=60, rate_denominator=1, rate_period=RatePeriod.MINUTE
    )
    assert await backend.get_queues("default") == {"email"}
    for version in (1, 2):  # no @version: every declared version of the task
        rc = await backend.get_routing_config("email.send", version)
        assert rc is not None
        assert rc.strategy == RoutingStrategy.SINGLE
        assert rc.queues == ["email"]
    assert (await routing_migrator.status(app)).status == AppMigrationStatusKind.UP_TO_DATE
    routing_migrator.routing_notifications.bump_refresh_tag.assert_awaited_with("default")
    routing_migrator.routing_notifications.bump_routing_version.assert_awaited()

    # Re-applying is a no-op.
    assert await routing_migrator.apply(app) == []


@pytest.mark.asyncio
async def test_preexisting_config_left_untouched(routing_migrator) -> None:
    backend = routing_migrator.routing_backend
    operator_queue = QueueConfig(name="email", max_concurrent=1)
    await backend.save_queue_config(operator_queue)
    await backend.save_queue_config(QueueConfig(name="ops"))
    await backend.save_role("default", {"ops"})
    operator_route = RoutingConfig(
        task_name="email.send", task_version=1, strategy=RoutingStrategy.SINGLE, queues=["ops"]
    )
    await backend.save_routing_config(operator_route)

    await routing_migrator.apply(_email_app())

    assert await backend.get_queue_config("email") == operator_queue
    assert await backend.get_routing_config("email.send", 1) == operator_route
    # v2 had no rule, so it gets the default; the role keeps its queue and gains "email".
    assert (await backend.get_routing_config("email.send", 2)).queues == ["email"]
    assert await backend.get_queues("default") == {"ops", "email"}


@pytest.mark.asyncio
async def test_existing_role_already_complete_is_not_rewritten(routing_migrator) -> None:
    backend = routing_migrator.routing_backend
    await backend.save_queue_config(QueueConfig(name="email"))
    await backend.save_role("default", {"email"})
    routing_migrator.routing_notifications.bump_refresh_tag.reset_mock()

    await routing_migrator.apply(_email_app(routing={}))

    routing_migrator.routing_notifications.bump_refresh_tag.assert_not_awaited()
    routing_migrator.routing_notifications.bump_routing_version.assert_not_awaited()


@pytest.mark.asyncio
async def test_weighted_local_name_and_explicit_version(routing_migrator) -> None:
    backend = routing_migrator.routing_backend
    app = _email_app(
        queues=[QueueDefault("a"), QueueDefault("b")],
        roles={},
        routing={"send@2": {"queues": ["a", "b"], "weights": [3, 1]}, "other.task@7": ["a", "b"]},
    )
    await routing_migrator.apply(app)
    assert await backend.get_routing_config("email.send", 1) is None
    rc = await backend.get_routing_config("email.send", 2)
    assert (rc.strategy, rc.queues, rc.weights) == (RoutingStrategy.WEIGHTED, ["a", "b"], [3.0, 1.0])
    other = await backend.get_routing_config("other.task", 7)
    assert other.weights == [1.0, 1.0]


@pytest.mark.asyncio
async def test_unknown_task_without_version_fails(routing_migrator) -> None:
    app = _email_app(routing={"other.task": ["email"]})
    with pytest.raises(MigrationError, match="give an explicit @version"):
        await routing_migrator.apply(app)
    assert (await routing_migrator.status(app)).pending_ids == [1]


# ── Static backend ────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_static_backend_is_noop_with_warning(caplog) -> None:
    backend = StaticRoutingBackend()
    app = _email_app()
    async with AppMigrator(routing_backend=backend, routing_kind="static") as migrator:
        assert await migrator.apply(app) == []
        st = await migrator.status(app)
    assert "skipped on the static routing backend" in caplog.text
    assert st.status == AppMigrationStatusKind.UP_TO_DATE
    assert await backend.get_queue_config("email") is None


@pytest.mark.asyncio
async def test_unknown_routing_kind_is_an_error() -> None:
    async with AppMigrator(routing_kind=None) as migrator:
        st = await migrator.status(_email_app())
        assert st.status == AppMigrationStatusKind.UNKNOWN
        with pytest.raises(MigrationError, match="known routing backend kind"):
            await migrator.apply(_email_app())
