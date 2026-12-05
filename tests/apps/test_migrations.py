import asyncio

import fakeredis.aioredis
import pytest
import pytest_asyncio
from sqlalchemy import Column, Integer, MetaData, String, Table, inspect, text
from sqlalchemy.ext.asyncio import create_async_engine

from jobbers.apps import AppDefinitionError, AppSettings, JobbersApp
from jobbers.apps.migrations import (
    LEDGER_TABLE_NAME,
    AppMigrationStatusKind,
    AppMigrator,
    Migration,
    MigrationError,
    MigrationLockError,
    MigrationState,
    RedisLedger,
    RedisMigration,
    SQLMigration,
    create_table,
    drop_table,
    migration_checksum,
)
from jobbers.registry import clear_registry

widgets_meta = MetaData()
widgets = Table("widgets", widgets_meta, Column("id", Integer, primary_key=True), Column("sku", String))


@pytest.fixture(autouse=True)
def _clean():
    clear_registry()
    yield
    clear_registry()


@pytest_asyncio.fixture
async def engine(tmp_path):
    # A file DB, so separate connections (and "processes") see the same data.
    eng = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'jobbers.db'}")
    yield eng
    await eng.dispose()


@pytest_asyncio.fixture
async def fake_redis():
    client = fakeredis.aioredis.FakeRedis()
    yield client
    await client.aclose()


class Counter:
    """Counts how often a migration body runs."""

    def __init__(self) -> None:
        self.calls = 0


def _sql_app(counter: Counter | None = None, name: str = "shop") -> JobbersApp:
    def add_rows(conn) -> None:
        if counter is not None:
            counter.calls += 1
        conn.execute(text("INSERT INTO widgets (sku) VALUES ('a')"))

    return JobbersApp(
        name=name,
        version="1.0.0",
        migrations=[
            SQLMigration(1, "create widgets", up=create_table(widgets)),
            SQLMigration(2, "seed widgets", up=add_rows),
        ],
    )


async def _table_names(engine) -> list[str]:
    async with engine.connect() as conn:
        return await conn.run_sync(lambda c: inspect(c).get_table_names())


async def _count_widgets(engine) -> int:
    async with engine.connect() as conn:
        return (await conn.execute(text("SELECT count(*) FROM widgets"))).scalar_one()


# ── Model ─────────────────────────────────────────────────────────────────────


def test_schema_version_is_max_id_and_migrations_sorted() -> None:
    m2 = SQLMigration(2, "b", up=create_table(widgets))
    m1 = SQLMigration(1, "a", up=create_table(widgets))
    app = JobbersApp(name="shop", version="1", migrations=[m2, m1])
    assert app.schema_version == 2
    assert [m.id for m in app.migrations] == [1, 2]
    assert JobbersApp(name="empty", version="1").schema_version == 0
    assert isinstance(m1, Migration)


@pytest.mark.parametrize(
    ("migrations", "match"),
    [
        ([SQLMigration(0, "a", up=lambda c: None)], "positive ints"),
        ([SQLMigration(1, "a", up=lambda c: None), SQLMigration(1, "b", up=lambda c: None)], "duplicate"),
        ([SQLMigration(1, "", up=lambda c: None)], "needs a name"),
    ],
)
def test_invalid_migrations_rejected(migrations, match) -> None:
    with pytest.raises(AppDefinitionError, match=match):
        JobbersApp(name="shop", version="1", migrations=migrations)


def test_unknown_target_rejected() -> None:
    m = SQLMigration(1, "a", up=lambda c: None)
    m.target = "mongo"  # type: ignore[misc]
    with pytest.raises(AppDefinitionError, match="unknown target"):
        JobbersApp(name="shop", version="1", migrations=[m])


def test_migration_engine_must_name_a_settings_field() -> None:
    with pytest.raises(AppDefinitionError, match="migration_engine"):
        JobbersApp(name="shop", version="1", migration_engine="database_url")


def test_checksum_changes_with_name_and_body() -> None:
    a = SQLMigration(1, "a", up=create_table(widgets))
    assert migration_checksum(a) == migration_checksum(SQLMigration(1, "a", up=create_table(widgets)))
    assert migration_checksum(a) != migration_checksum(SQLMigration(1, "b", up=create_table(widgets)))
    assert migration_checksum(a) != migration_checksum(SQLMigration(1, "a", up=drop_table(widgets)))


def test_create_table_needs_tables() -> None:
    with pytest.raises(ValueError, match="at least one"):
        create_table()


# ── SQL ledger ────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_sql_apply_records_ledger_and_is_idempotent(engine) -> None:
    counter = Counter()
    app = _sql_app(counter)
    async with AppMigrator(sql_engine=engine) as migrator:
        before = await migrator.status(app)
        assert before.status == AppMigrationStatusKind.PENDING
        assert before.pending_ids == [1, 2]
        assert before.applied_version == 0
        assert LEDGER_TABLE_NAME not in await _table_names(engine)  # status reads, never creates

        applied = await migrator.apply(app)
        assert [m.id for m in applied] == [1, 2]
        assert await migrator.apply(app) == []  # second apply: no-op
        assert counter.calls == 1
        assert await _count_widgets(engine) == 1

        after = await migrator.status(app)
        assert after.status == AppMigrationStatusKind.UP_TO_DATE
        assert after.applied_version == 2
        assert all(m.state == MigrationState.APPLIED and m.applied_at for m in after.migrations)
        ledger = await migrator.ledger_for(app, "sql").applied("shop")
        assert ledger[1].app_version == "1.0.0"
        assert ledger[1].checksum == migration_checksum(app.migrations[0])


@pytest.mark.asyncio
async def test_sql_dry_run_changes_nothing(engine) -> None:
    async with AppMigrator(sql_engine=engine) as migrator:
        would = await migrator.apply(_sql_app(), dry_run=True)
    assert [m.id for m in would] == [1, 2]
    assert await _table_names(engine) == []


@pytest.mark.asyncio
async def test_sql_failed_migration_rolls_back_ddl_and_ledger(engine) -> None:
    def boom(conn) -> None:
        conn.execute(text("CREATE TABLE half_done (id INTEGER)"))
        raise RuntimeError("kaboom")

    app = JobbersApp(name="shop", version="1", migrations=[SQLMigration(1, "bad", up=boom)])
    async with AppMigrator(sql_engine=engine) as migrator:
        with pytest.raises(MigrationError, match=r"migration 1 \(bad\) failed: kaboom"):
            await migrator.apply(app)
        assert (await migrator.status(app)).pending_ids == [1]
    assert "half_done" not in await _table_names(engine)


@pytest.mark.asyncio
async def test_sql_async_up_callable(engine) -> None:
    async def up(conn) -> None:
        await conn.execute(text("CREATE TABLE async_made (id INTEGER)"))

    app = JobbersApp(name="shop", version="1", migrations=[SQLMigration(1, "async", up=up)])
    async with AppMigrator(sql_engine=engine) as migrator:
        await migrator.apply(app)
    assert "async_made" in await _table_names(engine)


@pytest.mark.asyncio
async def test_sql_concurrent_apply_does_not_double_apply(engine) -> None:
    """Two migrators (as if two deploy jobs) racing on the same DB apply each migration once."""
    counter = Counter()
    app = _sql_app(counter)
    async with AppMigrator(sql_engine=engine) as m1, AppMigrator(sql_engine=engine) as m2:
        results = await asyncio.gather(m1.apply(app), m2.apply(app), m1.apply(app))
    assert sorted(m.id for r in results for m in r) == [1, 2]
    assert counter.calls == 1
    assert await _count_widgets(engine) == 1


@pytest.mark.asyncio
async def test_checksum_mismatch_warns_and_is_reported(engine, caplog) -> None:
    async with AppMigrator(sql_engine=engine) as migrator:
        await migrator.apply(_sql_app())
        edited = JobbersApp(
            name="shop",
            version="1.0.1",
            migrations=[
                SQLMigration(1, "create widgets (renamed)", up=create_table(widgets)),
                _sql_app().migrations[1],
            ],
        )
        st = await migrator.status(edited)
        assert st.status == AppMigrationStatusKind.UP_TO_DATE
        assert [m.checksum_mismatch for m in st.migrations] == [True, False]
        assert await migrator.apply(edited) == []
    assert "checksum mismatch" in caplog.text


@pytest.mark.asyncio
async def test_status_detects_ahead(engine) -> None:
    async with AppMigrator(sql_engine=engine) as migrator:
        await migrator.apply(_sql_app())
        older = JobbersApp(name="shop", version="0.9", migrations=[_sql_app().migrations[0]])
        st = await migrator.status(older)
    assert st.status == AppMigrationStatusKind.AHEAD
    assert st.ahead_ids == [2]
    assert st.applied_version == 2


@pytest.mark.asyncio
async def test_status_unknown_when_store_missing() -> None:
    async with AppMigrator() as migrator:
        st = await migrator.status(_sql_app())
        assert st.status == AppMigrationStatusKind.UNKNOWN
        assert all(m.state == MigrationState.UNKNOWN for m in st.migrations)
        with pytest.raises(MigrationError, match="Cannot read ledger"):
            await migrator.apply(_sql_app(), dry_run=True)
        with pytest.raises(MigrationError, match="no SQL engine"):
            await migrator.apply(_sql_app())


@pytest.mark.asyncio
async def test_per_app_engine_from_settings(engine, tmp_path) -> None:
    class ShopSettings(AppSettings):
        database_url: str

    other_url = f"sqlite+aiosqlite:///{tmp_path / 'app.db'}"
    app = JobbersApp(
        name="shop",
        version="1",
        settings=ShopSettings,
        migration_engine="database_url",
        migrations=[SQLMigration(1, "create widgets", up=create_table(widgets))],
    )
    app.configure_settings({"database_url": other_url}, environ={})
    async with AppMigrator(sql_engine=engine) as migrator:
        await migrator.apply(app)
        assert (await migrator.status(app)).status == AppMigrationStatusKind.UP_TO_DATE
    # The table *and* the ledger live in the app's DB, not the Jobbers DB.
    assert await _table_names(engine) == []
    app_engine = create_async_engine(other_url)
    try:
        assert set(await _table_names(app_engine)) == {"widgets", LEDGER_TABLE_NAME}
    finally:
        await app_engine.dispose()


@pytest.mark.asyncio
async def test_context_exposes_settings_and_rejects_wrong_handles(engine) -> None:
    class S(AppSettings):
        flag: bool = True

    seen = {}

    async def up(conn) -> None:
        pass

    class Probe:
        id = 1
        name = "probe"
        target = "sql"

        async def up(self, ctx) -> None:
            seen["settings"] = ctx.settings
            seen["conn"] = ctx.connection
            with pytest.raises(MigrationError, match="No Redis"):
                _ = ctx.redis
            with pytest.raises(MigrationError, match="No routing backend"):
                _ = ctx.routing_backend

    app = JobbersApp(name="shop", version="1", settings=S, migrations=[Probe()])
    app.configure_settings({}, environ={})
    async with AppMigrator(sql_engine=engine) as migrator:
        await migrator.apply(app)
    assert seen["settings"].flag is True
    assert seen["conn"] is not None


# ── Redis ledger ──────────────────────────────────────────────────────────────


def _redis_app(counter: Counter) -> JobbersApp:
    async def up(client) -> None:
        counter.calls += 1
        await client.incr("shop:counter")

    async def up2(client) -> None:
        await client.set("shop:flag", "1")

    return JobbersApp(
        name="shop",
        version="2.0",
        migrations=[RedisMigration(1, "counter", up=up), RedisMigration(2, "flag", up=up2)],
    )


@pytest.mark.asyncio
async def test_redis_apply_records_ledger_and_is_idempotent(fake_redis) -> None:
    counter = Counter()
    app = _redis_app(counter)
    async with AppMigrator(redis=fake_redis) as migrator:
        assert (await migrator.status(app)).pending_ids == [1, 2]
        assert [m.id for m in await migrator.apply(app)] == [1, 2]
        assert await migrator.apply(app) == []
        st = await migrator.status(app)
    assert st.status == AppMigrationStatusKind.UP_TO_DATE
    assert counter.calls == 1
    assert await fake_redis.get("shop:counter") == b"1"
    assert await fake_redis.hlen("jobbers:app_migrations:shop") == 2
    assert not await fake_redis.exists("jobbers:app_migrations_lock:shop")


@pytest.mark.asyncio
async def test_redis_dry_run_changes_nothing(fake_redis) -> None:
    counter = Counter()
    async with AppMigrator(redis=fake_redis) as migrator:
        assert len(await migrator.apply(_redis_app(counter), dry_run=True)) == 2
    assert counter.calls == 0
    assert await fake_redis.keys("*") == []


@pytest.mark.asyncio
async def test_redis_concurrent_apply_does_not_double_apply(fake_redis) -> None:
    counter = Counter()
    app = _redis_app(counter)
    async with AppMigrator(redis=fake_redis) as m1, AppMigrator(redis=fake_redis) as m2:
        results = await asyncio.gather(m1.apply(app), m2.apply(app), m2.apply(app))
    assert sorted(m.id for r in results for m in r) == [1, 2]
    assert counter.calls == 1
    assert await fake_redis.get("shop:counter") == b"1"


@pytest.mark.asyncio
async def test_redis_lock_timeout(fake_redis) -> None:
    await fake_redis.set("jobbers:app_migrations_lock:shop", "someone-else")
    ledger = RedisLedger(fake_redis, lock_timeout=0.05, poll=0.01)
    with pytest.raises(MigrationLockError, match="Timed out"):
        async with ledger.session("shop"):
            pass  # pragma: no cover


@pytest.mark.asyncio
async def test_redis_migration_without_client() -> None:
    async with AppMigrator() as migrator:
        with pytest.raises(MigrationError, match="need a Redis client"):
            await migrator.apply(_redis_app(Counter()))


@pytest.mark.asyncio
async def test_mixed_targets_status(engine, fake_redis) -> None:
    counter = Counter()

    async def up(client) -> None:
        counter.calls += 1

    app = JobbersApp(
        name="shop",
        version="1",
        migrations=[
            SQLMigration(1, "create widgets", up=create_table(widgets)),
            RedisMigration(2, "index", up=up),
        ],
    )
    async with AppMigrator(sql_engine=engine, redis=fake_redis) as migrator:
        await migrator.apply(app)
        st = await migrator.status(app)
    assert st.status == AppMigrationStatusKind.UP_TO_DATE
    assert st.applied_ids == [1, 2]


@pytest.mark.asyncio
async def test_redis_lock_renewed_for_migrations_longer_than_ttl(fake_redis) -> None:
    """A migration outliving lock_ttl keeps the lock, so a racing migrator can't run it again."""
    counter = Counter()

    async def slow(client) -> None:
        counter.calls += 1
        await asyncio.sleep(0.5)  # > 2x lock_ttl

    app = JobbersApp(name="shop", version="1", migrations=[RedisMigration(1, "slow", up=slow)])
    m1, m2 = AppMigrator(redis=fake_redis), AppMigrator(redis=fake_redis)
    m1._ledgers["redis"] = RedisLedger(fake_redis, lock_ttl=0.2, poll=0.01)
    m2._ledgers["redis"] = RedisLedger(fake_redis, lock_ttl=0.2, poll=0.01)

    async def second() -> list:
        await asyncio.sleep(0.3)  # start after the original TTL would have expired
        return await m2.apply(app)

    first_result, second_result = await asyncio.gather(m1.apply(app), second())
    assert [m.id for m in first_result] == [1]
    assert second_result == []
    assert counter.calls == 1
    assert not await fake_redis.exists("jobbers:app_migrations_lock:shop")


@pytest.mark.asyncio
async def test_redis_lost_lock_refuses_to_record(fake_redis) -> None:
    async def steal_lock(client) -> None:
        await client.set("jobbers:app_migrations_lock:shop", "someone-else")

    app = JobbersApp(name="shop", version="1", migrations=[RedisMigration(1, "x", up=steal_lock)])
    async with AppMigrator(redis=fake_redis) as migrator:
        with pytest.raises(MigrationLockError, match="Lost migration lock"):
            await migrator.apply(app)
        assert (await migrator.status(app)).pending_ids == [1]
    # The other holder's lock is left alone.
    assert await fake_redis.get("jobbers:app_migrations_lock:shop") == b"someone-else"


class _UrlSettings(AppSettings):
    """Holds an app's own database URL."""

    database_url: str


def _url_app(url: str) -> JobbersApp:
    app = JobbersApp(name="shop", version="1", settings=_UrlSettings, migration_engine="database_url")
    app.configure_settings({"database_url": url}, environ={})
    return app


@pytest.mark.asyncio
async def test_per_app_sqlite_engine_enforces_foreign_keys(tmp_path) -> None:
    app = _url_app(f"sqlite+aiosqlite:///{tmp_path / 'app.db'}")
    async with AppMigrator() as migrator:
        engine = migrator.engine_for(app)
        async with engine.connect() as conn:
            assert (await conn.exec_driver_sql("PRAGMA foreign_keys")).scalar_one() == 1


@pytest.mark.asyncio
async def test_per_app_engine_strips_pool_params_from_url() -> None:
    app = _url_app("postgresql+asyncpg://u:p@localhost/app?pool_size=2&max_overflow=1")
    async with AppMigrator() as migrator:
        engine = migrator.engine_for(app)  # no connection is made
        assert "pool_size" not in engine.url.query
        assert engine.pool.size() == 2
