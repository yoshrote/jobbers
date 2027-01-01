import io
from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy import inspect, text
from sqlalchemy.ext.asyncio import create_async_engine

from jobbers.migrations import runner
from jobbers.migrations.schema import TABLE_GROUPS, metadata
from jobbers.registry import reset_registry
from tests.apps import _migrate_apps


@pytest.fixture(autouse=True)
def _reset_sql_env(monkeypatch):
    monkeypatch.setenv("SQL_PATH", "sqlite+aiosqlite:///:memory:")


@pytest.mark.asyncio
async def test_run_migrations_empty_features_creates_no_tables():
    """An explicitly empty (non-None) features set must create nothing, not fall back to 'all tables'."""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    try:
        await runner.run_migrations(engine, features=set())
        async with engine.connect() as conn:
            table_names = await conn.run_sync(lambda c: inspect(c).get_table_names())
        assert table_names == []
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_run_migrations_features_creates_only_requested_tables():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    try:
        await runner.run_migrations(engine, features={"dead_letter"})
        async with engine.connect() as conn:
            table_names = await conn.run_sync(lambda c: inspect(c).get_table_names())
        assert table_names == ["dead_letter_queue"]
    finally:
        await engine.dispose()


def test_every_table_belongs_to_exactly_one_feature_group():
    """
    A table missing from TABLE_GROUPS is never created in production.

    ``jobbers_migrate`` and ``db.py`` always pass ``features``, while tests mostly call
    ``run_migrations(features=None)`` -- which creates everything and so hides the gap.
    """
    grouped = [t.name for tables in TABLE_GROUPS.values() for t in tables]
    assert sorted(grouped) == sorted(metadata.tables)


@pytest.mark.asyncio
async def test_run_migrations_task_state_creates_dag_scope_tables():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    try:
        await runner.run_migrations(engine, features={"task_state"})
        async with engine.connect() as conn:
            table_names = await conn.run_sync(lambda c: inspect(c).get_table_names())
        assert {"dag_fanouts", "dag_scopes", "dag_scope_members", "dag_scope_terminals"} <= set(table_names)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_run_cli_only_migrates_backends_set_to_sql(monkeypatch):
    """jobbers_migrate should only create tables for backends actually configured as sql."""
    monkeypatch.setattr("jobbers.db.TASK_BACKEND", "sql")
    monkeypatch.setattr("jobbers.db.DLQ_BACKEND", "redis")
    monkeypatch.setattr("jobbers.db.TASK_SCHEDULER_BACKEND", "redis")
    monkeypatch.setattr("jobbers.db.CRON_DAG_SCHEDULER_BACKEND", "redis")
    monkeypatch.setenv("ROUTING_BACKEND", "redis")

    captured = {}

    async def fake_run_migrations(engine, features=None):
        captured["features"] = features

    monkeypatch.setattr(runner, "run_migrations", fake_run_migrations)

    await runner.run_cli()

    assert captured["features"] == {"task_state"}


@pytest.mark.asyncio
async def test_run_cli_skips_redis_json_indexes_by_default(monkeypatch):
    monkeypatch.delenv("ROUTING_BACKEND", raising=False)
    called = False

    async def fake_ensure(redis_url):
        nonlocal called
        called = True

    monkeypatch.setattr(runner, "ensure_redis_json_routing_indexes", fake_ensure)

    await runner.run_cli()

    assert called is False


@pytest.mark.asyncio
async def test_run_cli_creates_redis_json_indexes_when_configured(monkeypatch):
    monkeypatch.setenv("ROUTING_BACKEND", "redis_json")
    monkeypatch.setenv("REDIS_URL", "redis://redis.example:6390")
    seen_url = None

    async def fake_ensure(redis_url):
        nonlocal seen_url
        seen_url = redis_url

    monkeypatch.setattr(runner, "ensure_redis_json_routing_indexes", fake_ensure)

    await runner.run_cli()

    assert seen_url == "redis://redis.example:6390"


@pytest.mark.asyncio
async def test_ensure_redis_json_routing_indexes_creates_indexes_and_closes_client(monkeypatch):
    from jobbers.adapters.redis_json import RedisJSONRoutingBackend

    fake_client = MagicMock()
    fake_client.close = AsyncMock()
    ensure_indexes_called = False

    async def fake_ensure_indexes(self):
        nonlocal ensure_indexes_called
        ensure_indexes_called = True

    monkeypatch.setattr(runner.redis, "from_url", lambda url, **kwargs: fake_client)
    monkeypatch.setattr(RedisJSONRoutingBackend, "ensure_indexes", fake_ensure_indexes)

    await runner.ensure_redis_json_routing_indexes("redis://example")

    assert ensure_indexes_called is True
    fake_client.close.assert_awaited_once()


# ── upgrading an existing database in place ─────────────────────────────────


async def _columns_and_indexes(engine, table: str) -> tuple[set[str], set[str]]:
    async with engine.connect() as conn:
        return await conn.run_sync(
            lambda c: (
                {col["name"] for col in inspect(c).get_columns(table)},
                {idx["name"] for idx in inspect(c).get_indexes(table)},
            )
        )


@pytest.mark.asyncio
async def test_run_migrations_adds_a_missing_column_with_a_server_default_to_existing_rows(tmp_path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'jobbers.db'}")
    try:
        await runner.run_migrations(engine)
        async with engine.begin() as conn:
            await conn.exec_driver_sql("INSERT INTO queues (name, max_concurrent) VALUES ('q', 1)")
            await conn.exec_driver_sql("ALTER TABLE queues DROP COLUMN priority")

        await runner.run_migrations(engine)

        async with engine.connect() as conn:
            rows = (await conn.exec_driver_sql("SELECT name, priority FROM queues")).all()
        assert rows == [("q", 0)]
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_run_migrations_adds_a_missing_index_to_an_existing_table(tmp_path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'jobbers.db'}")
    try:
        await runner.run_migrations(engine)
        async with engine.begin() as conn:
            await conn.exec_driver_sql("DROP INDEX idx_task_fan_in_dag_run")

        await runner.run_migrations(engine)

        _, indexes = await _columns_and_indexes(engine, "task_fan_in")
        assert "idx_task_fan_in_dag_run" in indexes
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_run_migrations_refuses_a_missing_not_null_column_without_a_default(tmp_path):
    """Existing rows would have no value for it; nothing is changed, including other fixable gaps."""
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'jobbers.db'}")
    try:
        await runner.run_migrations(engine)
        async with engine.begin() as conn:
            await conn.exec_driver_sql("ALTER TABLE queues DROP COLUMN priority")  # fixable
            await conn.exec_driver_sql("DROP TABLE dag_run_outcomes")
            await conn.exec_driver_sql(
                "CREATE TABLE dag_run_outcomes (dag_run_id VARCHAR(26) NOT NULL, task_id VARCHAR(26) NOT NULL,"
                " PRIMARY KEY (dag_run_id, task_id))"
            )  # missing the NOT NULL `outcome`

        with pytest.raises(runner.SchemaMismatchError, match=r"dag_run_outcomes\.outcome"):
            await runner.run_migrations(engine)

        columns, _ = await _columns_and_indexes(engine, "queues")
        assert "priority" not in columns
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_run_migrations_refuses_a_dropped_not_null_column_without_a_default(tmp_path):
    """Every insert, which no longer names it, would fail."""
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'jobbers.db'}")
    try:
        await runner.run_migrations(engine)
        async with engine.begin() as conn:
            await conn.exec_driver_sql("ALTER TABLE queues ADD COLUMN legacy INTEGER NOT NULL DEFAULT 0")
            await conn.exec_driver_sql("ALTER TABLE roles ADD COLUMN legacy_optional INTEGER")
        await runner.run_migrations(engine)  # a nullable or defaulted leftover is left alone

        async with engine.begin() as conn:
            await conn.exec_driver_sql("DROP TABLE role_queues")
            await conn.exec_driver_sql("DROP TABLE roles")
            await conn.exec_driver_sql(
                "CREATE TABLE roles (name VARCHAR PRIMARY KEY, refresh_tag VARCHAR, legacy INTEGER NOT NULL)"
            )

        with pytest.raises(runner.SchemaMismatchError, match=r"roles\.legacy is no longer in the schema"):
            await runner.run_migrations(engine)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_migrating_an_existing_database_adds_new_columns(tmp_path):
    """An existing SQL database is upgraded in place: a column the schema added since is added."""
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'jobbers.db'}")
    try:
        await runner.run_migrations(engine)
        async with engine.begin() as conn:  # the database as the previous release left it
            for table, column in (("tasks", "scope_id"), ("queues", "priority"), ("queues", "paused")):
                await conn.execute(text(f"ALTER TABLE {table} DROP COLUMN {column}"))

        await runner.run_migrations(engine)  # the upgrade

        async with engine.connect() as conn:
            columns = await conn.run_sync(
                lambda c: {t: {col["name"] for col in inspect(c).get_columns(t)} for t in ("tasks", "queues")}
            )
        assert "scope_id" in columns["tasks"]
        assert {"priority", "paused"} <= columns["queues"]
    finally:
        await engine.dispose()


# ── App migrations (jobbers_migrate --app / --status / --dry-run) ─────────────

APPS = ["tests.apps._migrate_apps:inventory", "tests.apps._migrate_apps:catalog"]


@pytest.fixture
def app_db(tmp_path, monkeypatch):
    url = f"sqlite+aiosqlite:///{tmp_path / 'jobbers.db'}"
    monkeypatch.setenv("SQL_PATH", url)
    monkeypatch.setenv("ROUTING_BACKEND", "sql")
    monkeypatch.delenv("JOBBERS_APPS", raising=False)
    monkeypatch.delenv("JOBBERS_CONFIG", raising=False)
    for name in ("TASK_BACKEND", "DLQ_BACKEND", "TASK_SCHEDULER_BACKEND", "CRON_DAG_SCHEDULER_BACKEND"):
        monkeypatch.setattr(f"jobbers.db.{name}", "redis")
    reset_registry()
    _migrate_apps.order.clear()
    _migrate_apps.hook_events.clear()
    yield url
    reset_registry()


async def _tables(url: str) -> set[str]:
    engine = create_async_engine(url)
    try:
        async with engine.connect() as conn:
            return set(await conn.run_sync(lambda c: inspect(c).get_table_names()))
    finally:
        await engine.dispose()


async def _cli(*argv: str, code: int = 0) -> str:
    out = io.StringIO()
    assert await runner.run_cli(runner.build_parser().parse_args(list(argv)), out=out) == code
    return out.getvalue()


def _app_args() -> list[str]:
    return [arg for ref in APPS for arg in ("--app", ref)]


@pytest.mark.asyncio
async def test_status_table_before_and_after_apply(app_db):
    before = await _cli("--status", *_app_args(), code=1)  # pending: a failed deploy gate
    assert before.splitlines() == [
        "APP        EXPECTED  APPLIED  PENDING  STATUS",
        "catalog    1         0        1        pending",
        "inventory  1         0        1        pending",
    ]
    assert await _tables(app_db) == set()  # --status changes nothing

    applied = await _cli(*_app_args())
    assert applied.splitlines() == [
        "catalog: applied 1 (create widgets) [sql]",
        "inventory: applied 1 (seed widgets) [sql]",
    ]
    # Only the hook that names migrate runs, before the migrations; then dependency order.
    assert _migrate_apps.order == ["inventory:migrate-hook", "catalog", "inventory"]

    after = await _cli("--status", *_app_args())
    assert after.splitlines()[1:] == [
        "catalog    1         1        -        up_to_date",
        "inventory  1         1        -        up_to_date",
    ]
    again = await _cli(*_app_args())
    assert again.splitlines() == [
        "catalog: up to date (schema version 1)",
        "inventory: up to date (schema version 1)",
    ]


@pytest.mark.asyncio
async def test_core_tables_created_before_app_migrations(app_db):
    await _cli(*_app_args())
    tables = await _tables(app_db)
    assert {"queues", "roles", "widgets", "jobbers_app_migrations"} <= tables


@pytest.mark.asyncio
async def test_dry_run_changes_nothing(app_db):
    out = await _cli("--dry-run", *_app_args())
    assert out.splitlines() == [
        "Dry run: nothing will be changed.",
        "Would ensure core Jobbers tables (create_all).",
        "catalog: would apply 1 (create widgets) [sql]",
        "inventory: would apply 1 (seed widgets) [sql]",
    ]
    assert await _tables(app_db) == set()
    assert _migrate_apps.order == []
    assert _migrate_apps.hook_events == []  # no lifecycle hooks on a dry run


@pytest.mark.asyncio
async def test_apply_runs_migrate_hooks(app_db):
    await _cli(*_app_args())
    assert _migrate_apps.hook_events == ["start", "stop"]


@pytest.mark.asyncio
async def test_status_with_no_apps(app_db):
    assert (await _cli("--status")).strip() == "No apps loaded."


def test_status_table_shows_ahead_and_errors():
    from jobbers.apps.migrations import AppliedMigration, AppMigrationStatus

    st = AppMigrationStatus(app="x", expected=1)
    st.unknown_applied = [AppliedMigration(3, "n", "c", None, "1")]
    bad = AppMigrationStatus(app="y", expected=1, errors=["sql: boom"])
    table = runner.format_status_table([st, bad])
    assert "up_to_date" not in table
    assert "ahead (unknown ids: 3)" in table
    assert "unknown" in table
    assert "y: sql: boom" in table


def test_main_reports_app_errors(monkeypatch, capsys):
    monkeypatch.delenv("JOBBERS_APPS", raising=False)
    monkeypatch.delenv("JOBBERS_CONFIG", raising=False)
    with pytest.raises(SystemExit) as exc_info:
        runner.main(["--status", "--app", "tests.apps.nope:app"])
    assert exc_info.value.code == 1
    assert "Cannot import app module" in capsys.readouterr().err


def test_status_and_dry_run_are_exclusive():
    with pytest.raises(SystemExit):
        runner.build_parser().parse_args(["--status", "--dry-run"])


def test_status_table_shows_an_unreadable_ledger_as_unknown() -> None:
    from jobbers.apps.migrations import AppMigrationStatus

    st = AppMigrationStatus(app="catalog", expected=2)
    st.errors.append("redis: Connection refused")
    table = runner.format_status_table([st]).splitlines()
    assert table[1].split()[:3] == ["catalog", "2", "?"]
    assert table[2] == "  catalog: redis: Connection refused"


@pytest.mark.asyncio
async def test_status_exits_1_when_a_ledger_is_unreadable(app_db, monkeypatch) -> None:
    from jobbers.apps.migrations import SQLLedger

    async def unreadable(self, app):
        raise ConnectionError("ledger unreachable")

    monkeypatch.setattr(SQLLedger, "applied", unreadable)
    out = await _cli("--status", *_app_args(), code=1)
    assert "unknown" in out


@pytest.mark.asyncio
async def test_status_passes_when_the_ledger_is_ahead(app_db) -> None:
    await _cli(*_app_args())
    from sqlalchemy import text as sql_text

    engine = create_async_engine(app_db)
    try:
        async with engine.begin() as conn:
            await conn.execute(
                sql_text(
                    "INSERT INTO jobbers_app_migrations (app, migration_id, name, checksum, applied_at, app_version)"
                    " VALUES ('catalog', 9, 'from a newer release', 'x', CURRENT_TIMESTAMP, '2.0')"
                )
            )
    finally:
        await engine.dispose()
    out = await _cli("--status", *_app_args())  # ahead, as during a rollback: exit 0
    assert "ahead" in out
