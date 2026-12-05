import io
from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy import inspect
from sqlalchemy.ext.asyncio import create_async_engine

from jobbers.migrations import runner
from jobbers.registry import clear_registry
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
    seen_url = None

    async def fake_ensure(redis_url):
        nonlocal seen_url
        seen_url = redis_url

    monkeypatch.setattr(runner, "ensure_redis_json_routing_indexes", fake_ensure)

    await runner.run_cli()

    assert seen_url == "redis://localhost:6379"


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
    clear_registry()
    _migrate_apps.order.clear()
    _migrate_apps.hook_events.clear()
    yield url
    clear_registry()


async def _tables(url: str) -> set[str]:
    engine = create_async_engine(url)
    try:
        async with engine.connect() as conn:
            return set(await conn.run_sync(lambda c: inspect(c).get_table_names()))
    finally:
        await engine.dispose()


async def _cli(*argv: str) -> str:
    out = io.StringIO()
    assert await runner.run_cli(runner.build_parser().parse_args(list(argv)), out=out) == 0
    return out.getvalue()


def _app_args() -> list[str]:
    return [arg for ref in APPS for arg in ("--app", ref)]


@pytest.mark.asyncio
async def test_status_table_before_and_after_apply(app_db):
    before = await _cli("--status", *_app_args())
    assert before.splitlines() == [
        "APP        EXPECTED  APPLIED  PENDING  STATUS",
        "catalog    2         0        1,2      pending",
        "inventory  1         0        1        pending",
    ]
    assert await _tables(app_db) == set()  # --status changes nothing

    applied = await _cli(*_app_args())
    assert applied.splitlines() == [
        "catalog: applied 1 (create widgets) [sql]",
        "catalog: applied 2 (routing defaults) [routing]",
        "inventory: applied 1 (seed widgets) [sql]",
    ]
    assert _migrate_apps.order == ["catalog", "inventory"]  # dependency order

    after = await _cli("--status", *_app_args())
    assert after.splitlines()[1:] == [
        "catalog    2         2        -        up_to_date",
        "inventory  1         1        -        up_to_date",
    ]
    again = await _cli(*_app_args())
    assert again.splitlines() == [
        "catalog: up to date (schema version 2)",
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
        "catalog: would apply 2 (routing defaults) [routing]",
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
