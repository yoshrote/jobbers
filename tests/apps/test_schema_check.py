import logging

import pytest
import pytest_asyncio
from sqlalchemy import Column, Integer, MetaData, Table
from sqlalchemy.ext.asyncio import create_async_engine

from jobbers.apps import AppError, JobbersApp
from jobbers.apps.loader import AppRuntime, JobbersConfig, LoadedApp, load_apps
from jobbers.apps.migrations import AppMigrator, SQLMigration, create_table
from jobbers.apps.schema_check import (
    SchemaCheckError,
    SchemaCheckMode,
    check_app_schemas,
    resolve_schema_check_mode,
)
from jobbers.registry import reset_registry

meta = MetaData()
t1 = Table("t1", meta, Column("id", Integer, primary_key=True))
t2 = Table("t2", meta, Column("id", Integer, primary_key=True))
M1 = SQLMigration(1, "create t1", up=create_table(t1))
M2 = SQLMigration(2, "create t2", up=create_table(t2))


@pytest.fixture(autouse=True)
def _clean():
    reset_registry()
    yield
    reset_registry()


@pytest_asyncio.fixture
async def migrator(tmp_path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'db.sqlite'}")
    async with AppMigrator(sql_engine=engine) as m:
        yield m
    await engine.dispose()


def _app(*migrations, version="1.0") -> JobbersApp:
    return JobbersApp(name="shop", version=version, migrations=list(migrations))


async def _state(migrator: AppMigrator, state: str) -> JobbersApp:
    """Apply migrations so that the app returned is behind / ahead / up_to_date relative to the ledger."""
    if state == "behind":
        await migrator.apply(_app(M1))
        return _app(M1, M2)
    if state == "ahead":
        await migrator.apply(_app(M1, M2))
        return _app(M1)
    await migrator.apply(_app(M1, M2))
    return _app(M1, M2)


# ── Mode resolution ───────────────────────────────────────────────────────────


def test_default_mode_is_strict() -> None:
    assert resolve_schema_check_mode(None, {}) == SchemaCheckMode.STRICT


def test_env_beats_config() -> None:
    assert resolve_schema_check_mode("warn", {}) == SchemaCheckMode.WARN
    assert resolve_schema_check_mode("warn", {"JOBBERS_SCHEMA_CHECK": "OFF"}) == SchemaCheckMode.OFF


def test_invalid_mode() -> None:
    with pytest.raises(AppError, match="Invalid schema_check 'lax'"):
        resolve_schema_check_mode("lax", {})


def test_loader_reads_mode_from_config_and_env() -> None:
    rt = load_apps("scheduler", [], config=JobbersConfig.from_dict({"schema_check": "warn"}), environ={})
    assert rt.schema_check == SchemaCheckMode.WARN
    rt = load_apps(
        "scheduler",
        [],
        config=JobbersConfig.from_dict({"schema_check": "warn"}),
        environ={"JOBBERS_SCHEMA_CHECK": "off"},
    )
    assert rt.schema_check == SchemaCheckMode.OFF


# ── behind / ahead / up-to-date × strict / warn / off ─────────────────────────


@pytest.mark.asyncio
async def test_behind_strict_refuses_with_actionable_message(migrator) -> None:
    app = await _state(migrator, "behind")
    with pytest.raises(SchemaCheckError) as exc_info:
        await check_app_schemas([app], migrator, SchemaCheckMode.STRICT)
    msg = str(exc_info.value)
    assert "app 'shop'" in msg
    assert "expects schema version 2" in msg
    assert "migration(s) 2 are not applied" in msg
    assert "jobbers_migrate --app shop" in msg


@pytest.mark.asyncio
async def test_behind_warn_logs_and_continues(migrator, caplog) -> None:
    app = await _state(migrator, "behind")
    with caplog.at_level(logging.WARNING):
        statuses = await check_app_schemas([app], migrator, SchemaCheckMode.WARN)
    assert statuses[0].pending_ids == [2]
    assert "jobbers_migrate --app shop" in caplog.text


@pytest.mark.asyncio
async def test_behind_off_skips(migrator, caplog) -> None:
    app = await _state(migrator, "behind")
    caplog.clear()
    assert await check_app_schemas([app], migrator, SchemaCheckMode.OFF) == []
    assert caplog.text == ""


@pytest.mark.parametrize("mode", [SchemaCheckMode.STRICT, SchemaCheckMode.WARN])
@pytest.mark.asyncio
async def test_ahead_warns_but_never_fails(migrator, caplog, mode) -> None:
    app = await _state(migrator, "ahead")
    with caplog.at_level(logging.WARNING):
        statuses = await check_app_schemas([app], migrator, mode)
    assert statuses[0].ahead_ids == [2]
    assert "ahead of the code" in caplog.text


@pytest.mark.asyncio
async def test_ahead_off_skips(migrator, caplog) -> None:
    app = await _state(migrator, "ahead")
    caplog.clear()
    assert await check_app_schemas([app], migrator, SchemaCheckMode.OFF) == []
    assert "ahead of the code" not in caplog.text


@pytest.mark.parametrize("mode", list(SchemaCheckMode))
@pytest.mark.asyncio
async def test_up_to_date_passes_quietly(migrator, caplog, mode) -> None:
    app = await _state(migrator, "up_to_date")
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        await check_app_schemas([app], migrator, mode)
    assert caplog.text == ""


@pytest.mark.asyncio
async def test_unreadable_ledger_fails_strict_warns_otherwise(caplog) -> None:
    app = _app(M1)
    async with AppMigrator() as no_store:
        with pytest.raises(SchemaCheckError, match="cannot read its migration ledger"):
            await check_app_schemas([app], no_store, SchemaCheckMode.STRICT)
        await check_app_schemas([app], no_store, SchemaCheckMode.WARN)
    assert "cannot read its migration ledger" in caplog.text


@pytest.mark.asyncio
async def test_apps_without_migrations_are_not_checked() -> None:
    async with AppMigrator() as no_store:
        assert await check_app_schemas([_app()], no_store, SchemaCheckMode.STRICT) == []


@pytest.mark.asyncio
async def test_strict_lists_every_failing_app(migrator) -> None:
    await migrator.apply(_app(M1))
    other = JobbersApp(name="other", version="1", migrations=[M1])
    with pytest.raises(SchemaCheckError) as exc_info:
        await check_app_schemas([_app(M1, M2), other], migrator, SchemaCheckMode.STRICT)
    assert len(exc_info.value.problems) == 2
    assert "jobbers_migrate --app other" in str(exc_info.value)


# ── Runtime integration ───────────────────────────────────────────────────────


def _runtime(app: JobbersApp, process: str = "worker", mode=SchemaCheckMode.STRICT) -> AppRuntime:
    return AppRuntime(process, [LoadedApp(app, "x:app")], JobbersConfig(), schema_check=mode)


@pytest.mark.asyncio
async def test_startup_refuses_before_running_hooks(migrator) -> None:
    app = await _state(migrator, "behind")
    ran = []

    @app.on_startup
    async def hook() -> None:  # pragma: no cover
        ran.append(True)

    with pytest.raises(SchemaCheckError):
        await _runtime(app).startup(migrator=migrator)
    assert ran == []


@pytest.mark.asyncio
async def test_startup_proceeds_when_up_to_date(migrator) -> None:
    app = await _state(migrator, "up_to_date")
    ran = []

    @app.on_startup
    async def hook() -> None:
        ran.append(True)

    await _runtime(app).startup(migrator=migrator)
    assert ran == [True]


@pytest.mark.asyncio
async def test_migrate_process_and_off_mode_skip_the_check() -> None:
    app = _app(M1)
    async with AppMigrator() as no_store:
        assert await _runtime(app, process="migrate").check_schema(no_store) == []
        assert await _runtime(app, mode=SchemaCheckMode.OFF).check_schema(no_store) == []


@pytest.mark.asyncio
async def test_check_uses_environment_stores_by_default(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("SQL_PATH", f"sqlite+aiosqlite:///{tmp_path / 'env.db'}")
    with pytest.raises(SchemaCheckError, match="migration\\(s\\) 1 are not applied"):
        await _runtime(_app(M1)).check_schema()
