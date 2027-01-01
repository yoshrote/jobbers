import json

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import Column, Integer, MetaData, Table
from sqlalchemy.ext.asyncio import create_async_engine

from jobbers.apps import AppSettings, JobbersApp, SecretStr, setting
from jobbers.apps.loader import AppRuntime, JobbersConfig, LoadedApp, set_current_runtime
from jobbers.apps.migrations import AppMigrator, SQLMigration, create_table
from jobbers.apps.routes import get_app_migrator
from jobbers.registry import reset_registry
from jobbers.task_routes import app as api

meta = MetaData()
t1 = Table("t1", meta, Column("id", Integer, primary_key=True))
t2 = Table("t2", meta, Column("id", Integer, primary_key=True))
M1 = SQLMigration(1, "create t1", up=create_table(t1))
M2 = SQLMigration(2, "create t2", up=create_table(t2))


class MailSettings(AppSettings):
    """Settings with a secret, a restart-required field and a deploy-only field."""

    smtp_host: str
    password: SecretStr | None = None
    batch: int = setting(10, restart_required=True)


@pytest.fixture(autouse=True)
def _clean():
    reset_registry()
    yield
    reset_registry()
    api.dependency_overrides.clear()


@pytest_asyncio.fixture
async def migrator(tmp_path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'db.sqlite'}")
    async with AppMigrator(sql_engine=engine) as m:
        api.dependency_overrides[get_app_migrator] = lambda: m
        yield m
    await engine.dispose()


def _install(*apps: JobbersApp) -> None:
    for a in apps:
        a.install()
    set_current_runtime(
        AppRuntime("manager", [LoadedApp(a, f"pkg.{a.name}:app") for a in apps], JobbersConfig())
    )


def _mail_app(*migrations) -> JobbersApp:
    app = JobbersApp(
        name="mail",
        version="1.2.0",
        requires_jobbers=">=0.0.1",
        settings=MailSettings,
        migrations=list(migrations),
        description="Send mail",
    )

    @app.task(name="send", version=1)
    async def send() -> None:  # pragma: no cover
        pass

    app.configure_settings({"smtp_host": "smtp.example.com"}, {"JOBBERS_APP_MAIL__PASSWORD": "hunter2"})
    return app


async def _get(path: str):
    async with AsyncClient(transport=ASGITransport(app=api), base_url="http://test") as client:
        return await client.get(path)


@pytest.mark.asyncio
async def test_no_apps_loaded(migrator) -> None:
    resp = await _get("/apps")
    assert resp.status_code == 200
    assert resp.json() == []


@pytest.mark.asyncio
async def test_list_up_to_date(migrator) -> None:
    app = _mail_app(M1)
    await migrator.apply(app)
    _install(app)
    resp = await _get("/apps")
    assert resp.status_code == 200
    assert resp.json() == [
        {
            "name": "mail",
            "version": "1.2.0",
            "ref": "pkg.mail:app",
            "description": "Send mail",
            "tasks": [{"name": "mail.send", "version": 1}],
            "routers": [],
            "schema_version_expected": 1,
            "schema_version_applied": 1,
            "migration_status": "up_to_date",
            "has_settings": True,
            "settings_editable": False,
        }
    ]


@pytest.mark.asyncio
async def test_list_pending(migrator) -> None:
    await migrator.apply(_mail_app(M1))
    _install(_mail_app(M1, M2))
    body = (await _get("/apps")).json()[0]
    assert body["migration_status"] == "pending"
    assert (body["schema_version_expected"], body["schema_version_applied"]) == (2, 1)


@pytest.mark.asyncio
async def test_list_ahead(migrator) -> None:
    await migrator.apply(_mail_app(M1, M2))
    _install(_mail_app(M1))
    body = (await _get("/apps")).json()[0]
    assert body["migration_status"] == "ahead"
    assert (body["schema_version_expected"], body["schema_version_applied"]) == (1, 2)


@pytest.mark.asyncio
async def test_list_unknown_when_ledger_unreadable() -> None:
    no_store = AppMigrator()
    api.dependency_overrides[get_app_migrator] = lambda: no_store
    _install(_mail_app(M1))
    body = (await _get("/apps")).json()[0]
    assert body["migration_status"] == "unknown"
    assert body["schema_version_applied"] is None


@pytest.mark.asyncio
async def test_app_without_migrations_or_settings(migrator) -> None:
    _install(JobbersApp(name="bare", version="0.1"))
    body = (await _get("/apps/bare")).json()
    assert body["migration_status"] == "up_to_date"
    assert body["schema_version_applied"] == 0
    assert body["has_settings"] is False
    assert body["settings"] is None
    assert body["settings_schema"] is None
    assert body["requires_jobbers"] == ""


@pytest.mark.asyncio
async def test_detail_migrations_and_settings(migrator) -> None:
    await migrator.apply(_mail_app(M1))
    _install(_mail_app(M1, M2))
    resp = await _get("/apps/mail")
    assert resp.status_code == 200
    body = resp.json()
    assert body["requires_jobbers"] == ">=0.0.1"
    assert body["requires_apps"] == {}
    assert body["migrate_command"] == "jobbers_migrate --app mail"
    m1, m2 = body["migrations"]
    assert (m1["id"], m1["state"], m1["target"], m1["checksum_mismatch"]) == (1, "applied", "sql", False)
    assert m1["applied_at"] is not None
    assert (m2["id"], m2["state"], m2["applied_at"]) == (2, "pending", None)
    assert body["unknown_migrations"] == []
    assert body["migration_errors"] == []

    props = body["settings_schema"]["properties"]
    assert props["password"]["deploy_only"] is True
    assert props["batch"]["restart_required"] is True
    s = body["settings"]
    assert s["smtp_host"] == {
        "value": "smtp.example.com",
        "source": "config",
        "env_var": "JOBBERS_APP_MAIL__SMTP_HOST",
        "is_set": True,
        "deploy_only": False,
        "restart_required": False,
        "secret": False,
    }
    assert s["batch"]["source"] == "default"
    assert s["password"]["source"] == "env"


@pytest.mark.asyncio
async def test_detail_unknown_migrations_when_ahead(migrator) -> None:
    await migrator.apply(_mail_app(M1, M2))
    _install(_mail_app(M1))
    body = (await _get("/apps/mail")).json()
    assert [u["id"] for u in body["unknown_migrations"]] == [2]
    assert body["unknown_migrations"][0]["app_version"] == "1.2.0"


@pytest.mark.asyncio
async def test_detail_unknown_status_lists_errors() -> None:
    no_store = AppMigrator()
    api.dependency_overrides[get_app_migrator] = lambda: no_store
    _install(_mail_app(M1))
    body = (await _get("/apps/mail")).json()
    assert body["migration_status"] == "unknown"
    assert body["migrations"][0]["state"] == "unknown"
    assert body["migration_errors"]


@pytest.mark.asyncio
async def test_secrets_redacted_everywhere(migrator) -> None:
    _install(_mail_app(M1))
    for path in ("/apps", "/apps/mail"):
        resp = await _get(path)
        assert "hunter2" not in resp.text
    body = (await _get("/apps/mail")).json()
    assert body["settings"]["password"]["value"] == "**********"
    assert body["settings"]["password"]["secret"] is True
    assert "hunter2" not in json.dumps(body["settings_schema"])


@pytest.mark.asyncio
async def test_unknown_app_404(migrator) -> None:
    _install(_mail_app())
    resp = await _get("/apps/nope")
    assert resp.status_code == 404
    assert "not loaded" in resp.json()["detail"]


def test_default_migrator_reuses_process_stores(monkeypatch, tmp_path) -> None:
    from jobbers import db
    from jobbers.apps import routes

    monkeypatch.setattr(routes, "_migrator", None)
    monkeypatch.setattr(db, "_engine", None)
    monkeypatch.setenv("SQL_PATH", f"sqlite+aiosqlite:///{tmp_path / 'x.db'}")
    m = get_app_migrator()
    assert m is get_app_migrator()
    assert m.redis is db.get_client()
    assert str(m.sql_engine.url).endswith("x.db")


@pytest.mark.asyncio
async def test_lifespan_closes_db_when_app_startup_fails() -> None:
    from unittest.mock import AsyncMock, patch

    from jobbers.apps.schema_check import SchemaCheckError
    from jobbers.task_routes import lifespan

    runtime = AppRuntime("manager", [], JobbersConfig())
    runtime.startup = AsyncMock(side_effect=SchemaCheckError(["app 'x': pending"]))
    set_current_runtime(runtime)
    with (
        patch("jobbers.task_routes.db.init_state_manager", new=AsyncMock()),
        patch("jobbers.task_routes.db.close_client", new=AsyncMock()) as close_client,
        patch("jobbers.task_routes.db.close_sqlite_conn", new=AsyncMock()) as close_sql,
        pytest.raises(SchemaCheckError),
    ):
        async with lifespan(api):
            pass  # pragma: no cover
    close_client.assert_awaited_once()
    close_sql.assert_awaited_once()


@pytest.mark.asyncio
async def test_detail_lists_sample_dags(migrator) -> None:
    from jobbers.apps import SampleDag

    dag = 'flowchart TD\n    start((start)) -->|mail| S["mail.send@1"]\n'
    app = JobbersApp(
        name="mail", version="1.0", sample_dags={"just_send": SampleDag("x", dag, "Send one email")}
    )

    @app.task(name="send", version=1)
    async def send() -> None:  # pragma: no cover
        pass

    _install(app)
    body = (await _get("/apps/mail")).json()
    assert body["sample_dags"] == [
        {
            "name": "just_send",
            "description": "Send one email",
            "diagram": dag,
            "queues": [{"name": "mail", "purpose": "", "suggested_config": None}],
        }
    ]
    assert "sample_dags" not in (await _get("/apps")).json()[0]


def _queue_template_app() -> JobbersApp:
    from jobbers.apps import SampleDag, SampleQueue

    dag = (
        'flowchart TD\n    s((s)) -->|mail| A["mail.send@1(then=$bulk)"]\n    A -->|bulk| B["mail.send@1"]\n'
    )
    bulk = SampleQueue("Slow batches", max_concurrent=2)
    app = JobbersApp(
        name="mail", version="1.0", sample_dags={"two": SampleDag("two", dag, queues={"bulk": bulk})}
    )

    @app.task(name="send", version=1)
    async def send(then: str = "") -> None:  # pragma: no cover
        pass

    return app


async def _fill(path: str, queues: dict[str, str]):
    async with AsyncClient(transport=ASGITransport(app=api), base_url="http://test") as client:
        return await client.post(path, json={"queues": queues})


@pytest.mark.asyncio
async def test_detail_describes_a_samples_queues_and_fills_in_its_own_names(migrator) -> None:
    _install(_queue_template_app())
    (sample,) = (await _get("/apps/mail")).json()["sample_dags"]
    assert "then=bulk)" in sample["diagram"]
    mail, bulk = sample["queues"]
    assert mail == {"name": "mail", "purpose": "", "suggested_config": None}
    assert (bulk["name"], bulk["purpose"]) == ("bulk", "Slow batches")
    assert bulk["suggested_config"]["max_concurrent"] == 2


@pytest.mark.asyncio
async def test_fill_sample_dag(migrator) -> None:
    _install(_queue_template_app())
    filled = await _fill("/apps/mail/sample-dags/two/fill", {"bulk": "night"})
    assert filled.status_code == 200
    assert "then=night)" in filled.json()["diagram"]
    assert "-->|night| B" in filled.json()["diagram"]

    bad = await _fill("/apps/mail/sample-dags/two/fill", {"nope": "night"})
    assert (bad.status_code, bad.json()["detail"]) == (400, "The diagram has no queue to replace named nope")
    assert (await _fill("/apps/mail/sample-dags/none/fill", {})).status_code == 404
    assert (await _fill("/apps/other/sample-dags/two/fill", {})).status_code == 404
