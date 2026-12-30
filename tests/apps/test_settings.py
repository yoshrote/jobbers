import json
from typing import Annotated, Literal

import pytest
from pydantic import BaseModel

from jobbers.apps import (
    AppSettings,
    AppSettingsError,
    AppSettingsNotConfiguredError,
    JobbersApp,
    SecretStr,
    setting,
)
from jobbers.apps.loader import JobbersConfig, load_apps
from jobbers.apps.settings import build_settings, env_var_name, field_flags, settings_json_schema
from jobbers.registry import get_task_config, reset_registry
from jobbers.utils.di import DependencyResolver, Depends, dependency_overrides


class Endpoint(BaseModel):
    """A nested settings model."""

    host: str
    port: int


class EmailSettings(AppSettings):
    """Settings exercising every field kind."""

    smtp_host: str
    smtp_port: int = 587
    username: str | None = None
    password: SecretStr | None = None
    security: Literal["starttls", "tls", "none"] = "starttls"
    default_from: str
    timeout_seconds: float = 30.0
    use_pool: bool = False
    tags: list[str] = []
    headers: dict[str, str] = {}
    fallback: Endpoint | None = None
    database_url: str = setting("sqlite://", restart_required=True)
    api_key: str = setting("", deploy_only=True)


@pytest.fixture(autouse=True)
def _clean():
    reset_registry()
    yield
    reset_registry()


def test_env_var_name() -> None:
    assert env_var_name("email", "smtp_host") == "JOBBERS_APP_EMAIL__SMTP_HOST"


def test_layering_defaults_config_env_with_sources() -> None:
    resolved = build_settings(
        "email",
        EmailSettings,
        {"smtp_host": "config.example.com", "default_from": "a@example.com", "smtp_port": 25},
        {"JOBBERS_APP_EMAIL__SMTP_PORT": "2525", "JOBBERS_APP_EMAIL__USE_POOL": "true"},
    )
    v = resolved.values
    assert v.smtp_host == "config.example.com"
    assert v.smtp_port == 2525
    assert v.use_pool is True
    assert v.timeout_seconds == 30.0
    assert resolved.sources["smtp_host"] == "config"
    assert resolved.sources["smtp_port"] == "env"
    assert resolved.sources["timeout_seconds"] == "default"


def test_env_json_for_list_dict_and_model_fields() -> None:
    env = {
        "JOBBERS_APP_EMAIL__SMTP_HOST": "h",
        "JOBBERS_APP_EMAIL__DEFAULT_FROM": "f",
        "JOBBERS_APP_EMAIL__TAGS": json.dumps(["a", "b"]),
        "JOBBERS_APP_EMAIL__HEADERS": json.dumps({"X-A": "1"}),
        "JOBBERS_APP_EMAIL__FALLBACK": json.dumps({"host": "backup", "port": 26}),
        "JOBBERS_APP_EMAIL__SECURITY": "tls",
    }
    v = build_settings("email", EmailSettings, {}, env).values
    assert v.tags == ["a", "b"]
    assert v.headers == {"X-A": "1"}
    assert v.fallback == Endpoint(host="backup", port=26)
    assert v.security == "tls"


def test_failure_lists_every_problem_with_env_var_names() -> None:
    env = {"JOBBERS_APP_EMAIL__SMTP_PORT": "not-a-number", "JOBBERS_APP_EMAIL__TAGS": "[not json"}
    with pytest.raises(AppSettingsError) as exc_info:
        build_settings("email", EmailSettings, {"bogus": 1}, env)
    msg = str(exc_info.value)
    assert "smtp_host: required (set JOBBERS_APP_EMAIL__SMTP_HOST or app_settings.email.smtp_host)" in msg
    assert "default_from: required (set JOBBERS_APP_EMAIL__DEFAULT_FROM" in msg
    assert "smtp_port:" in msg
    assert "JOBBERS_APP_EMAIL__SMTP_PORT" in msg
    assert "tags: JOBBERS_APP_EMAIL__TAGS must be JSON" in msg
    assert "bogus: unknown setting (from config file)" in msg
    assert len(exc_info.value.problems) == 5


def test_field_flags_and_schema() -> None:
    assert field_flags(EmailSettings, "password") == {
        "deploy_only": True,
        "restart_required": False,
        "secret": True,
    }
    assert field_flags(EmailSettings, "database_url")["restart_required"] is True
    assert field_flags(EmailSettings, "api_key")["deploy_only"] is True
    assert field_flags(EmailSettings, "smtp_port") == {
        "deploy_only": False,
        "restart_required": False,
        "secret": False,
    }
    schema = settings_json_schema(EmailSettings)
    props = schema["properties"]
    assert props["password"]["deploy_only"] is True
    assert props["password"]["secret"] is True
    assert props["database_url"]["restart_required"] is True
    assert props["security"]["enum"] == ["starttls", "tls", "none"]
    assert set(schema["required"]) == {"smtp_host", "default_from"}


def test_secrets_redacted_in_every_serialised_form() -> None:
    resolved = build_settings(
        "email",
        EmailSettings,
        {"smtp_host": "h", "default_from": "f"},
        {"JOBBERS_APP_EMAIL__PASSWORD": "hunter2"},
    )
    assert resolved.values.password.get_secret_value() == "hunter2"
    assert "hunter2" not in repr(resolved)
    assert "hunter2" not in str(resolved.values)
    assert "hunter2" not in resolved.values.model_dump_json()
    described = resolved.describe()
    assert "hunter2" not in json.dumps(described)
    assert described["password"] == {
        "value": "**********",
        "source": "env",
        "env_var": "JOBBERS_APP_EMAIL__PASSWORD",
        "is_set": True,
        "deploy_only": True,
        "restart_required": False,
        "secret": True,
    }
    assert described["username"]["value"] is None
    assert described["username"]["is_set"] is False
    assert described["smtp_host"]["value"] == "h"


def test_unset_secret_described_as_none() -> None:
    resolved = build_settings("email", EmailSettings, {"smtp_host": "h", "default_from": "f"}, {})
    assert resolved.describe()["password"]["value"] is None


# ── JobbersApp integration ────────────────────────────────────────────────────

app = JobbersApp(name="mailer", version="1.0", settings=EmailSettings)


@app.task(name="send", version=1)
async def send(to: str, *, settings: Annotated[EmailSettings, Depends(app.settings_dependency)]) -> str:
    return f"{to} via {settings.smtp_host}"


async def _call_send(to: str) -> str:
    conf = get_task_config("mailer.send", 1)
    assert conf is not None
    async with DependencyResolver(conf.dependency_graph) as resolver:
        cache = await resolver.resolve_all()
        return await conf.function(to=to, settings=cache[app.settings_dependency])


def test_settings_param_must_be_a_model() -> None:
    from jobbers.apps import AppDefinitionError

    with pytest.raises(AppDefinitionError, match="AppSettings subclass"):
        JobbersApp(name="x", version="1", settings=dict)  # type: ignore[arg-type]


def test_settings_before_configure_raises_helpful_error() -> None:
    fresh = JobbersApp(name="fresh", version="1", settings=EmailSettings)
    with pytest.raises(AppSettingsNotConfiguredError, match="dependency_overrides"):
        _ = fresh.settings
    with pytest.raises(AppSettingsNotConfiguredError, match="no settings model"):
        _ = JobbersApp(name="bare", version="1").settings


def test_settings_dependency_is_stable() -> None:
    assert app.settings_dependency is app.settings_dependency


@pytest.mark.asyncio
async def test_tasks_receive_settings_via_di_and_tests_can_override() -> None:
    app.install()
    fake = EmailSettings(smtp_host="fake.local", default_from="t@example.com")
    with dependency_overrides({app.settings_dependency: lambda: fake}):
        assert await _call_send("bob") == "bob via fake.local"


@pytest.mark.asyncio
async def test_loader_builds_settings_from_config_and_env(monkeypatch) -> None:
    monkeypatch.setenv("JOBBERS_APP_MAILER__DEFAULT_FROM", "env@example.com")
    config = JobbersConfig.from_dict(
        {"app_settings": {"mailer": {"smtp_host": "smtp.example.com"}, "ghost": {"x": 1}}}
    )
    load_apps("worker", ["tests.apps.test_settings:app"], config=config)
    assert app.settings.smtp_host == "smtp.example.com"
    assert app.settings.default_from == "env@example.com"
    assert app.resolved_settings.sources["default_from"] == "env"
    assert await _call_send("amy") == "amy via smtp.example.com"


def test_loader_fails_fast_on_invalid_settings() -> None:
    with pytest.raises(AppSettingsError, match="smtp_host: required"):
        load_apps("worker", ["tests.apps.test_settings:app"], config=JobbersConfig(), environ={})


def test_app_without_settings_ignores_config(caplog) -> None:
    bare = JobbersApp(name="bare", version="1")
    assert bare.configure_settings({"x": 1}) is None
    assert "no settings model" in caplog.text


def test_env_json_for_abstract_collection_fields() -> None:
    from collections.abc import Iterable, Mapping, Sequence
    from collections.abc import Set as AbstractSet

    class Abstract(AppSettings):
        """Settings typed with abstract collections."""

        recipients: Sequence[str] = ()
        limits: Mapping[str, int] = {}
        tags: AbstractSet[str] = frozenset()
        hosts: Iterable[str] | None = None
        label: str = "x"
        blob: bytes = b""

    env = {
        "JOBBERS_APP_A__RECIPIENTS": '["a@x", "b@x"]',
        "JOBBERS_APP_A__LIMITS": '{"q": 3}',
        "JOBBERS_APP_A__TAGS": '["t"]',
        "JOBBERS_APP_A__HOSTS": '["h1"]',
        "JOBBERS_APP_A__LABEL": '["not", "json-decoded"]',
        "JOBBERS_APP_A__BLOB": "raw",
    }
    v = build_settings("a", Abstract, {}, env).values
    assert list(v.recipients) == ["a@x", "b@x"]
    assert dict(v.limits) == {"q": 3}
    assert set(v.tags) == {"t"}
    assert list(v.hosts) == ["h1"]
    assert v.label == '["not", "json-decoded"]'  # str fields are never JSON-decoded
    assert v.blob == b"raw"


# ── the API shows a value only for fields that are neither secret nor deploy-only ──


class _Deploy(AppSettings):
    region: str = "eu"
    relay_token: str = setting("t0k3n", deploy_only=True)
    database_url: str = "postgresql://app:hunter2@db/app"


def test_deploy_only_and_hidden_fields_are_redacted() -> None:
    described = build_settings("x", _Deploy, {}, {}).describe(hidden_fields={"database_url"})
    assert described["region"]["value"] == "eu"
    assert described["relay_token"]["value"] == "**********"
    assert described["database_url"]["value"] == "**********"
    assert "hunter2" not in json.dumps(described)
    assert "t0k3n" not in json.dumps(described)


def test_app_hides_its_migration_engine_url() -> None:
    a = JobbersApp(name="x", version="1.0", settings=_Deploy, migration_engine="database_url")
    a.configure_settings({}, environ={})
    described = a.describe_settings()
    assert described is not None
    assert described["database_url"]["value"] == "**********"
    assert described["region"]["value"] == "eu"
