import json
import sys
import textwrap
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from jobbers.apps.loader import (
    AppLoadError,
    AppSpec,
    JobbersConfig,
    get_current_runtime,
    load_apps,
    load_config,
    load_task_module,
    select_app_specs,
    sort_by_dependencies,
)
from jobbers.constants import DEFAULT_CANCEL_POLL_INTERVAL, DEFAULT_POLL_INTERVAL
from jobbers.registry import get_task_config, reset_registry
from tests.apps import _sample_apps

M = "tests.apps._sample_apps"


@pytest.fixture(autouse=True)
def _clean():
    reset_registry()
    _sample_apps.events.clear()
    yield
    reset_registry()
    sys.modules.pop("_user_tasks", None)


# ── Precedence ────────────────────────────────────────────────────────────────


def test_cli_beats_env_and_config() -> None:
    config = JobbersConfig(apps=[AppSpec(name="fromfile")])
    specs = select_app_specs(["a", "pkg.mod:app"], config, {"JOBBERS_APPS": "b"})
    assert specs == [AppSpec(name="a"), AppSpec(ref="pkg.mod:app")]


def test_env_beats_config() -> None:
    config = JobbersConfig(apps=[AppSpec(name="fromfile")])
    assert select_app_specs(None, config, {"JOBBERS_APPS": " b, ,c "}) == [AppSpec("b"), AppSpec("c")]


def test_config_used_when_nothing_else() -> None:
    config = JobbersConfig(apps=[AppSpec(name="fromfile")])
    assert select_app_specs([], config, {}) == [AppSpec("fromfile")]


def test_config_name_ref_mapping_applies_to_cli_names() -> None:
    config = JobbersConfig.from_dict({"apps": [{"name": "csv", "ref": "x.y:app"}]})
    assert select_app_specs(["csv"], config, {}) == [AppSpec("csv", "x.y:app")]


def test_load_config_file_json_and_yaml(tmp_path) -> None:
    j = tmp_path / "jobbers.json"
    j.write_text(json.dumps({"apps": ["email", {"name": "csv", "ref": "a.b:app"}], "app_settings": {}}))
    cfg = load_config(environ={"JOBBERS_CONFIG": str(j)})
    assert cfg.apps == [AppSpec(name="email"), AppSpec(name="csv", ref="a.b:app")]
    assert cfg.path == str(j)

    y = tmp_path / "jobbers.yaml"
    y.write_text("apps:\n  - email\napp_settings:\n  email:\n    smtp_host: h\n")
    cfg = load_config(str(y))
    assert cfg.app_settings == {"email": {"smtp_host": "h"}}


def test_load_config_absent_is_empty() -> None:
    assert load_config(environ={}).apps == []


def test_load_config_missing_file(tmp_path) -> None:
    with pytest.raises(AppLoadError, match="Cannot read"):
        load_config(str(tmp_path / "nope.json"))


@pytest.mark.parametrize(
    ("data", "match"),
    [
        ([], "mapping at the top level"),
        ({"apps": "email"}, "must be a list"),
        ({"apps": [{"x": 1}]}, "Invalid entry"),
        ({"app_settings": {"email": 3}}, "app_settings"),
    ],
)
def test_bad_config_shapes(data, match) -> None:
    with pytest.raises(AppLoadError, match=match):
        JobbersConfig.from_dict(data)


# ── Resolution and checks ─────────────────────────────────────────────────────


def test_load_by_module_ref_installs_in_dependency_order() -> None:
    rt = load_apps("worker", [f"{M}:dependent", f"{M}:base"], config=JobbersConfig(), environ={})
    assert [a.name for a in rt.apps] == ["base", "dependent"]
    assert get_task_config("base.ping", 1) is not None
    assert get_task_config("dependent.pong", 1) is not None
    assert rt.get("base").ref == f"{M}:base"
    assert get_current_runtime() is rt


def test_load_by_entry_point_name() -> None:
    eps = [SimpleNamespace(name="base", value=f"{M}:base")]

    def fake_entry_points(group, name=None):
        return [e for e in eps if name is None or e.name == name]

    with patch("jobbers.apps.loader.importlib.metadata.entry_points", fake_entry_points):
        rt = load_apps("manager", ["base"], config=JobbersConfig(), environ={})
        assert rt.get("base").ref == f"{M}:base"
        with pytest.raises(AppLoadError, match=r"Unknown app 'nope'.*available: base"):
            load_apps("manager", ["nope"], config=JobbersConfig(), environ={})


@pytest.mark.parametrize(
    ("apps", "match"),
    [
        (["tests.apps.no_such_module:app"], "Cannot import app module"),
        ([f"{M}:missing"], "has no attribute"),
        ([f"{M}:not_an_app"], "not a JobbersApp"),
        (["badref:"], "Invalid app ref"),
        (["Bad-Name"], "Invalid app name"),
        ([f"{M}:future"], r"requires jobbers>=99, but jobbers .* is installed"),
        ([f"{M}:dependent"], r"requires app 'base'>=1.0, which is not loaded"),
        ([f"{M}:base", f"{M}:needs_new_base"], r"requires app 'base'>=2, but 'base' 1.2.0 is loaded"),
        ([f"{M}:cyc_a", f"{M}:cyc_b"], r"dependency cycle: cyc_a -> cyc_b -> cyc_a"),
        ([f"{M}:base", f"{M}:base_impostor"], "provided by both"),
    ],
)
def test_clear_startup_errors(apps, match) -> None:
    with pytest.raises(AppLoadError, match=match):
        load_apps("worker", apps, config=JobbersConfig(), environ={})


def test_configured_name_must_match_app_name() -> None:
    config = JobbersConfig.from_dict({"apps": [{"name": "other", "ref": f"{M}:base"}]})
    with pytest.raises(AppLoadError, match="is named 'base', but was configured as 'other'"):
        load_apps("worker", None, config=config, environ={})


def test_same_ref_twice_is_harmless() -> None:
    rt = load_apps("worker", [f"{M}:base", f"{M}:base"], config=JobbersConfig(), environ={})
    assert [a.name for a in rt.apps] == ["base"]


def test_unknown_process_rejected() -> None:
    with pytest.raises(ValueError, match="Unknown process"):
        load_apps("bogus", [], config=JobbersConfig(), environ={})


def test_sort_preserves_input_order_for_independent_apps() -> None:
    from jobbers.apps import JobbersApp

    a, b, c = (JobbersApp(name=n, version="1") for n in "abc")
    assert sort_by_dependencies([c, a, b]) == [c, a, b]


# ── Hooks ─────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_hooks_run_in_dependency_order_and_reverse() -> None:
    rt = load_apps("worker", [f"{M}:dependent", f"{M}:base"], config=JobbersConfig(), environ={})
    await rt.startup()
    await rt.shutdown()
    assert _sample_apps.events == ["base:start", "dependent:start", "dependent:stop", "base:stop"]


@pytest.mark.asyncio
async def test_hooks_filtered_by_process() -> None:
    rt = load_apps("scheduler", [f"{M}:dependent", f"{M}:base"], config=JobbersConfig(), environ={})
    await rt.startup()
    assert _sample_apps.events == ["base:start"]


@pytest.mark.asyncio
async def test_failed_startup_hook_shuts_down_started_apps() -> None:
    rt = load_apps("worker", [f"{M}:base", f"{M}:broken_start"], config=JobbersConfig(), environ={})
    with pytest.raises(AppLoadError, match="Startup hook of app 'broken_start' failed: cannot connect"):
        await rt.startup()
    assert _sample_apps.events == ["base:start", "base:stop"]


@pytest.mark.asyncio
async def test_shutdown_hook_errors_are_logged_not_raised(caplog) -> None:
    from jobbers.apps import JobbersApp
    from jobbers.apps.loader import AppRuntime, LoadedApp

    app = JobbersApp(name="flaky", version="1")

    @app.on_shutdown
    async def boom() -> None:
        raise RuntimeError("nope")

    rt = AppRuntime("worker", [LoadedApp(app, "x:y")], JobbersConfig())
    await rt.startup()
    await rt.shutdown()
    assert "Shutdown hook" in caplog.text


# ── Legacy task module ────────────────────────────────────────────────────────

LEGACY_SRC = textwrap.dedent(
    """
    from jobbers.registry import register_task

    @register_task(name="legacy_task", version=1)
    async def legacy_task():
        return 1
    """
)


def test_load_task_module_by_dotted_name() -> None:
    with patch("importlib.import_module") as mock_import:
        load_task_module("some.module.path")
    mock_import.assert_called_once_with("some.module.path")


def test_load_task_module_by_file_path(tmp_path) -> None:
    path = tmp_path / "tasks.py"
    path.write_text("LOADED = True\n")
    load_task_module(str(path))
    assert sys.modules["_user_tasks"].LOADED is True


def test_load_task_module_invalid_path_raises() -> None:
    with pytest.raises((ImportError, FileNotFoundError)):
        load_task_module("/nonexistent/path/tasks.py")


def _run_worker(argv: list[str]) -> None:
    from jobbers.runners import worker_proc

    def fake_asyncio_run(coro, debug=False):
        coro.close()

    with (
        patch("sys.argv", argv),
        patch("jobbers.runners.worker_proc.enable_otel"),
        patch("jobbers.runners.worker_proc.shutdown_otel"),
        patch("jobbers.runners.worker_proc.asyncio.run", side_effect=fake_asyncio_run),
        patch.dict("os.environ", {}, clear=False) as env,
    ):
        env.pop("JOBBERS_APPS", None)
        env.pop("JOBBERS_CONFIG", None)
        worker_proc.run()


def test_worker_legacy_positional_module_still_works(tmp_path) -> None:
    """`jobbers_worker my_tasks` keeps working with no apps configured."""
    path = tmp_path / "my_tasks.py"
    path.write_text(LEGACY_SRC)
    _run_worker(["jobbers_worker", str(path)])
    assert get_task_config("legacy_task", 1) is not None
    rt = get_current_runtime()
    assert rt is not None
    assert rt.apps == []
    assert rt.process == "worker"


def test_worker_legacy_module_and_apps_together(tmp_path) -> None:
    path = tmp_path / "my_tasks.py"
    path.write_text(LEGACY_SRC)
    _run_worker(["jobbers_worker", str(path), "--app", f"{M}:base"])
    assert get_task_config("legacy_task", 1) is not None
    assert get_task_config("base.ping", 1) is not None


def test_worker_runs_without_task_module() -> None:
    _run_worker(["jobbers_worker", "--app", f"{M}:base"])
    assert get_task_config("base.ping", 1) is not None


def _fake_init_state_manager(sm):
    async def init():
        _sample_apps.events.append("init_state_manager")
        return sm

    return init


@pytest.mark.asyncio
async def test_worker_main_with_apps_wraps_main_in_hooks() -> None:
    """The state manager is up before startup hooks run, and is handed to main()."""
    from jobbers.runners import worker_proc

    sm = object()
    rt = load_apps("worker", [f"{M}:base"], config=JobbersConfig(), environ={})
    with (
        patch("jobbers.runners.worker_proc.db.init_state_manager", side_effect=_fake_init_state_manager(sm)),
        patch("jobbers.runners.worker_proc.main", side_effect=RuntimeError("boom")) as mock_main,
        pytest.raises(RuntimeError, match="boom"),
    ):
        await worker_proc.main_with_apps(rt)
    mock_main.assert_awaited_once_with(DEFAULT_POLL_INTERVAL, DEFAULT_CANCEL_POLL_INTERVAL, sm)
    assert _sample_apps.events == ["init_state_manager", "base:start", "base:stop"]


@pytest.mark.asyncio
async def test_scheduler_main_with_apps_wraps_main_in_hooks() -> None:
    import datetime as dt

    from jobbers.runners import scheduler_proc

    sm = object()
    rt = load_apps("scheduler", [f"{M}:base"], config=JobbersConfig(), environ={})
    with (
        patch(
            "jobbers.runners.scheduler_proc.db.init_state_manager", side_effect=_fake_init_state_manager(sm)
        ),
        patch("jobbers.runners.scheduler_proc.main") as mock_main,
    ):
        await scheduler_proc.main_with_apps(rt, 1.0, dt.timedelta(minutes=1), "default", 1)
    mock_main.assert_awaited_once_with(1.0, dt.timedelta(minutes=1), "default", 1, sm)
    assert _sample_apps.events == ["init_state_manager", "base:start", "base:stop"]


@pytest.mark.parametrize(
    ("filename", "content"),
    [("bad.json", '{"apps": ["email",]}'), ("bad.yaml", "apps: [email\n  oops: : :")],
)
def test_malformed_config_file_is_a_clear_error(tmp_path, filename, content) -> None:
    path = tmp_path / filename
    path.write_text(content)
    with pytest.raises(AppLoadError, match=f"Cannot parse Jobbers config file .*{filename}"):
        load_config(str(path))


def test_yaml_config_without_pyyaml_is_a_clear_error(tmp_path) -> None:
    path = tmp_path / "c.yaml"
    path.write_text("apps: []\n")
    with (
        patch.dict(sys.modules, {"yaml": None}),
        pytest.raises(AppLoadError, match="Cannot read Jobbers config file .*PyYAML"),
    ):
        load_config(str(path))


def test_migrate_reports_malformed_config_without_traceback(tmp_path, monkeypatch, capsys) -> None:
    from jobbers.migrations import runner

    path = tmp_path / "bad.json"
    path.write_text("{")
    monkeypatch.setenv("JOBBERS_CONFIG", str(path))
    monkeypatch.delenv("JOBBERS_APPS", raising=False)
    with pytest.raises(SystemExit) as exc_info:
        runner.main(["--status"])
    assert exc_info.value.code == 1
    assert "jobbers_migrate: Cannot parse Jobbers config file" in capsys.readouterr().err


# ── fail closed at load ───────────────────────────────────────────────────────


def test_worker_with_nothing_to_run_refuses_to_start() -> None:
    with pytest.raises(AppLoadError, match="No tasks to run"):
        load_apps("worker", [], config=JobbersConfig(), environ={})


def test_worker_cli_with_nothing_to_run_refuses_to_start() -> None:
    with pytest.raises(AppLoadError, match="No tasks to run"):
        _run_worker(["jobbers_worker"])


@pytest.mark.parametrize("process", ["manager", "scheduler", "cleaner", "migrate"])
def test_processes_that_run_no_tasks_start_with_no_apps(process: str) -> None:
    assert load_apps(process, [], config=JobbersConfig(), environ={}).apps == []


def test_unset_migration_engine_refuses_to_load() -> None:
    with pytest.raises(AppLoadError, match="migration_engine='database_url' is unset"):
        load_apps("scheduler", [f"{M}:own_db"], config=JobbersConfig(), environ={})


def test_set_migration_engine_loads() -> None:
    rt = load_apps(
        "scheduler",
        [f"{M}:own_db"],
        config=JobbersConfig(),
        environ={"JOBBERS_APP_OWN_DB__DATABASE_URL": "sqlite+aiosqlite:///x.db"},
    )
    assert rt.apps[0].migration_engine_url() == "sqlite+aiosqlite:///x.db"
