"""
Resolve, validate and load Jobbers applications at process startup.

Which apps to load is decided once per process, highest priority first:

1. ``--app NAME_OR_REF`` (repeatable) on the runner's command line
2. ``JOBBERS_APPS=email,csv`` in the environment
3. the ``apps:`` list in the ``JOBBERS_CONFIG`` file (JSON or YAML)

An app reference is either an entry-point name in the ``jobbers.apps`` group
(``email``) or an explicit ``module.path:attr`` (``my_pkg.apps:app``). The config
file can also map a name to an explicit ref, which then wins over entry points even
when the name was given on the command line or in ``JOBBERS_APPS``.

The legacy positional task module (``jobbers_worker my_tasks``) is still supported and
is imported in addition to any apps.
"""

from __future__ import annotations

import importlib
import importlib.metadata
import importlib.util
import logging
import os
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from packaging.version import Version

import jobbers
from jobbers.apps.app import APP_NAME_RE, PROCESS_NAMES, AppError, JobbersApp
from jobbers.apps.schema_check import SchemaCheckMode, check_app_schemas, resolve_schema_check_mode

if TYPE_CHECKING:
    import argparse

    from jobbers.apps.migrations import AppMigrationStatus, AppMigrator

logger = logging.getLogger(__name__)

ENTRY_POINT_GROUP = "jobbers.apps"
APPS_ENV_VAR = "JOBBERS_APPS"
CONFIG_ENV_VAR = "JOBBERS_CONFIG"


class AppLoadError(AppError):
    """An app could not be resolved, failed a compatibility check, or failed to start."""


# ── Configuration ─────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class AppSpec:
    """One app to load: a name, an explicit ref, or both."""

    name: str | None = None
    ref: str | None = None

    @property
    def label(self) -> str:
        return self.name or self.ref or "?"


@dataclass
class JobbersConfig:
    """Parsed contents of the ``JOBBERS_CONFIG`` file (all sections optional)."""

    apps: list[AppSpec] = field(default_factory=list)
    app_settings: dict[str, dict[str, Any]] = field(default_factory=dict)
    raw: dict[str, Any] = field(default_factory=dict)
    path: str | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any], path: str | None = None) -> JobbersConfig:
        where = f" in {path}" if path else ""
        if not isinstance(data, Mapping):
            raise AppLoadError(f"Jobbers config{where} must be a mapping at the top level")
        apps: list[AppSpec] = []
        raw_apps = data.get("apps") or []
        if not isinstance(raw_apps, list):
            raise AppLoadError(f"'apps'{where} must be a list")
        for entry in raw_apps:
            if isinstance(entry, str):
                apps.append(parse_app_arg(entry))
            elif isinstance(entry, Mapping) and (entry.get("name") or entry.get("ref")):
                apps.append(AppSpec(name=entry.get("name"), ref=entry.get("ref")))
            else:
                raise AppLoadError(f"Invalid entry in 'apps'{where}: {entry!r}")
        app_settings = data.get("app_settings") or {}
        if not isinstance(app_settings, Mapping) or not all(
            isinstance(v, Mapping) for v in app_settings.values()
        ):
            raise AppLoadError(f"'app_settings'{where} must map app names to mappings")
        return cls(
            apps=apps,
            app_settings={k: dict(v) for k, v in app_settings.items()},
            raw=dict(data),
            path=path,
        )

    @property
    def named_refs(self) -> dict[str, str]:
        """Explicit ``name → ref`` mappings declared in the ``apps`` list."""
        return {a.name: a.ref for a in self.apps if a.name and a.ref}


def load_config(path: str | None = None, environ: Mapping[str, str] | None = None) -> JobbersConfig:
    """Load the Jobbers config from *path*, else ``$JOBBERS_CONFIG``, else an empty config."""
    env = os.environ if environ is None else environ
    path = path or env.get(CONFIG_ENV_VAR) or None
    if not path:
        return JobbersConfig()
    from jobbers.adapters.static.routing_backend import _load_file

    try:
        data = _load_file(path) or {}
    except OSError as exc:
        raise AppLoadError(f"Cannot read Jobbers config file {path!r}: {exc}") from exc
    except ImportError as exc:  # YAML file without PyYAML installed
        raise AppLoadError(f"Cannot read Jobbers config file {path!r}: {exc}") from exc
    except Exception as exc:  # json.JSONDecodeError, yaml.YAMLError, ...
        raise AppLoadError(f"Cannot parse Jobbers config file {path!r}: {exc}") from exc
    return JobbersConfig.from_dict(data, path=path)


def parse_app_arg(value: str) -> AppSpec:
    """Parse one ``--app`` / ``JOBBERS_APPS`` item: ``name`` or ``module:attr``."""
    value = value.strip()
    if ":" in value:
        return AppSpec(ref=value)
    return AppSpec(name=value)


def select_app_specs(
    cli_apps: Sequence[str] | None,
    config: JobbersConfig,
    environ: Mapping[str, str] | None = None,
) -> list[AppSpec]:
    """Apply the ``--app`` > ``JOBBERS_APPS`` > config-file precedence."""
    env = os.environ if environ is None else environ
    if cli_apps:
        specs = [parse_app_arg(a) for a in cli_apps if a.strip()]
    elif env.get(APPS_ENV_VAR, "").strip():
        specs = [parse_app_arg(a) for a in env[APPS_ENV_VAR].split(",") if a.strip()]
    else:
        specs = list(config.apps)
    # A bare name picks up an explicit ref from the config file, if one is declared.
    named = config.named_refs
    return [AppSpec(s.name, named[s.name]) if s.name in named and not s.ref else s for s in specs]


# ── Resolution ────────────────────────────────────────────────────────────────


def _import_ref(ref: str) -> Any:
    module_name, _, attr = ref.partition(":")
    if not module_name or not attr:
        raise AppLoadError(f"Invalid app ref {ref!r}: expected 'module.path:attr'")
    try:
        obj: Any = importlib.import_module(module_name)
    except ImportError as exc:
        raise AppLoadError(f"Cannot import app module {module_name!r} (ref {ref!r}): {exc}") from exc
    for part in attr.split("."):
        try:
            obj = getattr(obj, part)
        except AttributeError as exc:
            raise AppLoadError(f"App ref {ref!r}: {module_name!r} has no attribute {attr!r}") from exc
    return obj


def _entry_point_ref(name: str) -> str:
    eps = importlib.metadata.entry_points(group=ENTRY_POINT_GROUP, name=name)
    for ep in eps:
        return ep.value
    available = sorted(ep.name for ep in importlib.metadata.entry_points(group=ENTRY_POINT_GROUP))
    raise AppLoadError(
        f"Unknown app {name!r}: no {ENTRY_POINT_GROUP!r} entry point with that name "
        f"(available: {', '.join(available) or 'none'}). Use 'module.path:attr' for an unpublished app."
    )


def resolve_app(spec: AppSpec) -> tuple[JobbersApp, str]:
    """Resolve *spec* to a :class:`JobbersApp` and the ref string it came from."""
    if spec.name is not None and not APP_NAME_RE.match(spec.name):
        raise AppLoadError(f"Invalid app name {spec.name!r}: must match [a-z][a-z0-9_]*")
    ref = spec.ref or _entry_point_ref(spec.name or "")
    obj = _import_ref(ref)
    if not isinstance(obj, JobbersApp):
        raise AppLoadError(f"App ref {ref!r} resolved to {type(obj).__name__}, not a JobbersApp")
    if spec.name is not None and obj.name != spec.name:
        raise AppLoadError(f"App ref {ref!r} is named {obj.name!r}, but was configured as {spec.name!r}")
    return obj, ref


def check_jobbers_version(app: JobbersApp, version: str | None = None) -> None:
    current = Version(version or jobbers.__version__)
    if not app.requires_jobbers.contains(current, prereleases=True):
        raise AppLoadError(
            f"App {app.name!r} {app.version} requires jobbers{app.requires_jobbers}, "
            f"but jobbers {current} is installed"
        )


def sort_by_dependencies(apps: Sequence[JobbersApp]) -> list[JobbersApp]:
    """
    Check ``requires_apps`` and return *apps* in dependency order (dependencies first).

    Order among independent apps follows the input order. Raises :class:`AppLoadError`
    for a missing dependency, a version mismatch, or a cycle.
    """
    by_name = {a.name: a for a in apps}
    for app in apps:
        for dep, spec in app.requires_apps.items():
            if dep not in by_name:
                raise AppLoadError(
                    f"App {app.name!r} requires app {dep!r}{spec}, which is not loaded. "
                    f"Add it with --app {dep} or {APPS_ENV_VAR}."
                )
            dep_version = Version(by_name[dep].version)
            if not spec.contains(dep_version, prereleases=True):
                raise AppLoadError(
                    f"App {app.name!r} requires app {dep!r}{spec}, but {dep!r} {dep_version} is loaded"
                )

    ordered: list[JobbersApp] = []
    state: dict[str, int] = {}  # 1 = visiting, 2 = done

    def visit(app: JobbersApp, path: list[str]) -> None:
        mark = state.get(app.name)
        if mark == 2:
            return
        if mark == 1:
            cycle = [*path[path.index(app.name) :], app.name]
            raise AppLoadError(f"App dependency cycle: {' -> '.join(cycle)}")
        state[app.name] = 1
        for dep in app.requires_apps:
            visit(by_name[dep], [*path, app.name])
        state[app.name] = 2
        ordered.append(app)

    for app in apps:
        visit(app, [])
    return ordered


# ── Legacy task module ────────────────────────────────────────────────────────


def load_task_module(arg: str) -> None:
    """Import a legacy task module by dotted name or ``.py`` file path."""
    if os.path.isabs(arg) or arg.endswith(".py"):
        spec = importlib.util.spec_from_file_location("_user_tasks", arg)
        if spec is None or spec.loader is None:
            raise ImportError(f"Cannot load task module from path: {arg}")
        module = importlib.util.module_from_spec(spec)
        sys.modules["_user_tasks"] = module
        spec.loader.exec_module(module)
    else:
        importlib.import_module(arg)


# ── Runtime ───────────────────────────────────────────────────────────────────


@dataclass
class LoadedApp:
    """A resolved, installed app plus where it came from."""

    app: JobbersApp
    ref: str


class AppRuntime:
    """The set of apps loaded into this process, in dependency order."""

    def __init__(
        self,
        process: str,
        loaded: Sequence[LoadedApp],
        config: JobbersConfig,
        schema_check: SchemaCheckMode = SchemaCheckMode.STRICT,
    ) -> None:
        self.process = process
        self.loaded = list(loaded)
        self.config = config
        self.schema_check = schema_check
        self._started: list[JobbersApp] = []

    @property
    def apps(self) -> list[JobbersApp]:
        return [la.app for la in self.loaded]

    def get(self, name: str) -> LoadedApp | None:
        for la in self.loaded:
            if la.app.name == name:
                return la
        return None

    async def check_schema(self, migrator: AppMigrator | None = None) -> list[AppMigrationStatus]:
        """
        Run the startup schema check (skipped for ``jobbers_migrate`` and in ``off`` mode).

        Uses *migrator* if given, else one built from the environment for the duration of
        the check. Raises :class:`~jobbers.apps.schema_check.SchemaCheckError` in ``strict``
        mode when an app's migrations are pending or its ledger is unreadable.
        """
        if self.process == "migrate" or self.schema_check == SchemaCheckMode.OFF:
            return []
        if not any(app.migrations for app in self.apps):
            return []
        if migrator is not None:
            return await check_app_schemas(self.apps, migrator, self.schema_check)
        from jobbers.apps.environment import environment_migrator

        async with environment_migrator() as env_migrator:
            return await check_app_schemas(self.apps, env_migrator, self.schema_check)

    async def startup(self, *, migrator: AppMigrator | None = None) -> None:
        """Check app schemas, then run startup hooks in dependency order; on failure, shut down what started."""
        await self.check_schema(migrator)
        for app in self.apps:
            for hook in app.startup_hooks(self.process):
                try:
                    await hook()
                except Exception as exc:
                    logger.exception("Startup hook %r of app %r failed", hook, app.name)
                    # Only apps whose startup completed are shut down; the failing app's
                    # shutdown hooks would run against state it never finished setting up.
                    await self.shutdown()
                    raise AppLoadError(f"Startup hook of app {app.name!r} failed: {exc}") from exc
            self._started.append(app)

    async def shutdown(self) -> None:
        """Run shutdown hooks of started apps in reverse order; errors are logged, not raised."""
        while self._started:
            app = self._started.pop()
            for hook in app.shutdown_hooks(self.process):
                try:
                    await hook()
                except Exception:
                    logger.exception("Shutdown hook %r of app %r failed", hook, app.name)


#: Processes that run tasks, so starting one with nothing to run is a misconfiguration.
_TASK_RUNNING_PROCESSES = frozenset({"worker"})


def check_deployment(process: str, loaded: Sequence[LoadedApp], task_module: str | None) -> None:
    """
    Refuse a deployment that would start but quietly do the wrong thing.

    The one place load-time checks fail closed, before any process does work:

    - a worker with no apps and no task module would pop real tasks and drop every one
      as an unknown task type, so it refuses to start;
    - an app whose ``migration_engine`` setting is unset would put its migrations and
      their ledger in the Jobbers database, so it refuses to load.
    """
    if process in _TASK_RUNNING_PROCESSES and not loaded and not task_module:
        raise AppLoadError(
            f"No tasks to run: the {process} was given no --app, {APPS_ENV_VAR}, "
            f"{CONFIG_ENV_VAR} apps or task module"
        )
    for la in loaded:
        try:
            la.app.migration_engine_url()
        except AppError as exc:
            raise AppLoadError(str(exc)) from exc


_current_runtime: AppRuntime | None = None


def get_current_runtime() -> AppRuntime | None:
    """Return the runtime loaded by :func:`load_apps` in this process, if any."""
    return _current_runtime


def set_current_runtime(runtime: AppRuntime | None) -> None:
    global _current_runtime
    _current_runtime = runtime


def load_apps(
    process: str,
    cli_apps: Sequence[str] | None = None,
    task_module: str | None = None,
    *,
    config: JobbersConfig | None = None,
    environ: Mapping[str, str] | None = None,
) -> AppRuntime:
    """
    Resolve, check and install the configured apps for *process*; import the legacy module.

    Does not run lifecycle hooks — call ``await runtime.startup()`` once the event loop
    (and the state manager) is up, and ``await runtime.shutdown()`` on exit. The runtime is
    also stored as the process's current runtime (:func:`get_current_runtime`).
    """
    if process not in PROCESS_NAMES:
        raise ValueError(f"Unknown process {process!r}; expected one of {sorted(PROCESS_NAMES)}")
    # Jobbers' own jobbers__* tasks first: a worker cannot record or rerun a router failure
    # without them. (A client can never submit one: validate_task refuses them.) Imported
    # here, not at module scope: system_tasks imports task_processor, which imports the
    # registry this module's callers are still setting up.
    from jobbers.system_tasks import register_system_tasks

    register_system_tasks()
    config = config if config is not None else load_config(environ=environ)
    specs = select_app_specs(cli_apps, config, environ)

    resolved: list[LoadedApp] = []
    seen: dict[str, str] = {}
    for spec in specs:
        app, ref = resolve_app(spec)
        if app.name in seen:
            if seen[app.name] == ref:
                continue  # listed twice; harmless
            raise AppLoadError(f"App name {app.name!r} is provided by both {seen[app.name]!r} and {ref!r}")
        seen[app.name] = ref
        check_jobbers_version(app)
        resolved.append(LoadedApp(app, ref))

    env = os.environ if environ is None else environ
    for la in resolved:
        la.app.configure_settings(config.app_settings.get(la.app.name), env)
    unknown = set(config.app_settings) - set(seen)
    if unknown:
        logger.warning("Ignoring app_settings for apps that are not loaded: %s", ", ".join(sorted(unknown)))

    order = {a.name: i for i, a in enumerate(sort_by_dependencies([la.app for la in resolved]))}
    resolved.sort(key=lambda la: order[la.app.name])

    for la in resolved:
        la.app.install()
        logger.info("Loaded app %s %s from %s", la.app.name, la.app.version, la.ref)

    if task_module:
        load_task_module(task_module)
    check_deployment(process, resolved, task_module)

    mode = resolve_schema_check_mode(config.raw.get("schema_check"), env)
    runtime = AppRuntime(process, resolved, config, schema_check=mode)
    set_current_runtime(runtime)
    return runtime


# ── CLI helpers ───────────────────────────────────────────────────────────────


def add_app_arguments(parser: argparse.ArgumentParser, *, task_module: bool = True) -> None:
    """Add the shared ``[task_module]`` and ``--app`` arguments to a runner's parser."""
    if task_module:
        parser.add_argument(
            "task_module",
            nargs="?",
            default=None,
            help="Optional legacy task module to load (dotted name or file path), in addition to apps",
        )
    parser.add_argument(
        "--app",
        dest="apps",
        action="append",
        default=None,
        metavar="NAME_OR_REF",
        help=(
            "App to load: a 'jobbers.apps' entry-point name or 'module.path:attr'. Repeatable. "
            f"Overrides {APPS_ENV_VAR} and the 'apps' list in {CONFIG_ENV_VAR}."
        ),
    )
