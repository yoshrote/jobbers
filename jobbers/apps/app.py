"""The :class:`JobbersApp` application unit."""

from __future__ import annotations

import inspect
import logging
import re
from collections.abc import Awaitable, Callable, Iterable, Sequence
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any, TypeVar

from packaging.specifiers import InvalidSpecifier, SpecifierSet
from packaging.version import InvalidVersion, Version
from pydantic import BaseModel, ValidationError

from jobbers import registry
from jobbers.models.queue_config import QueueConfig
from jobbers.registry import TaskWrapper
from jobbers.utils.mermaid_dag import TASK_NAME_PATTERN

if TYPE_CHECKING:
    from collections.abc import Mapping

    from jobbers.apps.settings import ResolvedSettings

logger = logging.getLogger(__name__)

APP_NAME_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_TASK_NAME_RE = re.compile(rf"^{TASK_NAME_PATTERN}$")

#: Keyword options @app.task accepts: register_task_function's, minus what the app supplies.
_TASK_OPTION_NAMES = frozenset(
    p.name
    for p in inspect.signature(registry.register_task_function).parameters.values()
    if p.kind == inspect.Parameter.POSITIONAL_OR_KEYWORD and p.name not in {"func", "name", "version"}
)

#: Process names a lifecycle hook can be filtered to.
PROCESS_NAMES = frozenset({"manager", "worker", "scheduler", "cleaner", "migrate"})

#: Where a hook with no ``processes=`` runs: every process but ``migrate``. jobbers_migrate
#: is the process that creates an app's state, so a hook that assumes that state exists
#: cannot run there before it; a hook a migration needs names ``migrate`` explicitly.
RUNTIME_PROCESSES = PROCESS_NAMES - {"migrate"}

Hook = Callable[[], Awaitable[None]]
_HookT = TypeVar("_HookT", bound=Hook)

_SAMPLE_DAG_NAME_RE = re.compile(r"^[a-z][a-z0-9_]*$")


class AppError(Exception):
    """Base class for application definition and loading errors."""


class AppDefinitionError(AppError, ValueError):
    """An application object is malformed (bad name, version, specifier, …)."""


class AppCollisionError(AppError, ValueError):
    """Installing an application would clash with an already-registered app or task."""


class AppSettingsNotConfiguredError(AppError, RuntimeError):
    """``app.settings`` was read before the app's settings were built."""


@dataclass(frozen=True)
class AppTask:
    """A task recorded on an app but not yet registered into the global registry."""

    func: Callable[..., Any]
    local_name: str
    qualified_name: str
    version: int
    options: dict[str, Any]


@dataclass(frozen=True)
class AppRouter:
    """A router recorded on an app but not yet registered into the global registry."""

    func: Callable[..., Any]
    local_name: str
    qualified_name: str
    version: int


@dataclass(frozen=True)
class SampleQueue:
    """
    What a queue in a sample DAG is for, and the config its author suggests for it.

    Advice only: Jobbers creates no queue from it. The rate limit is all three fields or
    none, as on a real queue.
    """

    purpose: str
    max_concurrent: int | None = 10
    rate_numerator: int | None = None
    rate_denominator: int | None = None
    rate_period: str | None = None
    priority: int = 0

    def suggested_config(self, name: str) -> QueueConfig:
        """Return the suggestion as a config for a queue called *name*."""
        return QueueConfig.model_validate(
            {
                "name": name,
                "max_concurrent": self.max_concurrent,
                "rate_numerator": self.rate_numerator,
                "rate_denominator": self.rate_denominator,
                "rate_period": self.rate_period,
                "priority": self.priority,
            }
        )


@dataclass(frozen=True)
class SampleDag:
    """
    An example DAG showing how an app's tasks and routers fit together.

    Shown by ``GET /apps/{name}`` and never submitted or scheduled by Jobbers. It is a
    template for its queues: each edge label names an example queue, described in
    ``queues``, and whoever runs it picks one of their own for each (``fill``). A task or
    router parameter refers to a described queue as ``$name``.
    """

    name: str
    diagram: str
    description: str = ""
    queues: Mapping[str, SampleQueue] = field(default_factory=dict)

    def fill(self, queues: Mapping[str, str] | None = None) -> str:
        """
        Return the diagram with *queues* (sample queue name to chosen queue) filled in.

        A queue left out keeps its sample name. Raises ``QueueFillError``.
        """
        from jobbers.utils.dag_queues import fill_queues

        return fill_queues(self.diagram, queues or {})

    def queue_names(self) -> list[str]:
        """Return the queues ``fill`` can replace, described or not, in diagram order."""
        from jobbers.utils.dag_queues import fillable_queues

        return fillable_queues(self.diagram)


@dataclass(frozen=True)
class LifecycleHook:
    """A startup/shutdown hook, optionally limited to some process kinds."""

    func: Hook
    processes: frozenset[str] | None = None

    def applies_to(self, process: str) -> bool:
        return process in (RUNTIME_PROCESSES if self.processes is None else self.processes)


@dataclass
class _Hooks:
    startup: list[LifecycleHook] = field(default_factory=list)
    shutdown: list[LifecycleHook] = field(default_factory=list)


class JobbersApp:
    """
    A distributable bundle of tasks, settings, migrations and lifecycle hooks.

    Tasks declared with :meth:`task` are *recorded* on the app; nothing is added to the
    global task registry until :meth:`install` is called (normally by the app loader).
    Installed tasks are namespaced as ``"<app name>.<task name>"``.

    Example::

        app = JobbersApp(name="email", version="1.0.0", requires_jobbers=">=0.0.1")


        @app.task(name="send", version=1, max_retries=5)
        async def send(to: list[str], subject: str) -> None: ...
    """

    def __init__(
        self,
        name: str,
        version: str,
        *,
        requires_jobbers: str | None = None,
        requires_apps: dict[str, str] | None = None,
        settings: type[BaseModel] | None = None,
        migrations: Sequence[Any] = (),
        migration_engine: str | None = None,
        description: str = "",
        sample_dags: Mapping[str, str | SampleDag] | None = None,
    ) -> None:
        if not isinstance(name, str) or not APP_NAME_RE.match(name):
            raise AppDefinitionError(f"Invalid app name {name!r}: must match [a-z][a-z0-9_]*")
        try:
            registry.check_not_reserved(name, "App")
        except ValueError as exc:
            raise AppDefinitionError(str(exc)) from exc
        try:
            self._version = Version(version)
        except InvalidVersion as exc:
            raise AppDefinitionError(f"App {name!r}: invalid version {version!r} (PEP 440)") from exc
        self.requires_jobbers = _parse_specifier(name, "requires_jobbers", requires_jobbers)
        self.requires_apps: dict[str, SpecifierSet] = {}
        for dep, spec in (requires_apps or {}).items():
            if not APP_NAME_RE.match(dep):
                raise AppDefinitionError(f"App {name!r}: invalid required app name {dep!r}")
            if dep == name:
                raise AppDefinitionError(f"App {name!r} cannot require itself")
            self.requires_apps[dep] = _parse_specifier(name, f"requires_apps[{dep!r}]", spec or "")
        self.name = name
        self.version = str(version)
        self.description = description
        if settings is not None and not (isinstance(settings, type) and issubclass(settings, BaseModel)):
            raise AppDefinitionError(f"App {name!r}: settings must be an AppSettings subclass")
        self.settings_model = settings
        self._resolved_settings: ResolvedSettings | None = None
        self.settings_dependency: Callable[[], Any] = self._make_settings_dependency()
        from jobbers.apps.migrations import MigrationError, validate_migrations

        try:
            self._migrations: list[Any] = validate_migrations(name, migrations)
        except MigrationError as exc:
            raise AppDefinitionError(str(exc)) from exc
        for m in self._migrations:
            when = getattr(m, "when", None)
            if when is not None and (
                settings is None
                or when not in settings.model_fields
                or settings.model_fields[when].annotation is not bool
            ):
                raise AppDefinitionError(
                    f"App {name!r}: migration {m.id} has when={when!r}, which must name a bool field of its "
                    "settings model"
                )
        if migration_engine is not None and (
            settings is None or migration_engine not in settings.model_fields
        ):
            raise AppDefinitionError(
                f"App {name!r}: migration_engine={migration_engine!r} must name a field of its settings model"
            )
        self.migration_engine = migration_engine
        self.sample_dags: list[SampleDag] = [
            _sample_dag(name, key, value) for key, value in (sample_dags or {}).items()
        ]
        self._tasks: dict[tuple[str, int], AppTask] = {}
        self._routers: dict[tuple[str, int], AppRouter] = {}
        self._hooks = _Hooks()

    def __repr__(self) -> str:
        return f"JobbersApp(name={self.name!r}, version={self.version!r})"

    @property
    def migrations(self) -> list[Any]:
        """
        This deployment's migrations, by id: all but those whose ``when`` setting is off.

        One with a ``when`` counts as off until the app's settings are loaded.
        """
        values = self._resolved_settings.values if self._resolved_settings is not None else None
        return [
            m
            for m in self._migrations
            if (when := getattr(m, "when", None)) is None or bool(getattr(values, when, False))
        ]

    @property
    def schema_version(self) -> int:
        """The schema version this code expects: the highest migration id (0 if none)."""
        return max((m.id for m in self.migrations), default=0)

    # ── Tasks ────────────────────────────────────────────────────────────────

    def qualified_name(self, task_name: str) -> str:
        """Return the registry name for one of this app's tasks or routers: ``<app>.<name>``."""
        return f"{self.name}.{task_name}"

    def task(self, name: str, version: int, **options: Any) -> Callable[[Callable[..., Any]], TaskWrapper]:
        """
        Record a task on the app; accepts the same keyword options as ``@register_task``.

        Returns a :class:`~jobbers.registry.TaskWrapper` bound to the namespaced name,
        so ``.submit()`` / ``.node()`` work once the app is installed.
        """
        if not isinstance(name, str) or not _TASK_NAME_RE.match(name):
            raise AppDefinitionError(f"App {self.name!r}: invalid task name {name!r}")
        # Check option names now, so a typo fails at import rather than half-way through
        # install() after earlier tasks were already registered.
        unknown = set(options) - _TASK_OPTION_NAMES
        if unknown:
            raise AppDefinitionError(
                f"App {self.name!r}: task {name!r} got unknown option(s) {sorted(unknown)}; "
                f"valid options: {sorted(_TASK_OPTION_NAMES)}"
            )

        def decorator(func: Callable[..., Any]) -> TaskWrapper:
            if not callable(func):
                raise AppDefinitionError(f"App {self.name!r}: task {name!r} must be callable")
            raw = func._func if isinstance(func, TaskWrapper) else func
            key = (name, version)
            existing = self._tasks.get(key)
            if existing is not None and existing.func is not raw:
                raise AppCollisionError(
                    f"App {self.name!r}: task {name!r} version {version} is declared twice"
                )
            qualified = self.qualified_name(name)
            self._tasks[key] = AppTask(raw, name, qualified, version, dict(options))
            return TaskWrapper(raw, qualified, version)

        return decorator

    @property
    def tasks(self) -> list[AppTask]:
        """Tasks declared on this app, in declaration order."""
        return list(self._tasks.values())

    # ── Routers ──────────────────────────────────────────────────────────────

    def router(self, name: str, version: int) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """
        Record a router on the app; registered as ``<app>.<name>`` by :meth:`install`.

        Takes the same arguments as ``@register_router`` and has the same rules: a router
        is a plain ``def`` that does no I/O, and returns one of its node's candidates, a
        :class:`~jobbers.models.router.RouteTo` selector, or ``None``. A DAG names it by its
        namespaced name in a rhombus node: ``R{"email.pick_provider@1"}``. The function is
        returned unchanged, so it can still be called directly in tests.
        """
        if not isinstance(name, str) or not _TASK_NAME_RE.match(name):
            raise AppDefinitionError(f"App {self.name!r}: invalid router name {name!r}")

        def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
            if not callable(func):
                raise AppDefinitionError(f"App {self.name!r}: router {name!r} must be callable")
            if inspect.iscoroutinefunction(func):
                raise AppDefinitionError(
                    f"App {self.name!r}: router {name!r} must be a plain 'def' -- routers run "
                    "synchronously during callback handling and must not perform I/O"
                )
            key = (name, version)
            existing = self._routers.get(key)
            if existing is not None and existing.func is not func:
                raise AppCollisionError(
                    f"App {self.name!r}: router {name!r} version {version} is declared twice"
                )
            self._routers[key] = AppRouter(func, name, self.qualified_name(name), version)
            return func

        return decorator

    @property
    def routers(self) -> list[AppRouter]:
        """Routers declared on this app, in declaration order."""
        return list(self._routers.values())

    def install(self) -> None:
        """
        Register this app's tasks and routers into the global registry as ``<app>.<name>``.

        Idempotent: installing the same app object again is a no-op. Raises
        :class:`AppCollisionError` if a *different* app with the same name is already
        installed, or if any task or router name/version is already registered to another
        function (another app or a legacy ``@register_task``/``@register_router`` module).
        On collision nothing is registered.
        """
        other = registry._installed_apps.get(self.name)
        if other is not None and other is not self:
            raise AppCollisionError(f"Another app named {self.name!r} is already installed: {other!r}")
        # Check sample DAGs and every task first, so a failure leaves the registry untouched.
        self._check_sample_dags()
        for t in self._tasks.values():
            current = registry.get_task_config(t.qualified_name, t.version)
            if current is not None and current.function is not t.func:
                raise AppCollisionError(
                    f"App {self.name!r}: task {t.qualified_name!r} version {t.version} "
                    "is already registered to another function"
                )
        for r in self._routers.values():
            current_router = registry.get_router_config(r.qualified_name, r.version)
            if current_router is not None and current_router.function is not r.func:
                raise AppCollisionError(
                    f"App {self.name!r}: router {r.qualified_name!r} version {r.version} "
                    "is already registered to another function"
                )
        for t in self._tasks.values():
            registry.register_task_function(
                t.func, t.qualified_name, t.version, warn_on_reregister=False, **t.options
            )
        for r in self._routers.values():
            if registry.get_router_config(r.qualified_name, r.version) is None:
                registry.register_router(r.qualified_name, r.version)(r.func)
        registry._installed_apps[self.name] = self

    def _check_sample_dags(self) -> None:
        """
        Refuse sample DAGs that name a task or router the app cannot count on.

        A sample may use this app's own tasks and routers and those of the apps it
        requires (installed before it, in dependency order): nothing else is sure to be
        loaded beside it.
        """
        from jobbers.utils.dag_names import dag_names
        from jobbers.utils.mermaid_dag import parse_mermaid_dag

        own_tasks = {(t.qualified_name, t.version) for t in self._tasks.values()}
        own_routers = {(r.qualified_name, r.version) for r in self._routers.values()}

        def known(kind: str, name: str, version: int) -> bool:
            if (name, version) in (own_tasks if kind == "task" else own_routers):
                return True
            if name.partition(".")[0] not in self.requires_apps:
                return False
            lookup = registry.get_task_config if kind == "task" else registry.get_router_config
            return lookup(name, version) is not None

        for sample in self.sample_dags:
            missing = sorted(
                {
                    f"{ref.kind} {ref}"
                    for ref in dag_names(parse_mermaid_dag(sample.diagram))
                    if not known(ref.kind, ref.name, ref.version)
                }
            )
            if missing:
                raise AppDefinitionError(
                    f"App {self.name!r}: sample DAG {sample.name!r} names {', '.join(missing)}, "
                    "which is not one of its own or a required app's"
                )

    @property
    def installed(self) -> bool:
        return registry._installed_apps.get(self.name) is self

    # ── Settings ────────────────────────────────────────────────────────────

    def configure_settings(
        self, config_values: Mapping[str, Any] | None = None, environ: Mapping[str, str] | None = None
    ) -> ResolvedSettings | None:
        """
        Build this app's deploy-tier settings (defaults ← config ← env) and keep them.

        Called by the app loader. Returns ``None`` for an app without a settings model.
        Raises :class:`~jobbers.apps.settings.AppSettingsError` listing every bad field.
        """
        if self.settings_model is None:
            if config_values:
                logger.warning("App %r has no settings model; ignoring app_settings.%s", self.name, self.name)
            return None
        from jobbers.apps.settings import build_settings

        self._resolved_settings = build_settings(self.name, self.settings_model, config_values, environ)
        return self._resolved_settings

    def migration_engine_url(self) -> str | None:
        """
        Return the URL in the settings field ``migration_engine`` names, or ``None`` if none.

        Raises :class:`AppDefinitionError` when the field is declared but unset. There is no
        fallback to the Jobbers database: the migrations and their ledger would land there,
        and setting the URL later would find an empty ledger and apply them all again.
        """
        if not self.migration_engine:
            return None
        url = getattr(self.settings, self.migration_engine, None)
        if url is not None and hasattr(url, "get_secret_value"):
            url = url.get_secret_value()
        if not url:
            raise AppDefinitionError(
                f"App {self.name!r}: migration_engine={self.migration_engine!r} is unset; set "
                f"{self.migration_engine!r} (env var JOBBERS_APP_{self.name.upper()}__"
                f"{self.migration_engine.upper()}) to the database its migrations use"
            )
        return str(url)

    def describe_settings(self) -> dict[str, dict[str, Any]] | None:
        """
        Effective settings for an API response, redacted (``ResolvedSettings.describe``).

        The ``migration_engine`` field is always hidden: it is a database URL, usually with
        its password in it, whatever type the author gave it.
        """
        if self._resolved_settings is None:
            return None
        hidden = {self.migration_engine} if self.migration_engine else set()
        return self._resolved_settings.describe(hidden_fields=hidden)

    @property
    def resolved_settings(self) -> ResolvedSettings | None:
        """Settings with per-field sources, once :meth:`configure_settings` has run."""
        return self._resolved_settings

    @property
    def settings(self) -> Any:
        """The app's validated settings instance."""
        if self.settings_model is None:
            raise AppSettingsNotConfiguredError(f"App {self.name!r} declares no settings model")
        if self._resolved_settings is None:
            raise AppSettingsNotConfiguredError(
                f"Settings for app {self.name!r} have not been loaded. Load the app with the app "
                "loader, call app.configure_settings(), or override app.settings_dependency in "
                "tests with dependency_overrides()."
            )
        return self._resolved_settings.values

    def _make_settings_dependency(self) -> Callable[[], Any]:
        # A stable function object (not a bound method) so it can be used as a
        # dependency_overrides() key and compared by identity.
        def settings_dependency() -> Any:
            return self.settings

        settings_dependency.__qualname__ = f"{self.name}.settings_dependency"
        return settings_dependency

    # ── Lifecycle hooks ─────────────────────────────────────────────────────

    def on_startup(self, func: Any = None, /, *, processes: Iterable[str] | None = None) -> Any:
        """Register an async startup hook; use bare or as ``@app.on_startup(processes={...})``."""
        return self._add_hook(self._hooks.startup, func, processes)

    def on_shutdown(self, func: Any = None, /, *, processes: Iterable[str] | None = None) -> Any:
        """Register an async shutdown hook; use bare or as ``@app.on_shutdown(processes={...})``."""
        return self._add_hook(self._hooks.shutdown, func, processes)

    def _add_hook(
        self, target: list[LifecycleHook], func: _HookT | None, processes: Iterable[str] | None
    ) -> _HookT | Callable[[_HookT], _HookT]:
        procs: frozenset[str] | None = None
        if processes is not None:
            procs = frozenset([processes] if isinstance(processes, str) else processes)
            unknown = procs - PROCESS_NAMES
            if unknown:
                raise AppDefinitionError(
                    f"App {self.name!r}: unknown process name(s) {sorted(unknown)}; "
                    f"expected a subset of {sorted(PROCESS_NAMES)}"
                )

        def decorator(f: _HookT) -> _HookT:
            if not callable(f):
                raise AppDefinitionError(f"App {self.name!r}: hook must be callable")
            target.append(LifecycleHook(f, procs))
            return f

        return decorator(func) if func is not None else decorator

    def startup_hooks(self, process: str) -> list[Hook]:
        """Startup hooks that apply to *process*, in registration order."""
        return [h.func for h in self._hooks.startup if h.applies_to(process)]

    def shutdown_hooks(self, process: str) -> list[Hook]:
        """Shutdown hooks that apply to *process*, in registration order."""
        return [h.func for h in self._hooks.shutdown if h.applies_to(process)]


def _sample_dag(app: str, name: str, value: str | SampleDag) -> SampleDag:
    """Normalise one ``sample_dags`` entry and check that its diagram parses and can be drawn."""
    from jobbers.utils.mermaid_dag import MermaidParseError, parse_mermaid_dag, undrawable_nodes

    if not isinstance(name, str) or not _SAMPLE_DAG_NAME_RE.match(name):
        raise AppDefinitionError(f"App {app!r}: invalid sample DAG name {name!r}: must match [a-z][a-z0-9_]*")
    if isinstance(value, str):
        sample = SampleDag(name=name, diagram=value)
    elif isinstance(value, SampleDag):
        sample = replace(value, name=name)
    else:
        raise AppDefinitionError(f"App {app!r}: sample DAG {name!r} must be a mermaid string or a SampleDag")
    try:
        parse_mermaid_dag(sample.diagram)
    except MermaidParseError as exc:
        raise AppDefinitionError(f"App {app!r}: sample DAG {name!r} does not parse: {exc}") from exc
    if undrawable := undrawable_nodes(sample.diagram):
        raise AppDefinitionError(
            f"App {app!r}: sample DAG {name!r} cannot be drawn: a label containing '@' or "
            f'parentheses must be in double quotes, as in S["send@1(x=1)"]: {", ".join(undrawable)}'
        )
    _check_sample_queues(app, sample)
    return sample


def _check_sample_queues(app: str, sample: SampleDag) -> None:
    """Refuse a sample whose queue descriptions and diagram do not match."""
    from jobbers.utils.dag_queues import QueueFillError, param_queue_refs

    where = f"App {app!r}: sample DAG {sample.name!r}"
    if unused := sorted(set(sample.queues) - set(sample.queue_names())):
        raise AppDefinitionError(
            f"{where} describes queue(s) its user could not replace: {', '.join(unused)}. Name each on an "
            "edge label; to describe 'default', leave no edge that would run there unlabelled."
        )
    if undescribed := [f"${ref}" for ref in param_queue_refs(sample.diagram) if ref not in sample.queues]:
        raise AppDefinitionError(
            f"{where} has parameter(s) naming a queue its queues= does not describe: {', '.join(undescribed)}"
        )
    for name, queue in sample.queues.items():
        if not isinstance(queue, SampleQueue):
            raise AppDefinitionError(f"{where}: queue {name!r} must be described by a SampleQueue")
        try:
            queue.suggested_config(name)
        except ValidationError as exc:
            raise AppDefinitionError(f"{where}: queue {name!r} suggests an invalid config: {exc}") from exc
    try:
        sample.fill()
    except QueueFillError as exc:
        raise AppDefinitionError(f"{where}: {exc}") from exc


def _parse_specifier(app: str, label: str, spec: str | None) -> SpecifierSet:
    try:
        return SpecifierSet(spec or "")
    except InvalidSpecifier as exc:
        raise AppDefinitionError(f"App {app!r}: invalid {label} specifier {spec!r}") from exc


def get_installed_apps() -> dict[str, JobbersApp]:
    """Return installed apps by name (a copy)."""
    return dict(registry._installed_apps)
