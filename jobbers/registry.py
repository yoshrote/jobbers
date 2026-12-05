import datetime as dt
import logging
from collections.abc import Awaitable, Callable, Iterator
from typing import Any

from ulid import ULID

from jobbers import db
from jobbers.models.dag import DAGNode
from jobbers.models.task import Task
from jobbers.models.task_config import BackoffStrategy, DeadLetterPolicy, TaskConfig
from jobbers.models.task_shutdown_policy import TaskShutdownPolicy
from jobbers.utils.di import inspect_task_dependencies

logger = logging.getLogger(__name__)
_task_function_map: dict[tuple[str, int], TaskConfig] = {}
# Installed applications by name; values are jobbers.apps.JobbersApp instances.
# Kept here (not in jobbers.apps) so clear_registry() resets both together.
_installed_apps: dict[str, Any] = {}


class TaskWrapper:
    """
    Wraps a registered task function with helpers for submission and DAG construction.

    Instances are callable — calling them invokes the underlying async task function.
    Three additional methods are provided:

    - ``submit(queue, **params)`` — create and submit a task to a queue.
    - ``schedule(run_at, queue, **params)`` — create and schedule a task for future execution.
    - ``node(queue, **params)`` — return a :class:`~jobbers.models.dag.DAGNode` for
      programmatic DAG construction.
    """

    def __init__(self, func: Callable[..., Awaitable[Any]], name: str, version: int) -> None:
        self._func = func
        self._name = name
        self._version = version

    def __call__(self, **kwargs: Any) -> Awaitable[Any]:
        return self._func(**kwargs)

    async def submit(self, queue: str = "default", **params: Any) -> "Task":
        """Create a Task and submit it to *queue*. Raises TaskRateLimitedError if the queue is at capacity."""
        task = Task(id=ULID(), name=self._name, version=self._version, queue=queue, parameters=params)
        await db.get_state_manager().submit_task(task)
        return task

    async def schedule(self, run_at: dt.datetime, queue: str = "default", **params: Any) -> "Task":
        """Create a Task and schedule it to run at *run_at*."""
        task = Task(id=ULID(), name=self._name, version=self._version, queue=queue, parameters=params)
        await db.get_state_manager().schedule_new_task(task, run_at)
        return task

    def node(self, queue: str = "default", **params: Any) -> "DAGNode":
        """Return a :class:`~jobbers.models.dag.DAGNode` for this task."""
        return DAGNode(self._name, queue=queue, version=self._version, parameters=params)


def register_task_function(
    func: Callable[..., Any],
    name: str,
    version: int,
    max_concurrent: int | None = 1,
    timeout: int | None = None,
    max_retries: int = 3,
    retry_delay: int | None = None,
    max_retry_delay: int | None = None,
    expected_exceptions: tuple[type[Exception], ...] | None = None,
    max_heartbeat_interval: dt.timedelta | None = None,
    backoff_strategy: BackoffStrategy = BackoffStrategy.EXPONENTIAL,
    dead_letter_policy: DeadLetterPolicy = DeadLetterPolicy.NONE,
    on_shutdown: TaskShutdownPolicy = TaskShutdownPolicy.STOP,
    *,
    warn_on_reregister: bool = True,
) -> TaskWrapper:
    """
    Register *func* as task ``(name, version)`` and return its :class:`TaskWrapper`.

    This is the non-decorator form used by :func:`register_task` and by
    :meth:`jobbers.apps.JobbersApp.install`. Registering the same function under the
    same name and version again is allowed; registering a *different* function under
    an existing name and version raises ``ValueError``.
    """
    if not callable(func):
        logger.exception("Task function must be callable")
        raise ValueError("Task function must be callable")
    # Unwrap a TaskWrapper so double-decoration stores the raw function.
    raw_func: Callable[..., Any] = func._func if isinstance(func, TaskWrapper) else func
    dep_graph = inspect_task_dependencies(raw_func)
    if (name, version) in _task_function_map:
        if _task_function_map[(name, version)].function != raw_func:
            logger.exception("Task %s version %d is already registered to another function", name, version)
            raise ValueError(f"Task {name} version {version} is already registered to another function")
        elif warn_on_reregister:
            # Allow re-registration of the same function for the same name and version
            logger.warning("Re-registering task %s version %d to the same function", name, version)
    task_conf = TaskConfig(
        name=name,
        version=version,
        function=raw_func,
        dependency_graph=dep_graph,
        max_concurrent=max_concurrent,
        timeout=timeout,
        max_retries=max_retries,
        retry_delay=retry_delay,
        max_retry_delay=max_retry_delay or 3600,
        expected_exceptions=expected_exceptions,
        max_heartbeat_interval=max_heartbeat_interval,
        backoff_strategy=backoff_strategy,
        dead_letter_policy=dead_letter_policy,
        on_shutdown=on_shutdown,
    )
    _task_function_map[(name, version)] = task_conf
    return TaskWrapper(raw_func, name, version)


def register_task(
    name: str,
    version: int,
    max_concurrent: int | None = 1,
    timeout: int | None = None,
    max_retries: int = 3,
    retry_delay: int | None = None,
    max_retry_delay: int | None = None,
    expected_exceptions: tuple[type[Exception], ...] | None = None,
    max_heartbeat_interval: dt.timedelta | None = None,
    backoff_strategy: BackoffStrategy = BackoffStrategy.EXPONENTIAL,
    dead_letter_policy: DeadLetterPolicy = DeadLetterPolicy.NONE,
    on_shutdown: TaskShutdownPolicy = TaskShutdownPolicy.STOP,
) -> Callable[..., Any]:
    """Register a task function with the given name and version."""

    def decorator(func: Callable[..., Any]) -> TaskWrapper:
        """Decorate a task function and registers it for use with task instances."""
        return register_task_function(
            func,
            name,
            version,
            max_concurrent=max_concurrent,
            timeout=timeout,
            max_retries=max_retries,
            retry_delay=retry_delay,
            max_retry_delay=max_retry_delay,
            expected_exceptions=expected_exceptions,
            max_heartbeat_interval=max_heartbeat_interval,
            backoff_strategy=backoff_strategy,
            dead_letter_policy=dead_letter_policy,
            on_shutdown=on_shutdown,
        )

    return decorator


def get_task_config(name: str, version: int) -> TaskConfig | None:
    """Retrieve a task function given its name."""
    return _task_function_map.get((name, version))


def get_tasks() -> Iterator[tuple[str, int]]:
    return iter(_task_function_map.keys())


def clear_registry() -> None:
    """Clear all registered tasks and installed apps (for testing purposes)."""
    _task_function_map.clear()
    _installed_apps.clear()
