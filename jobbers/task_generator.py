import asyncio
import datetime as dt
import logging
from collections.abc import AsyncIterator
from typing import TYPE_CHECKING

from opentelemetry import metrics

from jobbers.constants import DEFAULT_POLL_INTERVAL
from jobbers.models.task import Task
from jobbers.state_manager import StateManager

if TYPE_CHECKING:
    from ulid import ULID

logger = logging.getLogger(__name__)
meter = metrics.get_meter(__name__)
time_in_queue = meter.create_histogram("time_in_queue", unit="ms")
tasks_selected = meter.create_counter("tasks_selected", unit="1")
queue_config_refreshes = meter.create_counter("queue_config_refreshes", unit="1")
refresh_lag_ms = meter.create_histogram("refresh_lag_ms", unit="ms")


class MaxTaskCounter:
    """
    A counter to track the number of tasks processed, with a maximum limit.

    **Attributes:**

    - `max_tasks: int` — the maximum number of tasks allowed.

    **Methods:**

    - `limit_reached() -> bool` — check if the maximum task limit has been reached.
    """

    def __init__(self, max_tasks: int = 0):
        self.max_tasks: int = max_tasks
        self._task_count: int = 0

    def limit_reached(self) -> bool:
        return self.max_tasks > 0 and self._task_count >= self.max_tasks

    def __enter__(self) -> int:
        if self.limit_reached():
            logger.info("Limit reached; exiting")
            raise StopAsyncIteration
        # Increment immediately so consuming tasks have an accurate count
        if self.max_tasks > 0:
            self._task_count += 1
        return self._task_count

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: object | None
    ) -> None:
        pass


class TaskGenerator:
    """Generates tasks from the Redis list 'task-list'."""

    def __init__(
        self,
        state_manager: StateManager,
        role: str = "default",
        max_tasks: int = 100,
        poll_interval: float = DEFAULT_POLL_INTERVAL,
    ) -> None:
        if poll_interval <= 0:
            raise ValueError(f"poll_interval must be positive, got {poll_interval}")
        self.role: str = role
        # The longest one fetch waits for a task before the queues are re-read: a pause, a
        # role edit or freed capacity reaches an idle worker within it (see DEFAULT_POLL_INTERVAL).
        self.poll_interval: float = poll_interval
        self.state_manager: StateManager = state_manager
        self.max_task_check = MaxTaskCounter(max_tasks)
        self.task_queues: set[str] = set()
        self.refresh_tag: ULID | None = None
        self._run: bool = True

    async def find_queues(self) -> set[str]:
        """
        Find the queues this worker's role holds.

        Every role, ``default`` included, is read from the routing backend, so editing a
        role's queues reaches its workers. A role with no stored queues polls nothing.
        """
        queues = await self.state_manager.get_queues(self.role)
        return queues or set()

    async def filter_by_worker_queue_capacity(self, queues: set[str]) -> set[str]:
        if not queues:
            return queues

        active_tasks = self.state_manager.active_tasks_per_queue
        queue_worker_limits = await self.state_manager.get_queue_limits(queues)
        logger.debug("Queues: %s; Active: %s; Limits: %s", queues, active_tasks, queue_worker_limits)
        # Deliberately truthy, not `is not None`: limit=0 means unlimited, same as a
        # missing/None entry -- see QueueConfig.max_concurrent's docstring.
        return {
            q
            for q in queues
            if not (limit := queue_worker_limits.get(q, 0)) or active_tasks.get(q, 0) < limit
        }

    async def queues(self) -> set[str]:
        # store the full set of tasks in self.task_queues, but emit the
        # queues that meet configured limits so that we evaluate that aspect
        # between configuration refresh

        # min_interval=0: a worker checks every iteration rather than on the shared
        # throttle, so a config change reaches it as fast as its loop runs.
        await self.state_manager.refresh_config_if_stale(min_interval=0)

        new_refresh_tag = await self.state_manager.poll_refresh_signal(self.role)
        if new_refresh_tag != self.refresh_tag:
            self.refresh_tag = new_refresh_tag
            self.task_queues = {queue for queue in await self.find_queues() if queue}
            for queue in self.task_queues:
                self.state_manager.invalidate_queue_config(queue)
            lag = (dt.datetime.now(dt.UTC) - new_refresh_tag.datetime).total_seconds() * 1000
            queue_config_refreshes.add(1, {"role": self.role})
            refresh_lag_ms.record(lag, {"role": self.role})
            logger.info("Refreshed to v %s: %s", self.refresh_tag, self.task_queues)
        return await self.filter_by_worker_queue_capacity(self.task_queues)

    def stop(self) -> None:
        self._run = False

    def __aiter__(self) -> AsyncIterator[Task]:
        return self

    async def __anext__(self) -> Task:
        if not self._run:
            raise StopAsyncIteration
        with self.max_task_check:
            while True:
                task_queues = await self.queues()
                logger.debug("Checking queues %s", task_queues)
                task = None
                try:
                    task = await self.state_manager.get_next_task(task_queues, self.poll_interval)
                except asyncio.CancelledError:
                    if task:
                        await self.state_manager.requeue_task(task)
                    raise
                if not task:
                    # Nothing within one poll interval (get_next_task waited it out, or found
                    # no queue to take from): re-read the queues and try again.
                    logger.debug(
                        "No task within %ss. role=%s configured_queues=%s available_queues=%s tasks_processed=%d",
                        self.poll_interval,
                        self.role,
                        self.task_queues,
                        task_queues,
                        self.max_task_check._task_count,
                    )
                    continue
                break
        metric_tags = {
            "queue": task.queue,
            "role": self.role,
            "task": task.name,
        }
        if task.submitted_at is None:  # This should never happen
            logger.fatal(
                "Task %s v%s id=%s is missing a submitted_at timestamp.", task.name, task.version, task.id
            )
            raise RuntimeError("Pulled a task that was never submitted")
        time_in_queue.record(
            (dt.datetime.now(dt.UTC) - task.submitted_at).total_seconds() * 1000, metric_tags
        )
        tasks_selected.add(1, metric_tags)
        return task
