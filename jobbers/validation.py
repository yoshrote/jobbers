from jobbers import registry
from jobbers.constants import SYSTEM_TASK_PREFIX
from jobbers.models.task import Task
from jobbers.state_manager import StateManager


class ValidationError(Exception):
    """Raised when task validation fails before submission."""

    pass


async def validate_task(task: Task, state_manager: StateManager) -> None:
    """Validate a client's task before submission. Raises ValidationError if invalid."""
    if task.name.startswith(SYSTEM_TASK_PREFIX):
        # jobbers__ tasks are the framework's (a router placeholder, say): it writes them
        # itself, with parameters only it can build. A client never submits one.
        raise ValidationError(f"Task {task.name} is a jobbers system task and cannot be submitted")
    task_config = registry.get_task_config(task.name, task.version)
    if task_config is None:
        raise ValidationError(f"Unknown task {task.name} v{task.version}")

    task.attach_config(task_config)

    if not task.valid_task_params():
        raise ValidationError(f"Invalid parameters for {task.name} v{task.version}")

    # The queue must exist. Poll first (throttled): get_queue_config caches negative
    # results, so a stale cache here rejects a queue another process has already created.
    await state_manager.refresh_config_if_stale()
    if await state_manager.get_queue_config(task.queue) is None:
        raise ValidationError(f"Unknown queue {task.queue}: no queue with that name exists")
