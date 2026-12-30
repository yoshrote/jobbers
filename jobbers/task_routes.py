import asyncio
import datetime as dt
import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Annotated, Any

from croniter import croniter
from fastapi import FastAPI, HTTPException, Request
from fastapi.params import Path, Query
from fastapi.responses import JSONResponse
from opentelemetry import metrics
from pydantic import BaseModel, Field
from ulid import ULID

from jobbers import db, registry
from jobbers.apps.loader import get_current_runtime
from jobbers.apps.routes import router as apps_router
from jobbers.models.cron_dag import ConcurrencyPolicy, CronDAGEntry
from jobbers.models.dag import (
    DAGResumeReason,
    DAGRunPagination,
    DAGTaskSpec,
    DynamicFanOutCallback,
    FanInCardinalityError,
    RouterCallback,
    RouterSpec,
)
from jobbers.models.queue_config import QUEUE_NAME_PATTERN, QueueConfig
from jobbers.models.task import Task, TaskPagination
from jobbers.models.task_status import TaskStatus
from jobbers.protocols import RoutingBackendReadOnlyError
from jobbers.state_manager import (
    RateLimitedMultiRootDAGError,
    StateManager,
    TaskException,
    TaskRateLimitedError,
    UnknownQueueError,
)
from jobbers.utils.mermaid_dag import MermaidParseError, dag_spec_to_mermaid, parse_mermaid_dag
from jobbers.validation import ValidationError, validate_task


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    sm = await db.init_state_manager()
    await sm.ensure_default_queue()
    runtime = get_current_runtime()
    try:
        # Inside the try so DB connections are closed even if app startup fails
        # (e.g. the strict schema check refuses to start).
        if runtime is not None:
            await runtime.startup()
        yield
    finally:
        if runtime is not None:
            await runtime.shutdown()
        await db.close_client()
        await db.close_sqlite_conn()


app = FastAPI(lifespan=lifespan)
app.include_router(apps_router)


@app.exception_handler(RoutingBackendReadOnlyError)
async def routing_backend_read_only_handler(
    request: Request, exc: RoutingBackendReadOnlyError
) -> JSONResponse:
    return JSONResponse(status_code=405, content={"detail": str(exc)})


logger = logging.getLogger(__name__)
meter = metrics.get_meter(__name__)
hit_counter = meter.create_up_down_counter("hit_counter")
cancellations_requested = meter.create_counter("cancellations_requested", unit="1")


class RootResponse(BaseModel):
    """Response model for the root endpoint."""

    message: str = Field(description="Welcome message.")
    tasks: list[tuple[str, int]] = Field(description="List of registered tasks with their versions.")


@app.get("/")
async def read_root() -> RootResponse:
    """Serve the index page."""
    logger.info("Serving the index page")
    return RootResponse(message="Welcome to Task Manager!", tasks=list(registry.get_tasks()))


class TaskSubmission(BaseModel):
    """
    A task as a client submits it: only the fields a client may set.

    Every other field of a stored task (its status, results, run and scope membership,
    continuation state) is the framework's, so a body carrying one -- a copy of a stored
    task's JSON, say -- has it ignored rather than trusted.
    """

    id: ULID = Field(description="The task's id. Resubmitting an existing id leaves that task alone.")
    name: str = Field(description="Registered task name.")
    version: int = Field(default=0, description="Registered task version.")
    queue: str = Field(default="default", description="The queue the task runs on; it must exist.")
    parameters: dict[str, Any] = Field(default_factory=dict, description="Arguments for the task function.")

    def to_task(self) -> Task:
        return Task(
            id=self.id, name=self.name, version=self.version, queue=self.queue, parameters=self.parameters
        )


def _submitted(requested: Task, stored: Task, done: str) -> str:
    """Return *done*, or that a task with the id already existed and was left alone."""
    if stored is requested:
        return done
    return f"Task {stored.id} already exists with status '{stored.status}'; it was left as it is"


@app.post("/submit-task")
async def submit_task(submission: TaskSubmission) -> dict[str, Any]:
    """
    Handle task submission.

    Resubmitting an existing task id (a retried request) is a no-op: the response carries
    the stored task, unchanged.
    """
    logger.info("Submitting a task")
    task = submission.to_task()
    state_manager = db.get_state_manager()
    try:
        await validate_task(task, state_manager)
    except ValidationError as ex:
        raise HTTPException(status_code=400, detail=str(ex)) from ex
    try:
        stored = await state_manager.submit_task(task)
    except TaskRateLimitedError as ex:
        raise HTTPException(status_code=429, detail=str(ex)) from ex
    except TaskException as ex:
        raise HTTPException(status_code=400, detail=f"Invalid task parameters: {ex}") from ex
    return {
        "message": _submitted(task, stored, "Task submitted successfully"),
        "task": stored.summarized(),
    }


class ScheduleTaskRequest(BaseModel):
    """Request body for scheduling a task at a specific time."""

    task: TaskSubmission
    run_at: dt.datetime = Field(description="UTC datetime when the task should be executed.")


@app.post("/schedule-task")
async def schedule_task(request: ScheduleTaskRequest) -> dict[str, Any]:
    """Schedule a task to run at a specific UTC datetime."""
    logger.info("Scheduling task %s to run at %s", request.task.name, request.run_at)
    task = request.task.to_task()
    sm = db.get_state_manager()
    try:
        await validate_task(task, sm)
    except ValidationError as ex:
        raise HTTPException(status_code=400, detail=str(ex)) from ex
    stored = await sm.schedule_new_task(task, request.run_at)
    return {
        "message": _submitted(task, stored, "Task scheduled successfully"),
        "task": stored.summarized(),
        "run_at": request.run_at.isoformat(),
    }


@app.get("/task-status/{task_id}")
async def get_task_status(task_id: str) -> dict[str, Any]:
    """
    Retrieve the status of a specific task.

    If the task is the root of a DAG (has ``dag_callbacks``), the response
    includes a ``dag_diagram`` field containing a mermaid flowchart of the
    full DAG structure rooted at this task.

    ``version``, ``parent_ids``, ``scope_id`` and ``dag_callbacks`` place the task within
    its DAG run. The frontend's run views build the plan from the roots' ``dag_callbacks``
    (the DAG as submitted, as data), and map each fan-out arm instance -- a copy of its arm
    template with ids minted at runtime -- back to the template by walking the instance
    root's own ``dag_callbacks`` beside it.
    """
    logger.info("Getting task status for task ID %s", task_id)
    task_uid: ULID = _parse_ulid(task_id, "task_id")
    task = await db.get_task_adapter().get_task(task_uid)
    if task is None:
        raise HTTPException(status_code=404, detail="Task not found")
    summary = task.summarized()
    summary["version"] = task.version
    summary["parent_ids"] = [str(p) for p in task.parent_ids]
    summary["scope_id"] = str(task.scope_id) if task.scope_id is not None else None
    summary["dag_callbacks"] = [cb.model_dump(mode="json") for cb in task.dag_callbacks]
    if task.status == TaskStatus.SCHEDULED:
        sm = db.get_state_manager()
        run_at = await sm.task_scheduler.get_run_at(task_uid)
        if run_at:
            summary["scheduled_at"] = run_at.isoformat()
    if task.dag_callbacks:
        spec = DAGTaskSpec(
            id=task.id,
            name=task.name,
            queue=task.queue,
            version=task.version,
            parameters=task.parameters,
            dag_callbacks=task.dag_callbacks,
        )
        summary["dag_diagram"] = dag_spec_to_mermaid(spec)
    return summary


@app.post("/task/{task_id}/cancel")
async def cancel_task(task_id: str) -> dict[str, Any]:
    """Cancel a running task by publishing to its cancellation channel."""
    logger.info("Requesting cancellation for task ID %s", task_id)
    task_uid: ULID = _parse_ulid(task_id, "task_id")
    sm = db.get_state_manager()
    try:
        task = await sm.request_task_cancellation(task_uid)
    except TaskException as ex:
        raise HTTPException(status_code=409, detail=str(ex)) from ex
    if task is None:
        raise HTTPException(status_code=404, detail="Task not found")
    cancellations_requested.add(1, {"queue": task.queue, "task": task.name})
    return {"message": "Cancellation request sent", "task": task.summarized()}


class BulkCancelRequest(BaseModel):
    """Request body for bulk task cancellation."""

    task_ids: list[str] = Field(description="List of task IDs to cancel.")


@app.post("/tasks/cancel")
async def cancel_tasks(request: BulkCancelRequest) -> dict[str, Any]:
    """Cancel multiple tasks by publishing to each task's cancellation channel."""
    logger.info("Requesting cancellation for %d tasks", len(request.task_ids))
    sm = db.get_state_manager()

    async def _cancel_one(task_id_str: str) -> dict[str, Any]:
        try:
            task_uid: ULID = ULID.from_str(task_id_str)
        except ValueError:
            return {"task_id": task_id_str, "status": "error", "detail": f"Invalid task_id: {task_id_str!r}"}
        try:
            task = await sm.request_task_cancellation(task_uid)
        except TaskException as ex:
            return {"task_id": task_id_str, "status": "error", "detail": str(ex)}
        if task is None:
            return {"task_id": task_id_str, "status": "not_found"}
        cancellations_requested.add(1, {"queue": task.queue, "task": task.name})
        return {"task_id": task_id_str, "status": "cancellation_requested"}

    results = list(await asyncio.gather(*(_cancel_one(tid) for tid in request.task_ids)))
    return {"results": results}


@app.get("/task-list")
async def get_task_list(filter_query: Annotated[TaskPagination, Query()]) -> dict[str, Any]:
    """Retrieve the list of all tasks."""
    logger.info("Getting all tasks")
    tasks = await db.get_task_adapter().get_all_tasks(filter_query)
    return {"tasks": tasks}


@app.get("/queues/{role}")
async def get_queues(role: str) -> dict[str, Any]:
    """Retrieve the list of all queues for a given role."""
    logger.info("Getting all queues for role %s", role)
    queues = await db.get_state_manager().get_queues(role)
    return {"queues": sorted(queues)}


@app.post("/queues/{role}")
async def set_queues(role: str, queues: list[str]) -> dict[str, Any]:
    """Set the list of all queues for a given role."""
    logger.info("Setting all queues for role %s", role)
    sm = db.get_state_manager()
    await _require_queues_exist(queues, sm)
    await sm.save_role(role, set(queues))
    return {"message": "Queues set successfully"}


@app.get("/queues")
async def get_all_queues() -> dict[str, Any]:
    """Retrieve the list of all queues."""
    logger.info("Getting all queues")
    queues = await db.get_state_manager().get_all_queues()
    return {"queues": queues}


@app.post("/queues", status_code=201)
async def create_queue(queue_config: QueueConfig) -> dict[str, Any]:
    """
    Create a new queue with its configuration. Returns 409 if the queue already exists.

    The response carries a ``warning`` when no role holds the queue yet: until one does,
    nothing polls it.
    """
    sm = db.get_state_manager()
    created = await sm.create_queue_config(queue_config)
    if not created:
        raise HTTPException(status_code=409, detail=f"Queue '{queue_config.name}' already exists.")
    return _with_unpolled_warning(
        {"message": "Queue created successfully", "queue": queue_config.model_dump(mode="json")},
        await sm.unpolled_queue_warning(queue_config.name),
    )


def _with_unpolled_warning(body: dict[str, Any], warning: str | None) -> dict[str, Any]:
    if warning is not None:
        body["warning"] = warning
    return body


@app.get("/queues/{queue_name}/config")
async def get_queue_config(queue_name: str) -> dict[str, Any]:
    """Retrieve the configuration for a specific queue."""
    sm = db.get_state_manager()
    # Served from this process's cache, so poll (throttled) before answering: another
    # Manager replica may have edited this queue since we last read it.
    await sm.refresh_config_if_stale()
    config = await sm.get_queue_config(queue_name)
    if config is None:
        raise HTTPException(status_code=404, detail=f"Queue '{queue_name}' not found.")
    return {"queue": config.model_dump(mode="json")}


@app.put("/queues/{queue_name}")
async def update_queue(
    queue_name: Annotated[str, Path(pattern=QUEUE_NAME_PATTERN)],
    queue_config: QueueConfig,
) -> dict[str, Any]:
    """
    Create or update the configuration for a queue.

    The path name is the one that is saved, but the body's ``name`` is still validated
    against QUEUE_NAME_PATTERN by ``QueueConfig`` -- an unparseable name in the body is a
    422 even though the value is then discarded. The response carries a ``warning`` when
    no role holds the queue.
    """
    # Assigning to .name bypasses QueueConfig's field validator (pydantic does not
    # validate on assignment), so the path parameter carries the pattern itself.
    queue_config.name = queue_name
    sm = db.get_state_manager()
    await sm.save_queue_config(queue_config)
    return _with_unpolled_warning(
        {"message": "Queue updated successfully", "queue": queue_config.model_dump(mode="json")},
        await sm.unpolled_queue_warning(queue_name),
    )


@app.delete("/queues/{queue_name}", status_code=200)
async def delete_queue(queue_name: str, force: bool = False) -> dict[str, Any]:
    """
    Delete a queue and remove it from all roles. Returns 404 if the queue does not exist.

    Returns 409 while the queue still has queued, running or scheduled tasks, which the
    delete would strand; ``?force=true`` deletes anyway. Dead-lettered tasks are not
    checked. The check and the delete are separate steps, so work arriving in between
    is not caught: stop submitting to the queue first.
    """
    sm = db.get_state_manager()
    all_queues = await sm.get_all_queues()
    if queue_name not in all_queues:
        raise HTTPException(status_code=404, detail=f"Queue '{queue_name}' not found.")
    if not force and (remaining := await sm.queue_work_remaining(queue_name)):
        raise HTTPException(
            status_code=409,
            detail=(
                f"Queue '{queue_name}' still has {', '.join(remaining)} tasks, which deleting it "
                "would strand. Drain it first (pause it, let workers finish, wait out its retries), "
                "or pass ?force=true."
            ),
        )
    await sm.delete_queue(queue_name)
    return {"message": f"Queue '{queue_name}' deleted successfully."}


class DLQFilter(BaseModel):
    """Filter criteria for searching the dead letter queue."""

    queue: str | None = Field(default=None, description="Filter by queue name.")
    task_name: str | None = Field(default=None, description="Filter by task name.")
    task_version: int | None = Field(default=None, description="Filter by task version.")
    limit: int = Field(default=100, gt=0, le=1000, description="Maximum number of entries to return.")


@app.get("/dead-letter-queue")
async def get_dead_letter_queue(filter_query: Annotated[DLQFilter, Query()]) -> dict[str, Any]:
    """
    Search the dead letter queue.

    Returns tasks that have exhausted retries or been permanently failed, optionally
    filtered by queue, task name, or version. Results include the task summary and
    the most recent error message.
    """
    sm = db.get_state_manager()
    tasks = await sm.dead_queue.get_by_filter(
        queue=filter_query.queue,
        task_name=filter_query.task_name,
        task_version=filter_query.task_version,
        limit=filter_query.limit,
    )
    return {"tasks": [t.summarized() for t in tasks]}


@app.get("/dead-letter-queue/{task_id}/history")
async def get_dlq_task_history(task_id: str) -> dict[str, Any]:
    """
    Retrieve the full failure history for a dead-lettered task.

    Returns every recorded failure event for the task in chronological order,
    including the retry attempt number, timestamp, and error message for each failure.
    """
    sm = db.get_state_manager()
    history = await sm.dead_queue.get_history(task_id)
    return {"task_id": task_id, "history": history}


class DLQResubmitRequest(BaseModel):
    """
    Filter criteria for bulk resubmission from the dead letter queue.

    Provide either `task_ids` for an explicit list, or one or more of `queue`,
    `task_name`, and `task_version` to select by filter. At least one field
    must be set to prevent accidentally resubmitting the entire queue.
    """

    task_ids: list[str] | None = Field(default=None, description="Explicit list of task IDs to resubmit.")
    queue: str | None = Field(default=None, description="Resubmit only tasks from this queue.")
    task_name: str | None = Field(default=None, description="Resubmit only tasks with this name.")
    task_version: int | None = Field(default=None, description="Resubmit only tasks with this version.")
    reset_retry_count: bool = Field(default=True, description="Reset retry_attempt to 0 before resubmitting.")
    limit: int = Field(
        default=100, gt=0, le=1000, description="Maximum number of tasks to resubmit (filter mode only)."
    )


class DLQRemoveRequest(BaseModel):
    """Request body for bulk removal from the dead letter queue."""

    task_ids: list[str] = Field(description="List of task IDs to remove.")


@app.delete("/dead-letter-queue")
async def remove_from_dlq(request: DLQRemoveRequest) -> dict[str, Any]:
    """Bulk remove tasks from the dead letter queue by task ID."""
    sm = db.get_state_manager()
    await sm.dead_queue.remove_many(request.task_ids)
    return {"removed": len(request.task_ids), "task_ids": request.task_ids}


@app.post("/dead-letter-queue/resubmit")
async def resubmit_from_dlq(request: DLQResubmitRequest) -> dict[str, Any]:
    """Bulk resubmit tasks from the dead letter queue back into their active queues."""
    sm = db.get_state_manager()

    if request.task_ids is not None:
        tasks = await sm.dead_queue.get_by_ids(request.task_ids)
    elif request.queue or request.task_name or request.task_version is not None:
        tasks = await sm.dead_queue.get_by_filter(
            queue=request.queue,
            task_name=request.task_name,
            task_version=request.task_version,
            limit=request.limit,
        )
    else:
        raise HTTPException(
            status_code=400,
            detail="Provide task_ids or at least one of: queue, task_name, task_version.",
        )

    resubmitted = await sm.resubmit_dead_tasks(tasks, reset_retry_count=request.reset_retry_count)
    return {
        "resubmitted": len(resubmitted),
        "tasks": [t.summarized() for t in resubmitted],
    }


@app.get("/active-tasks")
async def get_active_tasks(queue: str | None = None) -> dict[str, Any]:
    """Retrieve tasks currently being executed (those with an active heartbeat record)."""
    sm = db.get_state_manager()
    if queue:
        queues: set[str] = {queue}
    else:
        queues = set(await sm.get_all_queues())
    tasks = await sm.get_active_tasks(queues)
    return {"tasks": [t.summarized() for t in tasks]}


@app.get("/scheduled-tasks")
async def get_scheduled_tasks(filter_query: Annotated[TaskPagination, Query()]) -> dict[str, Any]:
    """Retrieve scheduled tasks filtered by queue, and optionally by task name or version."""
    sm = db.get_state_manager()
    pairs = await sm.task_scheduler.get_by_filter(
        queue=filter_query.queue,
        task_name=filter_query.task_name,
        task_version=filter_query.task_version,
        limit=filter_query.limit,
        start_after=str(filter_query.start) if filter_query.start else None,
    )
    summaries = [{**t.summarized(), "scheduled_at": run_at.isoformat()} for t, run_at in pairs]
    return {"tasks": summaries}


def _parse_ulid(raw: str, field_name: str = "id") -> ULID:
    try:
        return ULID.from_str(raw)
    except ValueError as ex:
        raise HTTPException(status_code=400, detail=f"Invalid {field_name}: {raw!r}") from ex


def _require_registered_task(name: str, version: int) -> None:
    if not registry.get_task_config(name, version):
        raise HTTPException(
            status_code=400,
            detail=f"Unknown task '{name}@{version}'. Register it with @register_task (or an app's @app.task) before submitting.",
        )


def _validate_spec_against_registry(spec: DAGTaskSpec) -> None:
    """Validate a serialised spec subtree -- used for router candidates and fan-out arms."""
    seen: set[str] = set()
    worklist: list[DAGTaskSpec] = [spec]
    while worklist:
        current = worklist.pop()
        if str(current.id) in seen:
            continue
        seen.add(str(current.id))
        _require_registered_task(current.name, current.version)
        for cb in current.dag_callbacks:
            if isinstance(cb, RouterCallback):
                _validate_router_against_registry(cb.router)
            elif isinstance(cb, DynamicFanOutCallback):
                if cb.arm_router is not None:
                    _validate_router_against_registry(cb.arm_router)
                elif cb.arm_root is not None:
                    worklist.append(cb.arm_root)
                worklist.append(cb.collector)
            else:
                worklist.append(cb.task)


def _validate_router_against_registry(router: RouterSpec) -> None:
    if not registry.get_router_config(router.router, router.version):
        raise HTTPException(
            status_code=400,
            detail=(
                f"Unknown router '{router.router}@{router.version}'. "
                "Register it with @register_router (or an app's @app.router) before submitting."
            ),
        )
    for candidate in router.candidates:
        _validate_spec_against_registry(candidate)


def _validate_dag_against_registry(roots: list[Any]) -> None:
    """Walk all reachable nodes (not just roots) and validate each against the registry."""
    visited: set[int] = set()
    worklist: list[Any] = list(roots)
    while worklist:
        node = worklist.pop()
        if id(node) in visited:
            continue
        visited.add(id(node))
        _require_registered_task(node._name, node._version)
        for successor, _ in node._successors:
            worklist.append(successor)
        # Declarative fan-outs and routers hang off the builder as serialised
        # specs rather than DAGNode successors, so walk them separately.
        for fanout_cb in node._fanout_callbacks:
            if fanout_cb.arm_router is not None:
                _validate_router_against_registry(fanout_cb.arm_router)
            elif fanout_cb.arm_root is not None:
                _validate_spec_against_registry(fanout_cb.arm_root)
            _validate_spec_against_registry(fanout_cb.collector)
        for router_cb in node._router_callbacks:
            _validate_router_against_registry(router_cb.router)


async def _require_role(role_name: str, sm: StateManager) -> None:
    all_roles = await sm.get_all_roles()
    if role_name not in all_roles:
        raise HTTPException(status_code=404, detail=f"Role '{role_name}' not found.")


async def _require_queues_exist(queues: list[str], sm: StateManager) -> None:
    all_queues = set(await sm.get_all_queues())
    invalid = [q for q in queues if q not in all_queues]
    if invalid:
        raise HTTPException(status_code=400, detail=f"Unknown queues: {invalid}")


@app.get("/roles")
async def get_all_roles() -> dict[str, Any]:
    """Retrieve the list of all roles."""
    logger.info("Getting all roles")
    roles = await db.get_state_manager().get_all_roles()
    return {"roles": roles}


class RoleRequest(BaseModel):
    """Request body for creating a role."""

    name: str = Field(description="Role name.")
    queues: list[str] = Field(description="Queues assigned to this role.")


@app.post("/roles", status_code=201)
async def create_role(role: RoleRequest) -> dict[str, Any]:
    """Create a new role with an initial set of queues. Returns 409 if the role already exists."""
    sm = db.get_state_manager()
    await _require_queues_exist(role.queues, sm)
    created = await sm.create_role(role.name, set(role.queues))
    if not created:
        raise HTTPException(status_code=409, detail=f"Role '{role.name}' already exists.")
    return {"message": "Role created successfully", "role": role.name, "queues": sorted(role.queues)}


@app.get("/roles/{role_name}")
async def get_role(role_name: str) -> dict[str, Any]:
    """Retrieve the queues assigned to a specific role."""
    sm = db.get_state_manager()
    await _require_role(role_name, sm)
    queues = await sm.get_queues(role_name)
    return {"role": role_name, "queues": sorted(queues)}


@app.put("/roles/{role_name}")
async def update_role(role_name: str, queues: list[str]) -> dict[str, Any]:
    """Replace the queue list for a role. Returns 404 if the role does not exist."""
    sm = db.get_state_manager()
    await _require_role(role_name, sm)
    await _require_queues_exist(queues, sm)
    await sm.save_role(role_name, set(queues))
    return {"message": "Role updated successfully", "role": role_name, "queues": sorted(queues)}


@app.delete("/roles/{role_name}", status_code=200)
async def delete_role(role_name: str) -> dict[str, Any]:
    """Delete a role. Queue configs are preserved. Returns 404 if the role does not exist."""
    sm = db.get_state_manager()
    await _require_role(role_name, sm)
    await sm.delete_role(role_name)
    return {"message": f"Role '{role_name}' deleted successfully."}


@app.post("/roles/{role_name}/refresh", status_code=200)
async def refresh_role(role_name: str) -> dict[str, Any]:
    """Bump the refresh tag for a role, causing workers to reload their queue list on the next poll."""
    sm = db.get_state_manager()
    await _require_role(role_name, sm)
    new_tag = await sm.bump_refresh_tag(role_name)
    return {"role": role_name, "refresh_tag": new_tag}


# ── DAG submission ─────────────────────────────────────────────────────────────


class SubmitDAGRequest(BaseModel):
    """Request body for ad-hoc DAG submission from a mermaid diagram."""

    diagram: str = Field(description="Mermaid flowchart text describing the DAG.")
    name: str | None = Field(
        default=None,
        description="Human-readable name for this DAG run. Defaults to the generated dag_run_id if omitted.",
    )


@app.post("/submit-dag")
async def submit_dag(request: SubmitDAGRequest) -> dict[str, Any]:
    """
    Submit an ad-hoc DAG defined as a mermaid flowchart.

    Parses the diagram, assigns ULIDs to each node, initialises fan-in Redis
    sets, and enqueues all root tasks.  Returns the IDs of the submitted root
    tasks.

    Returns 400 for a DAG naming a queue that does not exist, and for a DAG with
    several roots when any root's queue is rate-limited
    (the limit could admit some roots and reject the rest), and 429 when a single
    root is rejected by its queue's rate limit; nothing is submitted in either case.
    """
    try:
        roots = parse_mermaid_dag(request.diagram)
    except (MermaidParseError, FanInCardinalityError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    _validate_dag_against_registry(roots)

    # Generated here (rather than left to StateManager.submit_dag's internal default)
    # so an omitted name can default to this exact ID.
    dag_run_id = ULID()
    name = request.name or str(dag_run_id)

    sm = db.get_state_manager()
    try:
        dag_run_id, submitted = await sm.submit_dag(*roots, name=name, dag_run_id=dag_run_id)
    except (RateLimitedMultiRootDAGError, UnknownQueueError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except TaskRateLimitedError as exc:
        raise HTTPException(status_code=429, detail=str(exc)) from exc
    return {"dag_run_id": str(dag_run_id), "root_task_ids": [str(t.id) for t in submitted]}


# ── Cron DAG CRUD ──────────────────────────────────────────────────────────────


class CronDAGRequest(BaseModel):
    """Request body for creating or updating a cron-scheduled DAG."""

    name: str = Field(description="Human-readable name for the cron entry.")
    cron_expr: str = Field(description="Standard 5-field cron expression (e.g. '0 6 * * *').")
    diagram: str = Field(description="Mermaid flowchart text describing the DAG.")
    enabled: bool = Field(default=True, description="Whether the entry fires on schedule.")
    concurrency_policy: ConcurrencyPolicy = Field(
        default=ConcurrencyPolicy.ALWAYS,
        description="What to do when a new run fires while the previous one is still active.",
    )


def _cron_dag_to_dict(entry: CronDAGEntry, next_run_at: dt.datetime | None) -> dict[str, Any]:
    return {
        "id": str(entry.id),
        "name": entry.name,
        "cron_expr": entry.cron_expr,
        "diagram": dag_spec_to_mermaid(entry.dag_spec),
        "enabled": entry.enabled,
        "concurrency_policy": entry.concurrency_policy.value,
        "created_at": entry.created_at.isoformat(),
        "next_run_at": next_run_at.isoformat() if next_run_at else None,
    }


@app.post("/cron-dags", status_code=201)
async def create_cron_dag(request: CronDAGRequest) -> dict[str, Any]:
    """Create a new cron-scheduled DAG entry. Returns 400 if the diagram names a queue that does not exist."""
    if not croniter.is_valid(request.cron_expr):
        raise HTTPException(status_code=400, detail=f"Invalid cron expression: {request.cron_expr!r}")
    try:
        roots = parse_mermaid_dag(request.diagram)
    except (MermaidParseError, FanInCardinalityError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if len(roots) != 1:
        raise HTTPException(status_code=400, detail="Cron DAGs must have exactly one root node.")
    _validate_dag_against_registry(roots)

    dag_spec = roots[0].to_spec()
    sm = db.get_state_manager()
    try:
        await sm.check_dag_queues([dag_spec])
    except UnknownQueueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    entry = CronDAGEntry(
        name=request.name,
        cron_expr=request.cron_expr,
        dag_spec=dag_spec,
        enabled=request.enabled,
        concurrency_policy=request.concurrency_policy,
    )
    await sm.add_cron_dag(entry)
    next_run_at = await sm.cron_dag_scheduler.get_next_run_at(entry.id)
    return _cron_dag_to_dict(entry, next_run_at)


@app.get("/cron-dags")
async def list_cron_dags(offset: int = 0, limit: int = 50) -> dict[str, Any]:
    """List all cron-scheduled DAG entries ordered by next run time."""
    sm = db.get_state_manager()
    entries, total = await sm.cron_dag_scheduler.list(offset=offset, limit=limit)
    return {
        "total": total,
        "cron_dags": [_cron_dag_to_dict(entry, next_run_at) for entry, next_run_at in entries],
    }


@app.get("/cron-dags/{cron_id}")
async def get_cron_dag(cron_id: str) -> dict[str, Any]:
    """Retrieve a single cron-scheduled DAG entry by ID."""
    uid = _parse_ulid(cron_id, "cron_id")
    sm = db.get_state_manager()
    entry = await sm.cron_dag_scheduler.get(uid)
    if entry is None:
        raise HTTPException(status_code=404, detail=f"Cron DAG '{cron_id}' not found.")
    next_run_at = await sm.cron_dag_scheduler.get_next_run_at(uid)
    return _cron_dag_to_dict(entry, next_run_at)


@app.put("/cron-dags/{cron_id}")
async def update_cron_dag(cron_id: str, request: CronDAGRequest) -> dict[str, Any]:
    """
    Replace the diagram and settings for a cron-scheduled DAG entry.

    The entry ``id`` and ``created_at`` are preserved; the schedule is reset
    to the next occurrence of the (possibly updated) cron expression.
    """
    uid = _parse_ulid(cron_id, "cron_id")
    sm = db.get_state_manager()
    existing = await sm.cron_dag_scheduler.get(uid)
    if existing is None:
        raise HTTPException(status_code=404, detail=f"Cron DAG '{cron_id}' not found.")
    if not croniter.is_valid(request.cron_expr):
        raise HTTPException(status_code=400, detail=f"Invalid cron expression: {request.cron_expr!r}")
    try:
        roots = parse_mermaid_dag(request.diagram)
    except (MermaidParseError, FanInCardinalityError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if len(roots) != 1:
        raise HTTPException(status_code=400, detail="Cron DAGs must have exactly one root node.")
    _validate_dag_against_registry(roots)

    dag_spec = roots[0].to_spec()
    try:
        await sm.check_dag_queues([dag_spec])
    except UnknownQueueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    updated = CronDAGEntry(
        id=existing.id,
        name=request.name,
        cron_expr=request.cron_expr,
        dag_spec=dag_spec,
        enabled=request.enabled,
        concurrency_policy=request.concurrency_policy,
        created_at=existing.created_at,
    )
    await sm.add_cron_dag(updated)
    next_run_at = await sm.cron_dag_scheduler.get_next_run_at(uid)
    return _cron_dag_to_dict(updated, next_run_at)


@app.delete("/cron-dags/{cron_id}", status_code=200)
async def delete_cron_dag(cron_id: str) -> dict[str, Any]:
    """Delete a cron-scheduled DAG entry. Returns 404 if not found."""
    uid = _parse_ulid(cron_id, "cron_id")
    sm = db.get_state_manager()
    entry = await sm.cron_dag_scheduler.get(uid)
    if entry is None:
        raise HTTPException(status_code=404, detail=f"Cron DAG '{cron_id}' not found.")
    await sm.remove_cron_dag(uid)
    return {"message": f"Cron DAG '{cron_id}' deleted successfully."}


# ── DAG run inspection ─────────────────────────────────────────────────────────


@app.get("/dags")
async def list_dags(pagination: Annotated[DAGRunPagination, Query()]) -> dict[str, Any]:
    """List all DAG runs ordered by submission time (oldest first)."""
    sm = db.get_state_manager()
    dag_runs, total = await sm.list_dag_runs(pagination)
    return {
        "total": total,
        "dags": [
            {
                "dag_run_id": str(run.dag_run_id),
                "name": run.name,
                "status": run.status.value,
                "submitted_at": run.submitted_at.isoformat(),
            }
            for run in dag_runs
        ],
    }


@app.get("/dags/{dag_run_id}")
async def get_dag(dag_run_id: str) -> dict[str, Any]:
    """Get details of a single DAG run including the IDs of all tasks within it."""
    uid = _parse_ulid(dag_run_id, "dag_run_id")
    sm = db.get_state_manager()
    result = await sm.get_dag_run(uid)
    if result is None:
        raise HTTPException(status_code=404, detail=f"DAG run '{dag_run_id}' not found.")
    return {
        "dag_run_id": str(result.dag_run_id),
        "name": result.name,
        "status": result.status.value,
        "submitted_at": result.submitted_at.isoformat(),
        "task_ids": [str(t) for t in result.task_ids],
    }


@app.post("/dags/{dag_run_id}/cancel")
async def cancel_dag(dag_run_id: str, verbose: bool = False) -> dict[str, Any]:
    """
    Cancel every non-terminal task in a DAG run.

    SCHEDULED/SUBMITTED tasks are cancelled immediately; STARTED tasks are signalled
    via a single DAG-wide pub/sub broadcast rather than one message per task. Pass
    ``?verbose=true`` for a per-task breakdown; the default response is a fixed-size
    aggregate summary regardless of run size.
    """
    uid = _parse_ulid(dag_run_id, "dag_run_id")
    logger.info("Requesting cancellation for DAG run %s", dag_run_id)
    sm = db.get_state_manager()
    result = await sm.request_dag_cancellation(uid)
    if result is None:
        raise HTTPException(status_code=404, detail=f"DAG run '{dag_run_id}' not found.")
    response: dict[str, Any] = {
        "dag_run_id": str(result.dag_run_id),
        "already_terminal": result.already_terminal,
        "cancelled_immediately": result.cancelled_immediately,
        "signalled_running": result.signalled_running,
    }
    if verbose:
        response["tasks"] = [{"task_id": str(t.task_id), "status": t.status} for t in result.tasks]
    return response


@app.get("/dags/{dag_run_id}/resume-check")
async def check_dag_resumable(dag_run_id: str) -> dict[str, Any]:
    """
    Read-only check for whether a DAG run can currently be resumed.

    No side effects -- safe to poll for driving a "Resume" button's enabled state.
    """
    uid = _parse_ulid(dag_run_id, "dag_run_id")
    sm = db.get_state_manager()
    result = await sm.can_resume_dag_run(uid)
    return {
        "dag_run_id": str(result.dag_run_id),
        "resumable": result.resumable,
        "reason": result.reason,
        "stuck_task_ids": [str(t) for t in result.stuck_task_ids],
    }


@app.post("/dags/{dag_run_id}/resume")
async def resume_dag(dag_run_id: str) -> dict[str, Any]:
    """
    Retry every stuck task in a DAG run from its stored parameters.

    Stuck means FAILED, STALLED, CANCELLED, DROPPED or CONTINUATION_FAILED. A
    CONTINUATION_FAILED task's function is not run again: the worker redoes only its
    post-processing, from its stored results.

    Requires the run's task history, DAG run index, and (if the run uses fan-in)
    fan-in tracking to not have been expunged by Cleaner age-based cleanup or fan-in
    TTL expiry -- see GET /dags/{dag_run_id}/resume-check and
    docs/interacting-with-dags.md for what each unresumable reason means.
    """
    uid = _parse_ulid(dag_run_id, "dag_run_id")
    logger.info("Requesting resume for DAG run %s", dag_run_id)
    sm = db.get_state_manager()
    precheck = await sm.can_resume_dag_run(uid)
    if not precheck.resumable:
        if precheck.reason == DAGResumeReason.DAG_RUN_NOT_FOUND_OR_EXPIRED:
            raise HTTPException(status_code=404, detail=f"DAG run '{dag_run_id}' not found.")
        raise HTTPException(status_code=409, detail=precheck.reason)
    try:
        result = await sm.resume_dag_run(uid)
    except TaskException as ex:
        # Rare race: state changed between the precheck above and resume_dag_run's
        # own internal re-check (e.g. the run's history expired in between).
        raise HTTPException(status_code=409, detail=str(ex)) from ex
    return {
        "dag_run_id": str(result.dag_run_id),
        "resumed_task_ids": [str(t) for t in result.resumed_task_ids],
    }
