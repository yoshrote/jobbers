import datetime as dt
import logging
import types
from collections.abc import Callable
from enum import StrEnum
from typing import TYPE_CHECKING, Annotated, Any, Self, get_args, get_origin, get_type_hints

from pydantic import BaseModel, Field, FieldSerializationInfo, PrivateAttr, TypeAdapter, field_serializer
from pydantic.functional_validators import BeforeValidator
from ulid import ULID

from jobbers.models.task_shutdown_policy import TaskShutdownPolicy
from jobbers.utils.di import get_injected_param_names

from .dag import (
    DAGCallback,
    DAGTaskSpec,
    DynamicFanOutCallback,
    FanInCallback,
    SimpleCallback,
    StoredFanOut,
    TaskResult,
)
from .task_config import DeadLetterPolicy, TaskConfig
from .task_status import TaskStatus

if TYPE_CHECKING:
    from jobbers.models.dag import DynamicFanOut
    from jobbers.protocols import TaskStateProtocol

_dag_callback_adapter: TypeAdapter[list[DAGCallback]] = TypeAdapter(list[DAGCallback])

logger = logging.getLogger(__name__)


def _parse_timestamp(v: object) -> dt.datetime | None:
    if v is None or isinstance(v, dt.datetime):
        return v
    if isinstance(v, (int, float)):
        return dt.datetime.fromtimestamp(v, dt.UTC)
    if isinstance(v, str):
        return dt.datetime.fromisoformat(v)
    raise ValueError(f"Cannot parse timestamp: {v!r}")


def _parse_ulid(v: object) -> ULID | None:
    if v is None or isinstance(v, ULID):
        return v
    if isinstance(v, str):
        return ULID.from_str(v)
    if isinstance(v, (bytes, bytearray)):
        return ULID.from_bytes(bytes(v))
    raise ValueError(f"Cannot parse ULID: {v!r}")


Timestamp = Annotated[dt.datetime | None, BeforeValidator(_parse_timestamp)]
ULIDField = Annotated[ULID, BeforeValidator(_parse_ulid)]
OptionalULIDField = Annotated[ULID | None, BeforeValidator(_parse_ulid)]


class TaskAlreadyExistsError(Exception):
    """
    Raised by a submit adapter, having written nothing, when the task it was asked to create exists.

    Creating a task never overwrites one: a resubmit of a stored id (a client retrying a
    request, or reusing an id) leaves the stored task exactly as it is.
    """

    def __init__(self, task_id: ULID) -> None:
        super().__init__(f"Task {task_id} already exists.")
        self.task_id = task_id


class Task(BaseModel):
    """A task to be executed."""

    id: ULID
    # task mapping fields
    name: str
    # The queue this task runs on. Named directly by the author/submitter/router
    # and frozen at first submit -- retries and scheduler dispatch reuse it.
    queue: str = "default"
    version: int = 0
    parameters: dict[Any, Any] = {}
    results: dict[Any, Any] = {}
    errors: list[str] = []
    # status fields
    retry_attempt: int = 0  # Number of times this task has been retried
    status: TaskStatus = Field(default=TaskStatus.UNSUBMITTED)
    submitted_at: Timestamp = None
    retried_at: Timestamp = None
    started_at: Timestamp = None
    heartbeat_at: Timestamp = None
    completed_at: Timestamp = None

    task_config: TaskConfig | None = Field(default=None, exclude=True)
    # Copies of the registered TaskConfig's values, stored with the task so a process that
    # never imports the task module can still act on them: the Cleaner's stall detection
    # reads both. The registration stays the source of truth; attach_config() refreshes
    # the copies whenever a config is attached (validation at submit, and the worker at
    # the start of every attempt), so a STARTED task always carries the values of the
    # code that is running it.
    max_heartbeat_interval: dt.timedelta | None = None
    dead_letter_policy: DeadLetterPolicy = DeadLetterPolicy.NONE
    dag_callbacks: list[DAGCallback] = Field(default_factory=list)
    # Immediate parent task IDs — empty for root tasks, one entry for simple-chain
    # and dynamic fan-out children, many entries for fan-in collectors.
    parent_ids: list[ULIDField] = Field(default_factory=list)
    # Set on cron-dispatched root tasks so the worker can clear the active-run key on completion.
    cron_id: OptionalULIDField = Field(default=None)
    # Shared across every task in a DAG run; None for standalone tasks.
    # Generated once at submission time (submit_dag / dispatch_cron_dag) and propagated to all
    # descendants via generate_callbacks and _handle_dynamic_fanout.
    dag_run_id: OptionalULIDField = Field(default=None)
    # Human-readable name of the DAG run, set once alongside dag_run_id by whichever call
    # site mints it (StateManager.submit_dag, StateManager._dispatch_cron_dag_locked,
    # TaskProcessor._handle_dynamic_fanout's self-started-run case) and propagated unchanged
    # to every descendant the same way dag_run_id is. Always resolved to a concrete
    # non-empty string by that call site — never left as a bare None. Non-None whenever
    # dag_run_id is non-None.
    dag_run_name: str | None = Field(default=None)
    # The fan-out arm instance this task belongs to; None at the top level of a run. Minted
    # once per arm instance when a fan-out dispatches and inherited by every task that
    # instance spawns -- chain successors, router choices, router placeholders --
    # exactly the way dag_run_id is. The instance is finished when no task in it is still
    # pending, which is what a fan-out's collector waits on (see TaskStateProtocol's scope
    # operations).
    scope_id: OptionalULIDField = Field(default=None)
    # Set with CONTINUATION_FAILED: the function succeeded, but post-processing did not
    # finish. It stays set when a resume or DLQ resubmit puts the task back to SUBMITTED,
    # which is how the worker knows to skip the function and redo only the
    # post-processing, from the stored results. Cleared once post-processing succeeds.
    continuation_pending: bool = False
    # The fan-out the function returned (TaskResult.fanout), stored only while
    # continuation_pending is set, so the redo can dispatch it.
    pending_fanout: StoredFanOut | None = None

    @field_serializer("id", when_used="json")
    def serialize_id(self, value: ULID) -> str:
        return str(value)

    @field_serializer("submitted_at", "retried_at", "started_at", "heartbeat_at", "completed_at")
    def serialize_timestamp(
        self, value: dt.datetime | None, info: FieldSerializationInfo
    ) -> float | str | dt.datetime | None:
        if value is None:
            return None
        mode = (info.context or {}).get("mode")
        if mode == "msgpack":
            return value  # msgpack ExtType(1) handles datetime → binary
        if mode == "redis_json":
            return value.timestamp()  # float for RediSearch NumericField
        return value.isoformat()  # ISO string for SQL columns and API responses

    @field_serializer("max_heartbeat_interval")
    def serialize_interval(self, value: dt.timedelta | None) -> float | None:
        # Seconds, in every mode: msgpack has no timedelta type, and a number reads the
        # same in JSON, SQL and API responses. Pydantic parses it back to a timedelta.
        return None if value is None else value.total_seconds()

    @field_serializer("cron_id", "dag_run_id", "scope_id")
    def serialize_optional_ulid(self, value: ULID | None, info: FieldSerializationInfo) -> ULID | str | None:
        if value is None:
            return None
        if (info.context or {}).get("mode") == "msgpack":
            return value  # msgpack ExtType(3) handles ULID → binary
        return str(value)

    @field_serializer("parent_ids")
    def serialize_parent_ids(self, value: list[ULID], info: FieldSerializationInfo) -> list[ULID] | list[str]:
        if (info.context or {}).get("mode") == "msgpack":
            return list(value)  # msgpack ExtType(3) handles each ULID → binary
        return [str(v) for v in value]

    @field_serializer("dag_callbacks")
    def serialize_dag_callbacks(self, value: list[DAGCallback]) -> list[dict[str, Any]]:
        return [cb.model_dump(mode="json") for cb in value]

    @field_serializer("pending_fanout")
    def serialize_pending_fanout(self, value: StoredFanOut | None) -> dict[str, Any] | None:
        return None if value is None else value.model_dump(mode="json")

    def valid_task_params(self) -> bool:
        if not self.task_config:
            # Safer to fail here than chance something funky downstream
            return True
        injected = get_injected_param_names(self.task_config.function)
        try:
            hints = get_type_hints(self.task_config.function, include_extras=True)
        except Exception:
            return True  # can't resolve hints — skip validation
        for param, hint in hints.items():
            # Skip the return type annotation
            if param == "return":
                continue
            # Skip parameters that are dependency-injected — never in task.parameters
            if param in injected:
                continue
            # Skip parameters not present in the submitted payload — they may
            # have defaults or be injected at execution time (e.g. parent_results).
            if param not in self.parameters:
                continue
            # Strip Annotated wrapper before isinstance (Annotated is not a valid isinstance target)
            raw_type = get_args(hint)[0] if get_origin(hint) is Annotated else hint
            # Parameterized generics (list[str], dict[str, int], ...) aren't valid isinstance
            # targets either -- fall back to their origin (list, dict, ...) for a shallow check.
            # X | Y unions ARE valid isinstance targets directly, so leave those alone.
            origin = get_origin(raw_type)
            check_type = origin if isinstance(origin, type) and origin is not types.UnionType else raw_type
            try:
                matches = isinstance(self.parameters[param], check_type)
            except TypeError:
                # Some hints (e.g. Literal[...], TypeVar) still aren't runtime-checkable even
                # after the above -- skip validation for this param rather than crash.
                continue
            if not matches:
                return False
        return True

    def shutdown(self) -> None:
        if self.task_config is None:
            return
        match self.task_config.on_shutdown:
            case TaskShutdownPolicy.CONTINUE:
                # NOOP: the worker never cancels CONTINUE-policy tasks on shutdown in
                # the first place (see worker_proc.main) — they simply keep running to
                # completion, so this handler only fires for CONTINUE in abnormal
                # (non-graceful) termination paths. STARTED is the correct state to
                # persist in that case — the task is still in flight.
                pass
            case TaskShutdownPolicy.STOP:
                self.set_status(TaskStatus.STALLED)
            case TaskShutdownPolicy.RESUBMIT:
                # SUBMITTED, not a retry via UNSUBMITTED: this must not bump
                # retry_attempt. TaskProcessor.handle_system_cancelled_task re-enqueues
                # the task via requeue_task() right after calling shutdown().
                self.set_status(TaskStatus.SUBMITTED)

    def attach_config(self, task_config: TaskConfig | None) -> None:
        """Attach the registered config and refresh the copies stored with the task."""
        self.task_config = task_config
        if task_config is not None:
            self.max_heartbeat_interval = task_config.max_heartbeat_interval
            self.dead_letter_policy = task_config.dead_letter_policy

    def should_retry(self) -> bool:
        if not self.task_config:
            # safer to fail here than chance something funky downstream
            return False
        return self.retry_attempt < self.task_config.max_retries

    def is_final_attempt(self) -> bool:
        """
        Return True when a failure of this attempt would not be retried.

        For a task that handles its own failure but wants to keep its retry policy: on an
        earlier attempt it re-raises (an exception in ``expected_exceptions``, so the
        attempt is retried), and only on the last one does it catch the error and return a
        result saying what happened. An exception outside ``expected_exceptions`` is never
        retried, whatever this returns.

        Called from the task function: ``get_current_task().is_final_attempt()``.
        """
        return not self.should_retry()

    def should_schedule(self) -> bool:
        """Return True if the retry should be delayed (SCHEDULED) rather than immediate (UNSUBMITTED)."""
        if not self.task_config:
            return False
        return self.task_config.retry_delay is not None

    def has_callbacks(self) -> bool:
        return bool(self.dag_callbacks)

    def _build_callback_task(
        self,
        spec: "DAGTaskSpec",
        parent_ids: list[ULID],
    ) -> "Self":
        return self.__class__(
            id=spec.id,
            name=spec.name,
            queue=spec.queue,
            version=spec.version,
            parameters=spec.parameters,
            dag_callbacks=spec.dag_callbacks,
            parent_ids=parent_ids,
            dag_run_id=self.dag_run_id,
            dag_run_name=self.dag_run_name,
            scope_id=self.scope_id,
        )

    async def generate_callbacks(self, ta: "TaskStateProtocol", *, redo: bool = False) -> list[Self]:
        """
        Generate tasks to submit after this task completes.

        For `SimpleCallback` entries the next task is created immediately with
        `parent_ids=[self.id]`.  For `FanInCallback` entries the task's ID is
        removed from the shared Redis set; the collector task is only returned
        once the set is empty (all predecessors have completed), and its
        `parent_ids` is populated from the permanent fan-in members set.

        Returns -1 from `fan_in_complete` when the ID was not a member (already
        processed or key expired); in that case the collector is not submitted -- unless
        *redo* is set (post-processing being redone after CONTINUATION_FAILED). Then the
        -1 may be this task's own report from the failed attempt, whose join submission
        was lost, so the join is returned if none of its predecessors is still pending.
        Submitting it leaves it alone if it was already submitted (``submit_tasks_batch``).

        A `FanInCallback` here is always an explicit join (`A --> J; B --> J`). A fan-out's
        collector is not reached this way: it waits on the fan-out's arm instances, and
        `TaskProcessor` submits it when the last one closes.
        """
        results: list[Self] = []
        for cb in self.dag_callbacks:
            match cb:
                case DynamicFanOutCallback():
                    # A fan-out is handled by TaskProcessor.post_process.
                    continue
                case SimpleCallback():
                    results.append(self._build_callback_task(cb.task, [self.id]))
                case FanInCallback():
                    if self.dag_run_id is None:
                        raise ValueError(
                            f"Task {self.id} has a FanInCallback (key={cb.fan_in_key!r}) but no "
                            "dag_run_id. Fan-in tracking is scoped per DAG run — submit via "
                            "submit_dag()/dispatch_cron_dag() or dynamic fan-out, which assign one."
                        )
                    remaining = await ta.fan_in_complete(self.dag_run_id, cb.fan_in_key, self.id)
                    if remaining == -1 and redo:
                        due = await ta.get_fan_in_remaining(self.dag_run_id, cb.fan_in_key)
                        remaining = 0 if due == 0 else -1
                    if remaining == 0:
                        # Sorted, so a collector's parents come in a stable order: ids are
                        # minted monotonically, at parse time for a static join and per
                        # arm in item order for a fan-out. The members set has no order.
                        member_ids = sorted(await ta.get_fan_in_members(self.dag_run_id, cb.fan_in_key))
                        results.append(self._build_callback_task(cb.task, member_ids))
                    elif remaining == -1:
                        logger.warning(
                            "fan_in_complete returned -1 for key %s task %s -- "
                            "ID was not a member (already processed or key expired); skipping collector.",
                            cb.fan_in_key,
                            self.id,
                        )
        return results

    def make_result(
        self,
        results: "dict[Any, Any] | None" = None,
        fanout: "DynamicFanOut | None" = None,
    ) -> "TaskResult":
        """
        Create a `TaskResult` with `parent_ids` pre-populated from this task's known parents.

        Use this instead of constructing `TaskResult` directly so that ancestry
        is tracked without requiring task authors to manage it:

        ```python
        task = get_current_task()
        return task.make_result(results={"count": n})
        ```
        """
        return TaskResult(results=results or {}, fanout=fanout, parent_ids=list(self.parent_ids))

    def summarized(self) -> dict[str, Any]:
        summary = self.model_dump(
            mode="json",
            include={
                "id",
                "name",
                "queue",
                "parameters",
                "status",
                "retry_attempt",
                "submitted_at",
            },
        )
        if self.errors:
            summary["last_error"] = self.errors[-1]
        return summary

    _adapter: "TaskStateProtocol | None" = PrivateAttr(default=None)

    async def heartbeat(self) -> None:
        if self._adapter is None:
            raise RuntimeError("Task adapter not injected — set task._adapter before running")
        self.heartbeat_at = dt.datetime.now(dt.UTC)
        await self._adapter.update_task_heartbeat(self)

    async def parent_results(self) -> dict[ULID, dict[Any, Any]]:
        """
        Fetch the results of this task's parent(s) using `parent_ids`.

        Returns a dict of ULID to dicts when
        there are multiple (fan-in collector), or `{}` for root tasks.

        A permanently-failed parent's `results` is `{}` -- the task function raised
        before returning anything. Use `parent_errors()` to see why a parent failed.
        """
        if not self.parent_ids:
            return {}
        if self._adapter is None:
            raise RuntimeError("Task adapter not injected — set task._adapter before running")
        tasks = await self._adapter.get_tasks_bulk(self.parent_ids)
        results_map = {t.id: t.results for t in tasks if t is not None}
        return results_map

    async def parent_errors(self) -> dict[ULID, list[str]]:
        """
        Fetch the error history of this task's parent(s) using `parent_ids`.

        A debugging aid. A parent is always ``COMPLETED`` by the time its child runs, so
        these are the errors of the parent's earlier attempts, the ones that were retried
        before it succeeded.
        """
        if not self.parent_ids:
            return {}
        if self._adapter is None:
            raise RuntimeError("Task adapter not injected — set task._adapter before running")
        tasks = await self._adapter.get_tasks_bulk(self.parent_ids)
        return {t.id: t.errors for t in tasks if t is not None}

    def set_status(self, status: TaskStatus) -> None:
        match status:
            case TaskStatus.STARTED:
                if not self.started_at:
                    self.started_at = dt.datetime.now(dt.UTC)
                else:
                    self.retried_at = dt.datetime.now(dt.UTC)
            case TaskStatus.SUBMITTED:
                self.submitted_at = dt.datetime.now(dt.UTC)
            case (
                TaskStatus.COMPLETED
                | TaskStatus.FAILED
                | TaskStatus.CANCELLED
                | TaskStatus.STALLED
                | TaskStatus.DROPPED
                | TaskStatus.CONTINUATION_FAILED
            ):
                self.completed_at = dt.datetime.now(dt.UTC)
            case TaskStatus.SCHEDULED | TaskStatus.UNSUBMITTED:
                self.retry_attempt += 1
        self.status = status


class PaginationOrder(StrEnum):
    "Supported fields to order task list by."

    SUBMITTED_AT = "submitted_at"
    TASK_ID = "task_id"


class TaskPagination(BaseModel):
    "Pagination details."

    queue: str = Field()
    limit: int = Field(default=10, gt=0, le=100)
    offset: int = Field(default=0, ge=0)
    start: ULID | None = Field(default=None)
    order_by: PaginationOrder = Field(default=PaginationOrder.SUBMITTED_AT)
    task_name: str | None = Field(default=None)
    task_version: int | None = Field(default=None)
    status: TaskStatus | None = Field(default=None)

    @field_serializer("start", when_used="json")
    def serialize_start(self, value: ULID | None) -> str | None:
        """Serialize ULID to string for JSON output."""
        return str(value) if value is not None else None


def stored_task_matches(
    current: Task | None, expected: TaskStatus | None, require: Callable[[Task], bool] | None = None
) -> bool:
    """
    Whether a compare-and-set on *expected* applies to the stored task *current*.

    ``expected`` None means "the task must not exist yet": the compare-and-set that
    creates a task (``StateManager.create_task``). Otherwise the stored task must exist,
    have that status, and pass *require* if one is given.
    """
    if expected is None:
        return current is None
    return current is not None and current.status == expected and (require is None or require(current))
