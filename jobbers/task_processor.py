import asyncio
import contextlib
import datetime as dt
import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Annotated, Any, get_args, get_origin, get_type_hints

from opentelemetry import metrics
from ulid import ULID

from jobbers.cancellation import CancelReason, StaleTaskCancelledError, UserCancellationError
from jobbers.constants import RERUN_ROUTER_TASK
from jobbers.context import _current_task as _current_task_cv
from jobbers.models.dag import (
    FANOUT_ITEMS_KEY,
    DAGNode,
    DAGTaskSpec,
    DynamicFanOut,
    DynamicFanOutCallback,
    FanInCallback,
    FanoutInit,
    FanoutInstance,
    FromParent,
    RouterCallback,
    RouterPlaceholderParams,
    RouterSpec,
    SimpleCallback,
    StoredFanOut,
    TaskResult,
    collect_fan_in_keys,
)
from jobbers.models.router import ROUTER_TARGET_NONE, RouterFailureReason, RouterMode, RouteTo
from jobbers.models.task import Task
from jobbers.models.task_shutdown_policy import TaskShutdownPolicy
from jobbers.models.task_status import TaskStatus
from jobbers.registry import get_router_config, get_task_config
from jobbers.state_manager import StateManager
from jobbers.utils.di import DependencyResolver
from jobbers.utils.di import Depends as _Depends

logger = logging.getLogger(__name__)


# The shortest wait between two heartbeat refreshes of a continuation redo (_keeping_alive).
_MIN_BEAT_SECONDS = 0.05


@dataclass
class _Attempt:
    """
    What ``TaskProcessor._running`` learned about an attempt.

    ``cancelled`` is set by a shutdown. ``outcome_lost`` is set by any outcome write that
    lost its compare-and-set (the Cleaner marked the task STALLED first), whichever
    coroutine made it: the attempt's own, or the cancellation monitor's. The stored
    STALLED then stands, and the attempt does no follow-on work.
    """

    cancelled: asyncio.CancelledError | None = None
    outcome_lost: bool = False
    # Set by the cancellation monitor when its CANCELLED write applied: the task was
    # cancelled before its own outcome was written.
    user_cancelled: bool = False


def _stored_to_fanout(stored: StoredFanOut | None) -> DynamicFanOut | None:
    """Rebuild the fan-out a task function returned from its stored form (``Task.pending_fanout``)."""
    if stored is None:
        return None
    return DynamicFanOut(
        arms=[_spec_to_dag_node(arm) for arm in stored.arms],
        collector=_spec_to_dag_node(stored.collector),
        fan_in_ttl=stored.fan_in_ttl,
    )


def _spec_to_dag_node(root: DAGTaskSpec) -> DAGNode:
    """
    Reconstruct a ``DAGNode`` builder tree from a ``DAGTaskSpec`` subtree.

    Walks all ``SimpleCallback`` and ``FanInCallback`` entries recursively,
    creates one ``DAGNode`` per spec (preserving its pre-assigned ULID), and
    wires them with ``.then()`` / ``DAGNode.merge()`` to match the original
    graph structure.  ``DynamicFanOutCallback`` and ``RouterCallback`` entries are
    reattached as-is (not recursed into) — nested declarative fan-outs and routers
    are driven by the processor when those tasks execute. Dropping them here is
    what made a router on a fan-out's collector vanish at runtime.
    """
    # First pass: collect every reachable spec and create a matching DAGNode.
    all_specs: dict[ULID, DAGTaskSpec] = {}
    all_nodes: dict[ULID, DAGNode] = {}

    def _collect(s: DAGTaskSpec) -> None:
        if s.id in all_specs:
            return
        all_specs[s.id] = s
        all_nodes[s.id] = DAGNode(
            s.name, queue=s.queue, version=s.version, parameters=dict(s.parameters), task_id=s.id
        )
        for cb in s.dag_callbacks:
            if isinstance(cb, (SimpleCallback, FanInCallback)):
                _collect(cb.task)

    _collect(root)

    # Second pass: wire edges, collecting fan-in predecessor groups.
    fan_in_preds: dict[ULID, list[DAGNode]] = {}
    for spec_id, spec in all_specs.items():
        node = all_nodes[spec_id]
        for cb in spec.dag_callbacks:
            if isinstance(cb, SimpleCallback):
                node.then(all_nodes[cb.task.id])
            elif isinstance(cb, FanInCallback):
                fan_in_preds.setdefault(cb.task.id, []).append(node)
            elif isinstance(cb, DynamicFanOutCallback):
                node.add_fanout_callback(cb)
            elif isinstance(cb, RouterCallback):
                node.add_router_callback(cb)

    for collector_id, preds in fan_in_preds.items():
        DAGNode.merge(*preds, into=all_nodes[collector_id])

    return all_nodes[root.id]


class RouterError(Exception):
    """
    A router was unregistered, raised, or made a selection that matched no single candidate.

    Subclasses carry *why*, because the right response differs. A router is a pure
    function of results that are already persisted, so re-running it on a timer fails
    identically -- only a deploy changes the outcome. The one exception is an
    unregistered router, which is genuinely transient mid-rolling-deploy: a different
    worker may have the router and succeed. ``retryable`` is what distinguishes the two.

    ``reason`` is the metric tag (see ``router_failures``) and is recorded on the
    placeholder so an operator can tell an unregistered-router spike during a deploy
    from a real logic bug.
    """

    reason: RouterFailureReason = RouterFailureReason.ROUTER_ERROR
    retryable = False


class UnknownRouterError(RouterError):
    """The router is not in this worker's registry -- possibly a rolling deploy in progress."""

    reason = RouterFailureReason.UNREGISTERED
    retryable = True


class RouterRaisedError(RouterError):
    """The router function itself raised."""

    reason = RouterFailureReason.RAISED


class NoCandidateMatchedError(RouterError):
    """The router's selection matched none of its declared candidates."""

    reason = RouterFailureReason.NO_CANDIDATE


class AmbiguousSelectionError(RouterError):
    """The router's selection matched more than one candidate."""

    reason = RouterFailureReason.AMBIGUOUS


class InvalidRouterReturnError(RouterError):
    """The router returned something that is not a task name, a RouteTo, or None."""

    reason = RouterFailureReason.INVALID_RETURN


meter = metrics.get_meter(__name__)
tasks_processed = meter.create_counter("tasks_processed", unit="1")
tasks_retried = meter.create_counter("tasks_retried", unit="1")
execution_time = meter.create_histogram("task_execution_time", unit="ms")
end_to_end_latency = meter.create_histogram("task_end_to_end_latency", unit="ms")
post_process_failures = meter.create_counter("post_process_failures", unit="1")
router_decisions = meter.create_counter("router_decisions", unit="1")
# Router failures get their own counter rather than sharing post_process_failures: a
# router failure is specifically a *routing* failure, worth separating from the generic
# bucket that also holds store errors and fan-in misconfiguration.
router_failures = meter.create_counter("router_failures", unit="1")
tasks_completed_after_stale = meter.create_counter("tasks_completed_after_stale", unit="1")
tasks_claim_lost = meter.create_counter("tasks_claim_lost", unit="1")
continuation_retries = meter.create_counter("continuation_retries", unit="1")

# A completed task's post-processing is retried inline this many times in all before the
# task is marked CONTINUATION_FAILED, waiting the matching delay (seconds) before each
# retry. Most such failures are a brief store error, which a resume would be overkill for.
CONTINUATION_ATTEMPTS = 3
CONTINUATION_RETRY_DELAYS: tuple[float, ...] = (0.2, 1.0)

_OMIT = object()  # sentinel: key legitimately absent — let the function's own Python default apply


def select_candidate(
    router: RouterSpec,
    results: dict[Any, Any],
    parent: Task,
    mode: RouterMode,
) -> DAGTaskSpec | None:
    """
    Run *router* over *results* and return the candidate spec it selects.

    Returns ``None`` when the router declines to route (returns ``None``) -- a decision,
    not a failure, and in per-item mode the documented way to drop an item.

    Raises a :class:`RouterError` subclass when the router is unregistered, raises, or
    names a selection that does not resolve to exactly one candidate.

    Module-level rather than a method because the ``jobbers__rerun_router`` system task
    re-runs the identical selection on a resume (see ``jobbers/system_tasks.py``); sharing
    one function is what stops the retry path and the inline path from diverging.
    """
    config = get_router_config(router.router, router.version)
    if config is None:
        raise UnknownRouterError(
            f"Unknown router '{router.router}@{router.version}'. "
            "Register it with @register_router before submitting."
        )
    try:
        choice = config.function(results, **router.parameters)
    except Exception as exc:
        raise RouterRaisedError(f"Router '{router.router}' raised: {exc}") from exc

    if choice is None:
        router_decisions.add(1, {"router": router.router, "target": ROUTER_TARGET_NONE, "mode": mode})
        logger.debug("Router %s on task %s selected nothing.", router.router, parent.id)
        return None

    selector = RouteTo(choice) if isinstance(choice, str) else choice
    if not isinstance(selector, RouteTo):
        raise InvalidRouterReturnError(
            f"Router '{router.router}' returned {type(choice).__name__}; "
            "expected a task name, a RouteTo, or None"
        )

    matches = [
        c
        for c in router.candidates
        if c.name == selector.task
        and (selector.queue is None or c.queue == selector.queue)
        and (selector.version is None or c.version == selector.version)
    ]
    if not matches:
        raise NoCandidateMatchedError(
            f"Router '{router.router}' selected {selector!r}, which matches none of its "
            f"candidates: {[f'{c.name}@{c.version}:{c.queue}' for c in router.candidates]}"
        )
    if len(matches) > 1:
        raise AmbiguousSelectionError(
            f"Router '{router.router}' selected {selector!r}, which is ambiguous across "
            f"queues {sorted(c.queue for c in matches)}. Return RouteTo(task, queue=...) "
            "to say which one."
        )
    chosen = matches[0]
    router_decisions.add(
        1, {"router": router.router, "target": f"{chosen.name}:{chosen.queue}", "mode": mode}
    )
    return chosen


async def submit_router_choice(
    state_manager: "StateManager",
    parent: Task,
    router: RouterSpec,
    chosen: DAGTaskSpec,
    *,
    registrant: ULID,
    markers: Sequence[ULID] = (),
) -> Task | None:
    """
    Submit the candidate a router picked, initialising any fan-ins inside that branch.

    The selected candidate spec is used as-is, keeping its pre-assigned ULID so the live
    diagram lines up with the submitted task and so a re-run after a fix is idempotent --
    picking the same candidate writes the same task id.

    Shared by the inline path (``TaskProcessor._handle_router``) and the
    ``jobbers__rerun_router`` system task. *registrant* is the task the choice counts as a
    successor of in its arm scope: the parent inline, the re-running task on a resume.

    One ``StateManager.spawn``: a choice already submitted (by another attempt, or an
    earlier run of the rerun task) is left alone, and so are the joins inside its branch,
    which are initialised in the same transaction as the choice and only when it is
    created: re-initialising them would reset their counts under tasks already running.
    *markers* (the inline path passes the router's id) stop the spawn when one has a
    record: a router a placeholder stands for is that placeholder's to retry. Returns the
    task, or None if a marker stopped it.
    """
    task = parent._build_callback_task(chosen, [parent.id])
    # Fan-in sets inside the chosen branch are initialised with the choice rather than at
    # DAG submit time: the unchosen branches never run, so pre-populating their sets
    # would leave collectors waiting forever.
    fan_ins = collect_fan_in_keys(chosen)
    dag_run_id = task.dag_run_id
    if fan_ins and dag_run_id is None:
        raise RouterError(
            f"Router '{router.router}' selected a branch containing a fan-in but "
            f"task {parent.id} has no dag_run_id. Submit via submit_dag()."
        )
    spawned = await state_manager.spawn([task], registrant=registrant, markers=markers, fan_ins=fan_ins)
    return None if spawned is None else task


def build_router_placeholder(
    parent: Task,
    router: RouterSpec,
    exc: "RouterError",
    *,
    parent_is_terminal_on_decline: bool,
    fanout_callback: "DynamicFanOutCallback | None" = None,
) -> Task:
    """
    Build the task that stands in for a router node whose selection failed.

    It takes **the router node's own pre-assigned id**, not a fresh one. That is what lets
    the router's rhombus in the emitted diagram carry this task's state with no extra
    mapping, keeps a second failure of the same router an overwrite rather than a
    duplicate, and means the placeholder needs no diagram node of its own -- it *is* the
    router node.

    Status: always ``FAILED``. A router failure halts, which puts the run in
    ``stuck_statuses()`` and so makes it resumable: an operator fixes the router (or
    the data) and resumes, and only the routing is retried.

    *parent_is_terminal_on_decline* records whether, had the router declined inline, the
    parent would have ended its arm path: true only when the parent spawned nothing else in
    its scope and feeds no join. A resumed routing that declines then reports the parent as
    the arm's terminal only in that case, so the collector sees what an inline decline
    would have given it. It has to be recorded here, because the storage cannot tell the
    cases apart: registering the placeholder marks the parent as a registrant either way.

    *fanout_callback* is set for a per-item router (``==>``), whose re-run has to rebuild
    the whole fan-out and not just one selection, so the placeholder carries the callback
    it has to re-drive. ``mode`` records which of the two a resume is looking at rather
    than making ``rerun_router`` infer it from which keys are present.

    Runs on the parent's queue: a router has no queue of its own (a queue label on the
    edge into a router is a parse error), and the parent's is where the work already was.
    """
    params = RouterPlaceholderParams(
        router_spec=router,
        parent_id=parent.id,
        reason=exc.reason,
        retryable=exc.retryable,
        mode=RouterMode.PER_ITEM if fanout_callback is not None else RouterMode.SIMPLE,
        parent_is_terminal_on_decline=parent_is_terminal_on_decline,
        fanout_callback=fanout_callback,
    )
    placeholder = Task(
        id=router.id,
        name=RERUN_ROUTER_TASK,
        version=0,
        queue=parent.queue,
        parameters=params.model_dump(mode="json"),
        parent_ids=[parent.id],
        dag_run_id=parent.dag_run_id,
        dag_run_name=parent.dag_run_name,
        scope_id=parent.scope_id,
    )
    placeholder.attach_config(get_task_config(RERUN_ROUTER_TASK, 0))
    placeholder.errors.append(str(exc))
    placeholder.submitted_at = dt.datetime.now(dt.UTC)
    placeholder.set_status(TaskStatus.FAILED)
    return placeholder


def _resolve_from_parent(
    task: Task, param_name: str, spec: FromParent, parent_results_map: dict[ULID, dict[Any, Any]]
) -> Any:
    """
    Resolve a single ``FromParent``-annotated parameter for *task*.

    Zero parents (a root node) is not a shape violation for either mode -- there is
    nothing to pull from, so this returns ``_OMIT`` so the caller leaves the kwarg
    unset. That lets a submitted ``task.parameters`` value or the function's own
    Python default apply, which is what makes a ``FromParent``-annotated task usable
    as a root node (or called directly in a test) without fabricating a parent.

    ``many=True`` with 1+ parents always returns a list (possibly empty -- when none
    of the parents produced the key). ``many=False`` with 2+ parents is a genuine
    shape violation -- a fan-in wired to a singular slot -- and raises unconditionally,
    regardless of what the parents' results contain, since no data could ever make
    that wiring correct. With exactly one parent, a missing key returns ``_OMIT`` so
    the function's own Python default (if any) applies.
    """
    key = spec.key or param_name

    if not task.parent_ids:
        return _OMIT

    if spec.many:
        return [r[key] for r in parent_results_map.values() if key in r]

    if len(task.parent_ids) > 1:
        raise ValueError(
            f"FromParent({key!r}) on task {task.name!r} (param {param_name!r}, id={task.id}) requires "
            f"exactly one parent (chain position); this task has {len(task.parent_ids)}. Use "
            "FromParent(..., many=True) for fan-in."
        )
    result = next(iter(parent_results_map.values()), {})
    return result[key] if key in result else _OMIT


@dataclass
class _Watch:
    """
    The hand-off between a task's attempt and its cancellation monitor, for one ``run``.

    When the attempt ends, the monitor is cancelled, unless it is handling a cancel: then
    it is left to finish, and returns afterwards (``process_done``).
    """

    handling: bool = False
    process_done: bool = False

    def process_finished(self, monitor: asyncio.Task[None]) -> None:
        self.process_done = True
        if not self.handling:
            monitor.cancel()


class TaskProcessor:
    """TaskProcessor to process tasks from a TaskGenerator."""

    def __init__(self, state_manager: StateManager) -> None:
        self.state_manager = state_manager
        self._current_promise: Awaitable[Any] | None = None
        # The attempt in progress for each task this processor is running (see _running),
        # so an outcome written from the cancellation monitor reaches the attempt too.
        self._attempts: dict[ULID, _Attempt] = {}

    async def run(self, task: Task) -> None:
        with self.state_manager.cancels.cancel_event(task.id, task.dag_run_id):
            try:
                async with asyncio.TaskGroup() as tg:
                    watch = _Watch()
                    process_task = tg.create_task(self.process(task))
                    monitor_task = tg.create_task(self.monitor_task_cancellation(task, watch))
                    # Only a cancel that applied stops the task; the monitor returns
                    # without raising when there was nothing to watch, or once it has
                    # handled a late cancel after the task finished.
                    monitor_task.add_done_callback(
                        lambda t: process_task.cancel() if not t.cancelled() and t.exception() else None
                    )
                    process_task.add_done_callback(lambda t: watch.process_finished(monitor_task))
            except ExceptionGroup as eg:
                for exc in eg.exceptions:
                    # Treat UserCancellationError/StaleTaskCancelledError as normal control
                    # flow signals to exit the TaskGroup; re-raise any other exceptions.
                    if not isinstance(exc, (UserCancellationError, StaleTaskCancelledError)):
                        raise  # Re-raise to exit the TaskGroup in run()

    @asynccontextmanager
    async def _running(
        self, task: Task, *, on_cancel: Callable[[Task], Awaitable[object]]
    ) -> AsyncIterator[_Attempt]:
        """
        Run the body of a claimed attempt: the one lifecycle for a first attempt and a continuation redo.

        Owns what every attempt needs between its claim and its outcome:

        - the task counts against its queue's ``max_concurrent`` (``task_in_registry``);
        - it has a heartbeat lease, which is what lets the Cleaner find it if the worker
          dies (created in the claim's own transaction: ``StateManager.claim_task``);
        - a cancellation is handled here, once: a user cancel (the monitor already saved
          ``CANCELLED``) and a stale cancel (the Cleaner already saved ``STALLED``) need no
          write; any other is a shutdown, handed to *on_cancel*, and reported in
          ``_Attempt.cancelled`` for the caller to re-raise after its own bookkeeping;
        - the lease ends with the write that takes the task out of ``STARTED``, in that
          write's transaction (``StateManager.transition``). An attempt that ends
          ``STARTED`` (a shutdown under the CONTINUE policy) or whose outcome write
          raised keeps its heartbeat, so the Cleaner's stall check can still find it.
        """
        attempt = _Attempt()
        self._attempts[task.id] = attempt
        try:
            with self.state_manager.task_in_registry(task):
                try:
                    yield attempt
                except asyncio.CancelledError as exc:
                    if attempt.user_cancelled:
                        task.set_status(TaskStatus.CANCELLED)  # the monitor saved it so
                    elif self.state_manager.cancels.cancel_reason(task.id) == CancelReason.STALE:
                        pass  # the Cleaner already marked this task STALLED; nothing to persist
                    else:
                        attempt.cancelled = exc
                        await on_cancel(task)
                # No heartbeat removal here: the write that takes the task out of STARTED
                # ends its lease in the same transaction (StateManager.transition), and one
                # left STARTED (CONTINUE on shutdown, a store error writing the outcome)
                # keeps it, so the stall check still finds it.
        finally:
            self._attempts.pop(task.id, None)

    async def process(self, task: Task) -> Task:
        """Process the task and return the result."""
        logger.debug("Task %s details: %s", task.id, task)
        task.attach_config(get_task_config(task.name, task.version))
        if task.continuation_pending:
            return await self._redo_continuation(task)
        if task.task_config is None:
            if not await self.handle_dropped_task(task):
                return task
            return await self._finish(task, None, None)

        self.mark_task_as_started(task)
        if not await self._claim(task):
            return task
        task, dynamic_fanout, attempt = await self._run_first_attempt(task)
        if attempt.outcome_lost:
            # The Cleaner marked the task STALLED while it ran, and that stored status
            # stands: the worker's own outcome (success, failure, cancel, retry) was
            # not written. Its follow-on work would build on a result the run never
            # keeps, and the stall was already recorded against its run, so stop here.
            if attempt.cancelled is not None:
                raise attempt.cancelled
            return task
        return await self._finish(task, dynamic_fanout, attempt.cancelled)

    async def _run_first_attempt(self, task: Task) -> tuple[Task, DynamicFanOut | None, _Attempt]:
        """Call the task's function and write its outcome; return the task, its fan-out and the attempt."""
        dynamic_fanout: DynamicFanOut | None = None
        async with self._running(task, on_cancel=self.handle_system_cancelled_task) as attempt:
            task._adapter = self.state_manager.task_state
            _token = _current_task_cv.set(task)

            # Everything from resolving parameters to awaiting the function is inside
            # this try, so a failure before the function runs (a FromParent shape
            # error, a dependency raising, a TypeError from the call) fails the task
            # like any other exception, instead of escaping with it left STARTED.
            # A cancellation (user, stale or shutdown) is handled by _running.
            try:
                try:
                    raw_result = await self._call_task_function(task)
                finally:
                    # The function is done: from here on a user or DAG cancel does not
                    # rewrite its outcome or interrupt its post-processing.
                    self.state_manager.cancels.shield_from_user_cancel(task.id)
                dynamic_fanout = self._take_result(task, raw_result)
            except TimeoutError:
                task = await self.handle_timeout_exception(task)
            except Exception as exc:
                task = await self._handle_task_exception(task, exc)
            else:
                if task.dag_run_id is not None:
                    # Saved with the COMPLETED write, cleared when the task closes out of
                    # its run (finalize_dag_run_task): until then its post-processing has
                    # not finished. If the worker dies in between, the Cleaner finds the
                    # flag and marks the task CONTINUATION_FAILED, and a resume redoes the
                    # post-processing from what is stored here, returned fan-out included.
                    task.continuation_pending = True
                    if dynamic_fanout is not None:
                        task.pending_fanout = StoredFanOut.from_fanout(dynamic_fanout)
                await self.handle_success(task)
            finally:
                _current_task_cv.reset(_token)
        return task, dynamic_fanout, attempt

    @staticmethod
    def _take_result(task: Task, raw_result: Any) -> DynamicFanOut | None:
        """Store what the function returned on the task; return the fan-out it asked for, if any."""
        if isinstance(raw_result, TaskResult):
            task.results = raw_result.results
            if raw_result.parent_ids:
                task.parent_ids = raw_result.parent_ids
            return raw_result.fanout
        if task.parent_ids:
            task.parent_ids = list(set(task.parent_ids))  # deduplicate parent IDs
        task.results = raw_result or {}
        return None

    async def _handle_task_exception(self, task: Task, exc: Exception) -> Task:
        """Retry or fail a task whose function raised, by whether its config expects the error."""
        expected = task.task_config.expected_exceptions if task.task_config else None
        if expected and isinstance(exc, expected):
            return await self.handle_expected_exception(task, exc)
        await self.handle_unexpected_exception(task, exc)
        return task

    @staticmethod
    def _record_metrics(task: Task) -> None:
        tags = {"queue": task.queue, "task": task.name, "status": task.status}
        tasks_processed.add(1, tags)
        # Use retried_at (set at the start of the most recent retry attempt) instead of
        # started_at (set once, at the very first attempt) when present, so a retried task's
        # execution_time reflects only the attempt that actually finished -- not the full
        # first-start-to-completion span, which would otherwise include every retry's backoff wait.
        execution_start = task.retried_at or task.started_at
        if execution_start and task.completed_at:
            execution_time.record((task.completed_at - execution_start).total_seconds() * 1000, tags)
        if task.submitted_at and task.completed_at:
            end_to_end_latency.record((task.completed_at - task.submitted_at).total_seconds() * 1000, tags)

    async def _finish(
        self, task: Task, dynamic_fanout: DynamicFanOut | None, ex: asyncio.CancelledError | None
    ) -> Task:
        """Record metrics, run a completed task's post-processing and close a finished one out of its run."""
        self._record_metrics(task)
        if task.status == TaskStatus.COMPLETED:
            try:
                await self._post_process_retrying(task, dynamic_fanout)
            except Exception as exc:
                if not await self._handle_continuation_failure(
                    task, exc, dynamic_fanout, expected=TaskStatus.COMPLETED
                ):
                    return task

        # Runs after post_process so any fan-out arms this task
        # spawned are already registered in the DAG run before this task is closed
        # out of it — otherwise a dispatcher could look like the last active task
        # and trigger cleanup before its own arms exist.
        #
        # Only terminal statuses close the task out of DAG-run tracking. A task
        # that is retrying (SCHEDULED, or SUBMITTED again for an immediate retry) is not done — closing it here
        # would desync the DAG-run pending counter and could trigger the sibling
        # sweep while this task is still going to run again.
        if task.status in TaskStatus.terminal_statuses():
            await self._maybe_cleanup(task)

        if task.status != TaskStatus.COMPLETED and ex is not None:
            raise ex

        return task

    async def monitor_task_cancellation(self, task: Task, watch: _Watch | None = None) -> None:
        """
        Watch for a cancel of *task* while it runs, and apply it; raise to stop the task.

        A user cancel is saved ``CANCELLED`` only while the task's function is still
        running. One that comes too late -- the task is shielded, its function done, or
        its own outcome won the compare-and-set -- leaves that outcome as it ran and the
        task's post-processing untouched: the task represents what actually happened. If
        the task belongs to a DAG run, the cancel then cancels the run instead, so nothing
        the task goes on to spawn starts; outside a DAG it is ignored. The monitor keeps
        watching after a late cancel, since a STALE cancel still applies.

        *watch* (from ``run``) keeps the task's end from cancelling the monitor while it is
        handling a cancel: a late cancel's run cancel must not be cut off halfway because
        the post-processing it races with finished first.
        """
        watch = watch if watch is not None else _Watch()
        while True:
            try:
                await self.state_manager.cancels.monitor_task_cancellation(task.id)
                return  # nothing to watch
            except StaleTaskCancelledError:
                raise  # nothing to persist -- the cleaner's STALLED write is already authoritative
            except UserCancellationError:
                watch.handling = True
                try:
                    if await self._apply_user_cancel(task):
                        raise  # Re-raise to exit the TaskGroup in run()
                    await self._cancel_lost_the_race(task)
                finally:
                    watch.handling = False
                if watch.process_done:
                    return

    async def _apply_user_cancel(self, task: Task) -> bool:
        """
        Save *task* ``CANCELLED`` if its function is still running; return whether that applied.

        Written from a copy: the task object is the one the attempt is writing its own
        outcome on, and a shared status would let either write serialise the other's.
        A shallow copy is enough, since ``set_status`` only rebinds scalar fields (and a
        deep one cannot copy the store handle a running task carries).
        """
        if self.state_manager.cancels.is_shielded(task.id):
            return False
        logger.info("Task %s was cancelled by user.", task.id)
        cancelled = task.model_copy()
        cancelled.set_status(TaskStatus.CANCELLED)
        if not await self.state_manager.save_started_task_outcome(cancelled):
            return False  # the task's own outcome (or the Cleaner's STALLED) was written first
        attempt = self._attempts.get(task.id)
        if attempt is not None:
            attempt.user_cancelled = True
        return True

    async def _cancel_lost_the_race(self, task: Task) -> None:
        """Handle a user cancel that came after *task*'s function finished: cancel its DAG run, if any."""
        if task.dag_run_id is None:
            logger.info("Task %s: ignoring a cancel that arrived after its function finished.", task.id)
            return
        logger.info(
            "Task %s: a cancel arrived after its function finished; cancelling its DAG run %s instead.",
            task.id,
            task.dag_run_id,
        )
        try:
            await self.state_manager.request_dag_cancellation(task.dag_run_id)
        except Exception:
            # Best effort: the task's own post-processing must not be stopped by this.
            logger.exception(
                "Could not cancel DAG run %s after a late cancel of task %s.", task.dag_run_id, task.id
            )

    async def _maybe_cleanup(self, task: Task) -> None:
        """
        Delete the task record if its final status is in cleanup_on.

        For standalone tasks this is a direct check. For DAG tasks, delegates
        entirely to ``StateManager.finalize_dag_run_task``, which owns both the
        aggregate-status bookkeeping and the pending-counter/sweep logic (and the
        ordering constraint between them — see its docstring). TaskProcessor just
        needs to call it exactly once per DAG-task completion, regardless of
        whether the task's terminal status is stuck or not.
        """
        if task.dag_run_id is None:
            await self._maybe_delete_self(task)
            return
        await self.state_manager.finalize_dag_run_task(task)

    async def _maybe_delete_self(self, task: Task) -> None:
        """Delete a standalone (non-DAG) task's record if its status matches cleanup_on."""
        if task.task_config is None or not task.task_config.cleanup_on:
            return
        if task.status in task.task_config.cleanup_on:
            await self.state_manager.delete_task(task)

    async def _call_task_function(self, task: Task) -> dict[Any, Any] | TaskResult | None:
        """
        Resolve the task's parameters and dependencies, call its function, and await it.

        The timeout covers only the function. ``self._current_promise`` is the awaited
        call, shielded under the CONTINUE shutdown policy.
        """
        assert task.task_config is not None  # noqa: S101
        try:
            hints = get_type_hints(task.task_config.function, include_extras=True)
        except Exception:
            hints = {}

        kwargs = dict(task.parameters)

        from_parent_specs: dict[str, FromParent] = {}
        for param_name, hint in hints.items():
            if param_name == "return" or get_origin(hint) is not Annotated:
                continue
            for meta in get_args(hint)[1:]:
                if isinstance(meta, FromParent):
                    from_parent_specs[param_name] = meta
                    break

        parent_results_map: dict[ULID, dict[Any, Any]] = {}
        if task.parent_ids and from_parent_specs:
            parent_results_map = await task.parent_results()

        for param_name, spec in from_parent_specs.items():
            value = _resolve_from_parent(task, param_name, spec, parent_results_map)
            if value is not _OMIT:
                kwargs[param_name] = value

        resolver = DependencyResolver(task.task_config.dependency_graph)
        async with resolver:
            # Resolve DI deps and map them to their kwarg names
            dep_cache = await resolver.resolve_all()
            for param_name, hint in hints.items():
                if param_name == "return":
                    continue
                if get_origin(hint) is Annotated:
                    for meta in get_args(hint)[1:]:
                        if isinstance(meta, _Depends) and meta.dependency in dep_cache:
                            kwargs[param_name] = dep_cache[meta.dependency]

            self._current_promise = task.task_config.function(**kwargs)
            if task.task_config.on_shutdown == TaskShutdownPolicy.CONTINUE:
                self._current_promise = asyncio.shield(self._current_promise)

            async with asyncio.timeout(task.task_config.timeout):
                result: dict[Any, Any] | TaskResult | None = await self._current_promise
                return result

    def mark_task_as_started(self, task: Task) -> None:
        task.set_status(TaskStatus.STARTED)
        logger.info("Task %s started (attempt %d).", task.id, task.retry_attempt + 1)

    async def post_process(self, task: Task, dynamic_fanout: DynamicFanOut | None = None) -> None:
        """
        Run a completed task's continuation: fan-outs, routers, successors and joins, then its scope close.

        A first attempt and a redo (after CONTINUATION_FAILED, a frozen continuation or an
        inline retry) run this same code, and may run it side by side: every step is safe
        to repeat. Everything it creates goes through ``StateManager.spawn``, which
        creates only what has no record yet and does nothing when a marker shows the step
        was taken (a fan-out whose collector exists, a router node with a placeholder); a
        report to a join or a close that finds it already counted asks whether the join or
        the collector is due, and submits it if so.
        """
        # In a run being cancelled this runs in full too: the task completed before the
        # cancel reached it, so it reports to its joins and closes in its arm as usual. What
        # the cancel stops is the work it spawns: StateManager records every successor, router
        # choice, fan-out arm and collector of a cancelling run CANCELLED instead of queueing
        # it, so the run halts where it is and a resume carries on from there.
        # Declarative DynamicFanOutCallbacks embedded in the task spec are produced by the
        # mermaid parser; task functions that return DynamicFanOut directly use the
        # dynamic_fanout path instead. Neither touches this task's own join obligations:
        # an edge out of a dispatcher means "after the dispatcher", like any other edge.
        for cb in task.dag_callbacks:
            if isinstance(cb, DynamicFanOutCallback):
                await self._handle_declarative_fanout(task, cb)

        if dynamic_fanout is not None:
            await self._handle_dynamic_fanout(task, dynamic_fanout)

        # Router callbacks: run the router and submit whichever candidate it picks, or a
        # placeholder if it fails. Each is just more work in this task's
        # scope; none of them takes over anything from this task.
        routers = [cb for cb in task.dag_callbacks if isinstance(cb, RouterCallback)]
        await self._run_routers(task, routers, dynamic_fanout)

        if task.has_callbacks():
            callbacks = await task.generate_callbacks(self.state_manager.task_state)
            await self.state_manager.submit_in_scope(callbacks, registrant=task.id)

        # Last, once everything this task spawned is registered: close it in its arm
        # scope. Here rather than in finalize_dag_run_task, because closing the last open
        # instance submits the fan-out's collector, and the collector must be pending in
        # the run before this task closes out of it -- or the run could see zero pending
        # tasks and be marked complete and swept with the collector still to come.
        await self._close_in_scope(task)

    async def _close_in_scope(self, task: Task) -> None:
        """
        Close a completed task in its fan-out arm scope, and submit the collector it finishes.

        The task becomes one of the arm's terminals -- a parent of the fan-out's collector
        -- unless it spawned a successor in the arm (the storage tracks that from
        registration) or it feeds an explicit join, whose collector continues its path.

        A ``jobbers__rerun_router`` task whose router declined reports the router's parent
        as the terminal instead of itself, when the parent would have been the terminal had
        the router declined inline (``parent_is_terminal_on_decline``), and nothing
        otherwise. Either way the collector gets what an inline decline would have given
        it. (A rerun that routed registered its choice, so it is marked and never a
        terminal.)
        """
        if task.scope_id is None or task.dag_run_id is None:
            return
        feeds_join = any(isinstance(cb, FanInCallback) for cb in task.dag_callbacks)
        terminal_id: ULID | None = None
        if not feeds_join:
            terminal_id = task.id
            if task.name == RERUN_ROUTER_TASK:
                params = RouterPlaceholderParams.model_validate(task.parameters)
                terminal_id = params.parent_id if params.parent_is_terminal_on_decline else None
        result = await self.state_manager.close_scope_task(
            task.dag_run_id, task.scope_id, task.id, terminal_id=terminal_id
        )
        if result.completed_fanout is not None:
            await self._submit_collector(task.dag_run_id, result.completed_fanout)
        elif result.remaining == -1:
            # Already closed: another attempt of this post-processing got this far, so what
            # may have been lost is the collector that close was due to submit. Closing
            # again reports nothing, so ask whether the fan-out is finished; if it is, the
            # collector is due, and the submit leaves it alone if it was submitted.
            fanout = await self.state_manager.get_scope_fanout(task.dag_run_id, task.scope_id)
            if fanout is not None and fanout[1] == 0:
                await self._submit_collector(task.dag_run_id, fanout[0])

    async def _submit_collector(self, dag_run_id: ULID, fanout_id: ULID) -> None:
        """
        Submit a fan-out's collector now that every arm instance has finished.

        The collector was pre-saved at dispatch (its id is the fan-out's id) and, for a
        nested fan-out, already registered pending in the enclosing scope. Its parents are
        the arms' terminals, in item order.
        """
        collector = await self.state_manager.task_state.get_task(fanout_id)
        if collector is None:
            logger.error(
                "Fan-out %s in DAG run %s finished, but its pre-saved collector is gone; "
                "it cannot be submitted.",
                fanout_id,
                dag_run_id,
            )
            return
        collector.parent_ids = await self.state_manager.get_fanout_terminals(dag_run_id, fanout_id)
        await self.state_manager.submit_tasks_batch([collector])

    async def _post_process_retrying(self, task: Task, dynamic_fanout: DynamicFanOut | None) -> None:
        """
        Run ``post_process``, retrying a failure inline before letting it raise.

        A retry redoes the whole post-processing, which leaves alone what the failed
        attempt already did, exactly as a resume would. Raises the last attempt's
        exception once ``CONTINUATION_ATTEMPTS`` attempts have failed.
        """
        for attempt in range(CONTINUATION_ATTEMPTS):
            try:
                await self.post_process(task, dynamic_fanout)
                return
            except Exception as exc:
                if attempt + 1 >= CONTINUATION_ATTEMPTS:
                    raise
                delay = CONTINUATION_RETRY_DELAYS[min(attempt, len(CONTINUATION_RETRY_DELAYS) - 1)]
                logger.warning(
                    "Post-processing failed for task %s (attempt %d of %d); retrying in %ss: %s",
                    task.id,
                    attempt + 1,
                    CONTINUATION_ATTEMPTS,
                    delay,
                    exc,
                )
                continuation_retries.add(1, {"queue": task.queue, "task": task.name})
                await asyncio.sleep(delay)

    async def _handle_continuation_failure(
        self,
        task: Task,
        exc: Exception,
        dynamic_fanout: DynamicFanOut | None,
        *,
        expected: TaskStatus,
    ) -> bool:
        """
        Mark a task whose function succeeded but whose post-processing raised CONTINUATION_FAILED.

        The results are kept, and ``continuation_pending`` (with the returned fan-out, if
        any) is stored so a resume or DLQ resubmit redoes only the post-processing. The
        status is stuck, so the task holds its run and its arm open, shows the run as
        failed, and goes to the DLQ per its stored policy. *expected* is the status this
        write replaces: COMPLETED on a first attempt, STARTED on a redo. Returns whether
        the write applied; when it did not (the Cleaner marked a redo STALLED first), the
        caller must leave the task and its run alone, as the stored STALLED was already
        recorded.
        """
        logger.exception("Post-processing failed for task %s: %s", task.id, exc)
        task.errors.append(f"post_process failed: {exc}")
        post_process_failures.add(1, {"queue": task.queue, "task": task.name, "status": TaskStatus.COMPLETED})
        task.continuation_pending = True
        if dynamic_fanout is not None:
            task.pending_fanout = StoredFanOut.from_fanout(dynamic_fanout)
        task.set_status(TaskStatus.CONTINUATION_FAILED)
        return await self.state_manager.fail_continuation(task, expected=expected)

    async def _redo_continuation(self, task: Task) -> Task:
        """
        Redo the post-processing of a task that ended CONTINUATION_FAILED, without its function.

        Reached when a resume or DLQ resubmit hands the worker a task with
        ``continuation_pending`` set. The task's code is not needed: it is not called, and
        the stored results (and stored fan-out) are what post-processing works from. The
        task is STARTED while the redo runs, with a heartbeat, so a worker that dies
        midway leaves a task the Cleaner can mark stalled and a resume can retry. It ends
        COMPLETED, with the marker cleared when it closes out of its run, or
        CONTINUATION_FAILED again.
        """
        logger.info("Task %s: redoing its post-processing; its function already succeeded.", task.id)
        fanout = _stored_to_fanout(task.pending_fanout)
        # A redo is all post-processing: no user or DAG cancel interrupts it, as none
        # interrupts a first attempt's (see process). Shielded before the claim, whose
        # await would otherwise let a DAG cancel or a stored-cancel poll fire the handle
        # (registered in run) and cancel the redo it starts.
        self.state_manager.cancels.shield_from_user_cancel(task.id)
        self.mark_task_as_started(task)
        if not await self._claim(task):
            return task
        async with self._running(task, on_cancel=self._redo_shut_down) as attempt:
            try:
                async with self._keeping_alive(task):
                    await self._post_process_retrying(task, fanout)
            except Exception as exc:
                if not await self._handle_continuation_failure(
                    task, exc, fanout, expected=TaskStatus.STARTED
                ):
                    logger.warning("Task %s failed its redo after being marked stale; discarding.", task.id)
                    return task
            else:
                if task.dag_run_id is None:
                    task.continuation_pending = False
                    task.pending_fanout = None
                # A DAG task keeps both until it closes out of its run, as on a first
                # attempt (see process): finalize_dag_run_task clears them with the close.
                task.set_status(TaskStatus.COMPLETED)
                if not await self.state_manager.finish_redo(task):
                    logger.warning("Task %s finished its redo after being marked stale; discarding.", task.id)
                    return task
        if not attempt.outcome_lost:  # else the Cleaner's STALLED stands; see process
            tasks_processed.add(1, {"queue": task.queue, "task": task.name, "status": task.status})
            if task.status in TaskStatus.terminal_statuses():
                await self._maybe_cleanup(task)
        if attempt.cancelled is not None:
            raise attempt.cancelled
        return task

    @asynccontextmanager
    async def _keeping_alive(self, task: Task) -> AsyncIterator[None]:
        """
        Refresh a STARTED task's heartbeat while the framework, not its function, does the work.

        A continuation redo has no function to call ``task.heartbeat()``, and its
        post-processing (a large fan-out dispatch, with inline retries) can outlast the
        task's ``max_heartbeat_interval``; without this the Cleaner would mark it STALLED
        partway through. Beats at a third of the interval, but no more often than every
        ``_MIN_BEAT_SECONDS``: a store write per beat, and an interval that short cannot be
        kept fresh anyway. A task with no interval is never checked for stalls and needs
        no beat.
        """
        if task.max_heartbeat_interval is None:
            yield
            return
        period = max(task.max_heartbeat_interval.total_seconds() / 3, _MIN_BEAT_SECONDS)

        async def _beat() -> None:
            while True:
                await asyncio.sleep(period)
                try:
                    await self.state_manager.refresh_task_heartbeat(task)
                except Exception:
                    logger.warning("Task %s: could not refresh its heartbeat.", task.id, exc_info=True)

        beat = asyncio.create_task(_beat())
        try:
            yield
        finally:
            beat.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await beat

    async def _redo_shut_down(self, task: Task) -> None:
        """
        Handle a shutdown during a continuation redo: follow the task's policy, or fail the continuation.

        With its config loaded the task's ``on_shutdown`` policy applies, as on a first
        attempt; ``continuation_pending`` stays set, so whichever way the task comes back
        (a requeue, a resume of the STALLED task) it is redone again, not re-run. Without
        its config (the task type was removed; a redo does not need it) the redo is marked
        ``CONTINUATION_FAILED``, which a resume picks up at once.
        """
        if task.task_config is not None:
            await self.handle_system_cancelled_task(task)
            return
        task.errors.append("post_process redo interrupted by a worker shutdown")
        task.set_status(TaskStatus.CONTINUATION_FAILED)
        if not await self.state_manager.fail_continuation(task, expected=TaskStatus.STARTED):
            self._discard_outcome(task, "was shut down")

    def _select_candidate(
        self,
        router: RouterSpec,
        results: dict[Any, Any],
        parent: Task,
        mode: RouterMode,
    ) -> DAGTaskSpec | None:
        """Thin instance wrapper over :func:`select_candidate` (kept for call-site brevity)."""
        return select_candidate(router, results, parent, mode)

    async def _handle_router(self, parent: Task, cb: RouterCallback) -> None:
        """Run one router of *parent* on its own (see ``_run_routers``)."""
        await self._run_routers(parent, [cb], None)

    async def _run_routers(
        self,
        parent: Task,
        routers: list[RouterCallback],
        dynamic_fanout: DynamicFanOut | None,
    ) -> None:
        """
        Run *parent*'s routers, submit what they pick, and halt the ones that fail.

        The placeholders are written after every router has run, because each one records
        whether the parent would have ended its arm path had that router declined, which
        depends on whether anything else the parent has -- a chain successor, a fan-out, or
        another router's choice -- registered work in its scope.
        """
        halted: list[tuple[RouterCallback, RouterError]] = []
        any_choice = False
        for cb in routers:
            outcome = await self._route(parent, cb)
            if isinstance(outcome, RouterError):
                halted.append((cb, outcome))
            else:
                any_choice = any_choice or outcome
        spawns_elsewhere = (
            any_choice
            or dynamic_fanout is not None
            or any(
                isinstance(cb, (SimpleCallback, FanInCallback, DynamicFanOutCallback))
                for cb in parent.dag_callbacks
            )
        )
        for cb, exc in halted:
            await self._handle_router_failure(
                parent, cb, exc, parent_is_terminal_on_decline=not spawns_elsewhere
            )

    async def _route(self, parent: Task, cb: RouterCallback) -> bool | RouterError:
        """
        Run a router declared in a ``RouterCallback`` and submit the task it picks.

        Returns whether it has a choice (submitted now or by another attempt), or the
        ``RouterError`` it failed with. The error is contained rather than allowed to
        escape ``post_process``: the parent's own unrelated callbacks are none of this
        router's business, and letting the exception through would silently drop them.

        The router's id is the choice's marker: a placeholder under it means the routing
        failed in another attempt, and is that placeholder's to retry, so nothing is
        submitted. The router is pure, so on the same stored results it picks the same
        candidate, and an already-submitted choice is left alone.
        """
        try:
            chosen = select_candidate(cb.router, parent.results, parent, mode=RouterMode.SIMPLE)
        except RouterError as exc:
            return exc
        if chosen is None:
            return False
        try:
            submitted = await submit_router_choice(
                self.state_manager, parent, cb.router, chosen, registrant=parent.id, markers=[cb.router.id]
            )
        except RouterError as exc:
            return exc
        return submitted is not None

    async def _handle_router_failure(
        self, parent: Task, cb: RouterCallback, exc: RouterError, *, parent_is_terminal_on_decline: bool
    ) -> None:
        """
        Turn a router failure into a halt: a ``FAILED`` placeholder task.

        Without this a router failure is the only failure in jobbers with no task record:
        nothing in the UI, nothing in the DLQ, and no way to retry the routing short of
        re-running the parent. The placeholder is that record, and because it carries the
        router's own pre-assigned id it *is* the router node as far as the diagram and the
        DAG-run index are concerned.

        The run becomes resumable via ``POST /dags/{id}/resume``. Inside a fan-out arm the
        placeholder is pending in the arm's scope, so the arm stays open until the resume.
        A router that wants a fallback returns its fallback candidate itself.

        It does not touch the parent's join obligations: those belong to the parent and are
        discharged when it completes, whatever the router does.

        Every candidate's id is a marker: a choice keeps its candidate's id, so a candidate
        with a record means another attempt of this post-processing routed successfully
        (a redo whose router now fails, say on a worker without it registered), and no
        placeholder is written beside the work that choice already started.
        """
        placeholder = build_router_placeholder(
            parent, cb.router, exc, parent_is_terminal_on_decline=parent_is_terminal_on_decline
        )
        markers = [candidate.id for candidate in cb.router.candidates]
        if await self._record_halt_placeholder(parent, placeholder, markers=markers):
            router_failures.add(
                1, {"router": cb.router.router, "reason": exc.reason, "mode": RouterMode.SIMPLE}
            )
            logger.warning(
                "Router '%s' on task %s failed (%s): %s", cb.router.router, parent.id, exc.reason, exc
            )

    async def _record_halt_placeholder(
        self, parent: Task, placeholder: Task, *, markers: Sequence[ULID] = ()
    ) -> bool:
        """
        Write a FAILED placeholder, pending in the parent's arm scope if it has one; return whether it was written.

        Pending because a stuck task never closes: that is what holds the arm, and so its
        fan-out's collector, until the run is resumed and the routing retried. One
        ``spawn``, so the record, its scope registration, run membership and outcome and
        its DLQ entry are one transaction, and a placeholder another attempt already
        wrote (or a *markers* record) leaves this one unwritten and uncounted.
        """
        spawned = await self.state_manager.spawn([placeholder], registrant=parent.id, markers=markers)
        return bool(spawned)

    async def _handle_declarative_fanout(
        self,
        parent: Task,
        cb: DynamicFanOutCallback,
        *,
        registrant: ULID | None = None,
        raise_router_errors: bool = False,
    ) -> None:
        """
        Drive a declarative fan-out declared in a ``DynamicFanOutCallback``.

        Reads ``parent.results["items"]`` (a list of dicts) and spawns one
        arm instance per entry. With ``cb.arm_root`` set, every arm clones that
        one template. With ``cb.arm_router`` set instead (mermaid ``A ==> R``),
        each item is routed on its own, so different items can start different
        tasks on different queues. Either way the entry's params are
        shallow-merged into the chosen template (entry values win), and
        ``cb.collector`` is used as-is for the collector.

        A per-item routing failure abandons the **whole** fan-out -- no arms, no
        collector -- and leaves a placeholder in its stead. All-or-nothing rather than
        per-item salvage is what makes the re-run clean: nothing submitted means a resume
        just re-drives the callback from scratch. See ``_handle_per_item_router_failure``.

        *registrant* and *raise_router_errors* are for the ``jobbers__rerun_router`` task
        re-driving an abandoned fan-out: the collector counts as *its* successor, and a
        second routing failure fails that task (stuck, resumable again) rather than
        writing a placeholder over the task that is running.

        Safe to repeat: nothing is written if the fan-out was already dispatched (its
        collector's record exists: dispatch writes it in the same transaction as the arms)
        or abandoned (a placeholder exists under the per-item router's id, unless this is
        that placeholder re-driving it), both checked in the dispatch's own transaction.
        """
        abandoned = [cb.arm_router.id] if cb.arm_router is not None and cb.arm_router.id != registrant else []
        items = parent.results.get(FANOUT_ITEMS_KEY)
        if not isinstance(items, list):
            logger.warning(
                "DynamicFanOutCallback on task %s: results[%r] is missing or not a list; "
                "submitting collector immediately.",
                parent.id,
                FANOUT_ITEMS_KEY,
            )
            items = []

        # Build arm DAGNodes, merging per-item params into the arm template. Each keeps
        # its item's position, which orders the collector's parents.
        arms: list[tuple[int, DAGNode]] = []
        for item_index, item_params in enumerate(items):
            merge_from = item_params if isinstance(item_params, dict) else {}
            if cb.arm_router is not None:
                try:
                    template = self._select_candidate(
                        cb.arm_router, merge_from, parent, mode=RouterMode.PER_ITEM
                    )
                except RouterError as exc:
                    if raise_router_errors:
                        raise
                    await self._handle_per_item_router_failure(parent, cb, exc)
                    return
                if template is None:
                    continue  # router declined this item; it contributes no arm
            else:
                template = cb.arm_root
            assert template is not None  # noqa: S101 -- guaranteed by the model validator
            cloned, _ = template.fresh_copy()
            merged_params = {**template.parameters, **merge_from}
            cloned = cloned.model_copy(update={"parameters": merged_params})
            # Rebuild a DAGNode from the spec so the arm's own joins can be found.
            arms.append((item_index, _spec_to_dag_node(cloned)))

        # The collector keeps the ids it was given, unlike the arms. Arms are cloned
        # because one template becomes N instances; the collector runs once per fan-out.
        # Its ids are already unique where they need to be: a nested fan-out's spec is
        # re-minted with every outer arm instance, and a cron run copies its whole spec.
        # And they must not change: `submit_dag` initialises any join downstream of the
        # collector (`C --> K; J --> K`) with the collector's spec id
        # (`collect_fan_in_keys`), so a re-minted collector closed a set that was never
        # initialised, and the join never fired.
        collector_node = _spec_to_dag_node(cb.collector)
        await self._dispatch_fanout(
            parent, arms, collector_node, cb.fan_in_ttl, registrant=registrant, markers=abandoned
        )

    async def _handle_per_item_router_failure(
        self, parent: Task, cb: DynamicFanOutCallback, exc: RouterError
    ) -> None:
        """
        Abandon a per-item fan-out whose router failed, leaving a placeholder behind.

        Reached before anything has been submitted -- no arm, no collector, no scope
        recorded -- so the only state this leaves is the placeholder itself. That is what
        lets a resume re-drive the callback from the top with freshly minted ids instead
        of reconciling against a half-built fan-out.

        The placeholder carries ``cb`` so ``jobbers__rerun_router`` can rebuild the whole
        fan-out, not just one selection. In a nested fan-out it is pending in the
        dispatcher's arm scope, holding that arm open exactly as the fan-out's collector
        would have.
        """
        assert cb.arm_router is not None  # noqa: S101 -- only the arm_router path raises
        # Never the terminal: re-driven, the fan-out registers its collector in the parent's
        # scope with this placeholder as the registrant, as it would have marked the parent.
        placeholder = build_router_placeholder(
            parent, cb.arm_router, exc, parent_is_terminal_on_decline=False, fanout_callback=cb
        )
        # The collector's id is a marker: a fan-out another attempt dispatched is not abandoned.
        if await self._record_halt_placeholder(parent, placeholder, markers=[cb.collector.id]):
            router_failures.add(
                1,
                {"router": cb.arm_router.router, "reason": exc.reason, "mode": RouterMode.PER_ITEM},
            )
            logger.warning(
                "Per-item router '%s' on task %s failed (%s): %s; abandoning the fan-out.",
                cb.arm_router.router,
                parent.id,
                exc.reason,
                exc,
            )

    async def _handle_dynamic_fanout(self, parent: Task, fanout: DynamicFanOut) -> None:
        """
        Wire and submit a runtime fan-out produced by a task function.

        **Best practice:** assign arm tasks to queues without rate limiting.
        Once a DAG is executing there is no safe recourse if a submission is
        rejected — the fan-out would be recorded but never complete.
        Rate limits on arm queues are bypassed with a warning logged.

        Safe to repeat: the dispatch writes nothing if the collector's record exists.
        """
        await self._dispatch_fanout(
            parent,
            list(enumerate(fanout.arms)),
            fanout.collector,
            fanout.fan_in_ttl,
            registrant=None,
        )

    async def _dispatch_fanout(
        self,
        parent: Task,
        arms: list[tuple[int, DAGNode]],
        collector: DAGNode,
        ttl: int | None,
        *,
        registrant: ULID | None,
        markers: Sequence[ULID] = (),
    ) -> None:
        """
        Dispatch a fan-out: one arm instance (scope) per arm, and the collector waiting on them.

        Each arm is submitted with a fresh ``scope_id``, and everything it spawns inherits
        it. The collector is pre-saved and recorded against the fan-out (its id is the
        fan-out's id); ``_close_in_scope`` submits it when the last instance has no
        pending work left, with the instances' terminals as its parents. It needs no
        wiring to the arms, so whatever an arm does at runtime -- route, fan out again,
        halt on a failure -- the collector waits for all of it.

        For a nested fan-out (the dispatcher is itself in an arm) the collector is also
        registered pending in the dispatcher's scope, which keeps the enclosing arm open
        until this fan-out's collector has run.
        """
        # Fan-in tracking is scoped per DAG run. A task fanning out without already
        # being part of one starts a fresh run for the fanned-out sub-graph, with no
        # user-supplied name available to inherit -- default to a name derived from
        # the dispatching task.
        dag_run_id = parent.dag_run_id or ULID()
        dag_run_name = parent.dag_run_name or f"{parent.name} (fan-out)"
        registrant = registrant or parent.id

        collector_task = collector.to_task(dag_run_id=dag_run_id, dag_run_name=dag_run_name)
        collector_task.scope_id = parent.scope_id

        if not arms:
            # Degenerate case: no arms -- submit the collector immediately, as a plain
            # successor of the dispatcher.
            await self.state_manager.spawn([collector_task], registrant=registrant, markers=markers)
            return

        arm_tasks: list[Task] = []
        instances: list[FanoutInstance] = []
        arm_fan_ins: dict[str, set[ULID]] = {}
        for item_index, arm in arms:
            # Joins inside the arm template (a static fan-in within each instance).
            for key, ids in arm.fan_in_predecessors().items():
                arm_fan_ins.setdefault(key, set()).update(ids)
            arm_task = arm.to_task(parent_id=parent.id, dag_run_id=dag_run_id, dag_run_name=dag_run_name)
            arm_task.scope_id = ULID()
            arm_tasks.append(arm_task)
            instances.append(
                FanoutInstance(scope_id=arm_task.scope_id, item_index=item_index, root_task_id=arm_task.id)
            )

        # Warn if any arm queue has rate limiting — we bypass it below.
        arm_queues = list({at.queue for at in arm_tasks})
        configs = await asyncio.gather(*(self.state_manager.get_queue_config(q) for q in arm_queues))
        for queue, config in zip(arm_queues, configs):
            if config and config.is_rate_limited():
                logger.warning(
                    "Queue '%s' has rate limiting configured but DAG arm task submission "
                    "bypasses rate limits. Assign arm tasks to queues without rate limiting.",
                    queue,
                )

        # One transaction: arm joins, the pre-saved collector (read back by
        # _submit_collector when the fan-out finishes), the fan-out's record and the arms,
        # guarded on the collector having no record. All or nothing is what lets any
        # attempt take the collector's record as proof that the whole fan-out was
        # dispatched, and leave it alone.
        await self.state_manager.dispatch_fanout(
            dag_run_id,
            fan_ins=arm_fan_ins,
            collector=collector_task,
            fanout=FanoutInit(
                fanout_id=collector_task.id,
                parent_scope_id=parent.scope_id,
                registrant=registrant,
                instances=tuple(instances),
            ),
            arms=arm_tasks,
            ttl=ttl,
            markers=markers,
        )

    async def handle_dropped_task(self, task: Task) -> bool:
        """Save an unknown task ``DROPPED``, as its claim. Returns False if the claim was lost."""
        logger.error("Dropping unknown task %s v%s id=%s.", task.name, task.version, task.id)
        task.set_status(TaskStatus.DROPPED)
        return await self._claim(task)

    async def _claim(self, task: Task) -> bool:
        """
        Save a popped task in its first status, but only if it is still stored ``SUBMITTED``.

        If not, something claimed it first, almost always a cancel that landed after the
        pop. The task is then left alone: it is not run, and nothing is recorded for it,
        because whatever claimed it did that. Returns whether the claim held.
        """
        if await self.state_manager.claim_task(task):
            return True
        logger.warning(
            "Task %s was no longer SUBMITTED when picked up (likely cancelled); skipping.", task.id
        )
        tasks_claim_lost.add(1, {"queue": task.queue, "task": task.name})
        return False

    def _lose_outcome(self, task: Task) -> bool:
        """Mark *task*'s attempt as having lost its outcome write (see ``_Attempt``); returns False."""
        attempt = self._attempts.get(task.id)
        if attempt is not None:
            attempt.outcome_lost = True
        return False

    def _discard_outcome(self, task: Task, what: str) -> bool:
        """Log and count an outcome write lost to the Cleaner's STALLED, and mark the attempt; returns False."""
        logger.warning("Task %s %s after being marked stale; discarding this result.", task.id, what)
        tasks_completed_after_stale.add(1, {"queue": task.queue, "task": task.name})
        return self._lose_outcome(task)

    async def handle_system_cancelled_task(self, task: Task) -> bool:
        """Apply the task's shutdown policy. Returns whether its write applied."""
        logger.info("Task %s was cancelled.", task.id)
        task.shutdown()
        if task.status == TaskStatus.SUBMITTED:
            # RESUBMIT policy: put it back in its queue rather than just saving the blob.
            applied = await self.state_manager.requeue_if_started(task)
        else:
            applied = await self.state_manager.save_started_task_outcome(task)
        return applied or self._discard_outcome(task, "was shut down")

    async def handle_user_cancelled_task(self, task: Task) -> bool:
        """Save the task CANCELLED. Returns whether the write applied."""
        logger.info("Task %s was cancelled by user.", task.id)
        task.set_status(TaskStatus.CANCELLED)
        return await self.state_manager.save_started_task_outcome(task) or self._discard_outcome(
            task, "was cancelled"
        )

    async def handle_unexpected_exception(self, task: Task, exc: Exception) -> bool:
        """Save the task FAILED. Returns whether the write applied (``fail_task`` reports a loss)."""
        logger.exception("Exception occurred while processing task %s: %s", task.id, exc)
        task.set_status(TaskStatus.FAILED)
        task.errors.append(str(exc))
        return await self.state_manager.fail_task(task) or self._lose_outcome(task)

    async def _handle_retry(self, task: Task, error_message: str) -> Task:
        task.errors.append(error_message)
        if task.dag_run_id and await self.state_manager.is_dag_run_cancelling(task.dag_run_id):
            # Cancellation wins over "retries remaining" -- don't resubmit work into
            # a run that's supposed to be stopping. See "Cancelling DAG runs" in docs/interacting-with-dags.md.
            await self.handle_user_cancelled_task(task)
            return task
        if not task.should_retry():
            task.set_status(TaskStatus.FAILED)
            await self.state_manager.fail_task(task) or self._lose_outcome(task)
            return task

        tasks_retried.add(1, {"queue": task.queue, "task": task.name, "version": task.version})
        if task.should_schedule():
            run_at = task.task_config.compute_retry_at(task.retry_attempt)  # type: ignore[union-attr]
            task.set_status(TaskStatus.SCHEDULED)
            applied = await self.state_manager.schedule_retry_task(task, run_at)
        else:
            task.set_status(TaskStatus.UNSUBMITTED)
            applied = await self.state_manager.queue_retry_task(task)
        if not applied:
            self._discard_outcome(task, "would have retried")
        return task

    async def handle_expected_exception(self, task: Task, exc: Exception) -> Task:
        logger.warning("Task %s failed with error: %s", task.id, exc)
        return await self._handle_retry(task, str(exc))

    async def handle_timeout_exception(self, task: Task) -> Task:
        timeout: int | None = None if task.task_config is None else task.task_config.timeout
        logger.warning("Task %s timed out after %s seconds.", task.id, timeout)
        return await self._handle_retry(task, f"Task {task.id} timed out after {timeout} seconds")

    async def handle_success(self, task: Task) -> bool:
        """Save the task COMPLETED. Returns False if its result was discarded because it had been marked stalled."""
        logger.info("Task %s completed.", task.id)
        task.set_status(TaskStatus.COMPLETED)
        return await self.state_manager.complete_task(task) or self._discard_outcome(task, "completed")
