"""
Tasks jobbers registers itself, under the reserved ``jobbers__`` name prefix.

These are not application tasks. They exist so that things the framework does to a DAG
have a task record an operator can see, retry and reason about, instead of happening
invisibly inside the worker.

Registration is imperative (``register_system_tasks()``) rather than import-time, so
``registry.reset_registry()`` can re-seed the baseline after clearing user tasks. It is
idempotent — re-registering the same function for the same name is allowed.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from jobbers import db
from jobbers.constants import RERUN_ROUTER_TASK
from jobbers.models.dag import RouterPlaceholderParams
from jobbers.models.router import RouterMode
from jobbers.models.task_config import DeadLetterPolicy
from jobbers.registry import register_task
from jobbers.task_processor import (
    RouterError,
    TaskProcessor,
    select_candidate,
    submit_router_choice,
)

if TYPE_CHECKING:
    from jobbers.models.task import Task
    from jobbers.state_manager import StateManager

logger = logging.getLogger(__name__)


async def rerun_router(**params: Any) -> dict[str, Any]:
    """
    Re-run a router that failed, against its parent's stored results.

    Created in a terminal status by ``TaskProcessor._handle_router_failure`` (simple mode)
    or ``_handle_per_item_router_failure`` (per-item mode) and only ever executed on a
    resume, so reaching this function means an operator deliberately retried the routing —
    presumably after deploying a fix.

    Nothing here re-runs the parent. A router is a pure function of results that are
    already persisted, which is the whole reason a placeholder is worth having: the
    expensive upstream work stays done and only the decision is retried. Siblings are
    likewise untouched, since this task is not the parent.

    ``mode`` picks which shape is being retried. ``per_item`` re-drives the entire
    ``DynamicFanOutCallback`` the placeholder carries, because that is the unit the
    failure abandoned — the first unroutable item threw away every arm, so there is no
    partial fan-out to reconcile against and the callback can simply run again. Arm and
    collector ids are freshly minted by that path, which is safe for exactly the same
    reason.

    Fan-in bookkeeping is deliberately absent in both modes. The placeholder carries the
    parent's ``FanInCallback``s in its own ``dag_callbacks``, so the ordinary
    ``post_process`` path discharges them when this task completes, exactly as it would
    for any other task holding those callbacks — which is also why the re-driven fan-out
    is handed no obligations of its own to claim.
    """
    stored = RouterPlaceholderParams.model_validate(params)
    spec = stored.router_spec
    parent_id = stored.parent_id
    state_manager = db.get_state_manager()

    parent = await state_manager.task_state.get_task(parent_id)
    if parent is None:
        # The parent's blob has aged out (Cleaner's completed_task_age) — its results are
        # gone, so there is nothing to route on and no fix can recover this.
        raise RouterError(
            f"Cannot re-run router '{spec.router}': parent task {parent_id} no longer exists, "
            "so its results are unavailable. The DAG run must be re-submitted."
        )

    if stored.mode is RouterMode.PER_ITEM:
        return await _rerun_per_item_router(state_manager, parent, stored)

    chosen = select_candidate(spec, parent.results, parent, mode=RouterMode.SIMPLE)
    if chosen is None:
        logger.info("Router '%s' re-run on task %s declined to route.", spec.router, parent_id)
        return {"routed": None}

    submitted = await submit_router_choice(state_manager, parent, spec, chosen)
    logger.info(
        "Router '%s' re-run on task %s routed to %s (%s).",
        spec.router,
        parent_id,
        submitted.name,
        submitted.id,
    )
    return {"routed": str(submitted.id), "task": submitted.name, "queue": submitted.queue}


async def _rerun_per_item_router(
    state_manager: StateManager,
    parent: Task,
    stored: RouterPlaceholderParams,
) -> dict[str, Any]:
    """
    Re-drive a per-item fan-out whose router failed.

    The fan-out is rebuilt from the ``DynamicFanOutCallback`` stored on the placeholder
    rather than re-read from the parent's spec: the parent is COMPLETED and its callbacks
    were already consumed, and a resume should retry what actually failed.

    No fan-in obligations are passed (``[]``): the placeholder holds the parent's
    ``FanInCallback``s itself and discharges them on completion, so handing the new
    collector the same keys would make two successors claim one obligation.

    A second failure propagates — the task is re-recorded FAILED and the run stays
    resumable, so a repeated resume after a repeated bad deploy behaves like the first.
    """
    cb = stored.fanout_callback
    assert cb is not None  # noqa: S101 -- guaranteed by RouterPlaceholderParams' validator
    delegated = await TaskProcessor(state_manager)._handle_declarative_fanout(parent, cb, [])
    router_name = stored.router_spec.router
    logger.info("Per-item router '%s' re-run on task %s re-drove its fan-out.", router_name, parent.id)
    # ``routed`` is a task id in simple mode; there is no single task here, so this
    # reports the mode instead and leaves ``routed`` for what the simple path means by it.
    return {"routed": None, "mode": RouterMode.PER_ITEM.value, "fan_ins_delegated": sorted(delegated)}


def register_system_tasks() -> None:
    """
    Register jobbers' own tasks.

    Idempotent; called at worker/manager startup and by ``reset_registry``.
    """
    register_task(
        name=RERUN_ROUTER_TASK,
        version=0,
        # A router is pure over persisted results, so an automatic retry on a timer fails
        # identically — only a deploy changes the outcome. "Retry" here means an operator
        # resume, not a retry budget. The one transient case (an unregistered router
        # mid-rolling-deploy) is recorded as `retryable` on the placeholder for an operator
        # to act on, rather than burned through here.
        max_retries=0,
        # SAVE so a halted routing is visible in the DLQ alongside the DAG run view. The
        # degraded (COMPLETED) placeholder never reaches the DLQ regardless — a completed
        # task in a dead-letter queue would invert what the DLQ means.
        dead_letter_policy=DeadLetterPolicy.SAVE,
        max_concurrent=None,
        _system=True,
    )(rerun_router)
