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
from jobbers.context import get_current_task
from jobbers.models.dag import RouterPlaceholderParams
from jobbers.models.router import RouterMode
from jobbers.models.task_config import DeadLetterPolicy
from jobbers.registry import register_task
from jobbers.spawn_markers import router_choice_markers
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
    partial fan-out to reconcile against and the callback can simply run again. Arm ids
    are freshly minted by that path. The collector keeps its spec id, which is free for
    exactly the same reason (the abandoned fan-out never created it), and must be kept so
    that any join downstream of the collector still finds the id it was initialised
    with.

    Inside a fan-out arm this task is pending in the arm's scope (it was registered there
    when the routing halted), so whatever it submits is registered as *its* successor and
    keeps the arm open. If the router declines, its parent -- not this task -- is recorded
    as the arm's terminal (``TaskProcessor._close_in_scope``).

    Running it again is safe, which matters because it can be stopped part way (a SIGTERM
    after the choice was submitted leaves it ``STALLED``, and a resume runs it again). The
    router picks the same candidate, under the same pre-assigned id, and submitting never
    overwrites a task: if the earlier run already submitted it, it is left alone,
    whatever it has done since. A per-item re-drive is skipped if the earlier run already
    dispatched the fan-out. The resume clears this task's registrant mark in its arm, as
    for any retried task, but that costs nothing: this task never reports itself as one
    of the arm's terminals (``TaskProcessor._close_in_scope``).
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

    rerun_id = get_current_task().id
    submitted = await submit_router_choice(
        state_manager,
        parent,
        spec,
        chosen,
        registrant=rerun_id,
        markers=router_choice_markers(spec, rerunning=rerun_id),
    )
    # The only marker is this task's own record, which router_choice_markers leaves out.
    assert submitted is not None  # noqa: S101 -- no markers: only a marker stops a spawn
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

    The fan-out dispatches in the parent's scope with this task as its registrant, so
    its collector counts as this task's successor and, in a nested fan-out, holds the
    enclosing arm open exactly as it would have the first time.

    A second routing failure propagates: this task fails (FAILED, stuck, still pending in
    its scope) and the run stays resumable, so a repeated resume after a repeated bad
    deploy behaves like the first. It must not write a fresh placeholder instead: the
    placeholder's id is this task's id, so the worker would overwrite it as COMPLETED
    when this task returned, and the arm would close with nothing in it.

    If the fan-out's collector already has a record, an earlier run of this task dispatched
    the fan-out (dispatch writes the collector in the same transaction as the arms, and the
    abandoned first attempt wrote nothing), so there is nothing left to do. Dispatching it
    again would submit a second set of arms.
    """
    cb = stored.fanout_callback
    assert cb is not None  # noqa: S101 -- guaranteed by RouterPlaceholderParams' validator
    router_name = stored.router_spec.router
    (collector,) = await state_manager.task_state.get_tasks_bulk([cb.collector.id])
    if collector is not None:
        logger.info(
            "Per-item router '%s' on task %s: its fan-out was already dispatched by an earlier run.",
            router_name,
            parent.id,
        )
        return {"routed": None, "mode": RouterMode.PER_ITEM.value}
    await TaskProcessor(state_manager)._handle_declarative_fanout(
        parent, cb, registrant=get_current_task().id, raise_router_errors=True
    )
    logger.info("Per-item router '%s' re-run on task %s re-drove its fan-out.", router_name, parent.id)
    # ``routed`` is a task id in simple mode; there is no single task here, so this
    # reports the mode instead and leaves ``routed`` for what the simple path means by it.
    return {"routed": None, "mode": RouterMode.PER_ITEM.value}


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
        # SAVE so a halted routing is visible in the DLQ alongside the DAG run view.
        dead_letter_policy=DeadLetterPolicy.SAVE,
        max_concurrent=None,
        _system=True,
    )(rerun_router)
