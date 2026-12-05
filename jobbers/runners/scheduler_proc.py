"""
Scheduler runner: promotes due tasks from the TaskScheduler into their Redis queues.

Environment variables:
- SCHEDULER_POLL_INTERVAL: seconds to sleep between polls when no task is due (default 5.0)
- SCHEDULER_BATCH_SIZE: maximum number of tasks to acquire and dispatch per iteration (default 1)
- REDIS_URL: Redis connection URL (default redis://localhost:6379)
"""

from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import logging
import os
import sys
from typing import TYPE_CHECKING

from opentelemetry import metrics

from jobbers import db
from jobbers.adapters.static import StaticRoutingBackend
from jobbers.apps.loader import add_app_arguments, load_apps
from jobbers.utils.asyncio_config import asyncio_debug_enabled, install_uvloop
from jobbers.utils.otel import enable_otel, shutdown_otel

if TYPE_CHECKING:
    from jobbers.apps.loader import AppRuntime
    from jobbers.state_manager import StateManager

logger = logging.getLogger(__name__)
meter = metrics.get_meter(__name__)
dispatch_latency = meter.create_histogram(
    "scheduled_task_dispatch_latency_seconds",
    unit="s",
    description="Seconds between a task's scheduled run_at and when it is dispatched to its queue.",
)


async def main(
    poll_interval: float,
    config_interval: dt.timedelta,
    role: str,
    batch_size: int,
    state_manager: StateManager | None = None,
) -> None:
    if state_manager is None:
        state_manager = await db.init_state_manager()
    logger.info("Scheduler starting; poll_interval=%.1fs batch_size=%d", poll_interval, batch_size)
    queues: list[str] = []
    queues_fetched_at: dt.datetime = dt.datetime.min.replace(tzinfo=dt.UTC)
    while True:
        now = dt.datetime.now(dt.UTC)
        if now - queues_fetched_at >= config_interval:
            queues = list(await state_manager.get_queues(role))
            queues_fetched_at = now
        task_entries, cron_entries = await asyncio.gather(
            # queues=queues, not `queues if queues else None`: an empty list here means
            # "this role has no queues assigned right now" and must dispatch nothing, per
            # next_due_bulk's own contract (None = any queue, [] = none). Collapsing an
            # empty role's queues to None would dispatch scheduled tasks system-wide.
            state_manager.task_scheduler.next_due_bulk(batch_size, queues=queues),
            state_manager.cron_dag_scheduler.next_due_bulk(batch_size),
        )

        work_done = False

        if task_entries:
            work_done = True
            logger.info("Dispatching %d scheduled task(s)", len(task_entries))
            await asyncio.gather(*(state_manager.dispatch_scheduled_task(task) for task, _ in task_entries))
            for task, run_at in task_entries:
                dispatch_latency.record(
                    (now - run_at).total_seconds(),
                    {"queue": task.queue, "task_name": task.name},
                )

        if cron_entries:
            work_done = True
            enabled = [(entry, run_at) for entry, run_at in cron_entries if entry.enabled]
            if enabled:
                logger.info("Dispatching %d cron DAG(s)", len(enabled))
                await asyncio.gather(
                    *(state_manager.dispatch_cron_dag(entry, run_at) for entry, run_at in enabled)
                )
                for entry, run_at in enabled:
                    dispatch_latency.record(
                        (now - run_at).total_seconds(),
                        {"queue": entry.dag_spec.queue, "task_name": entry.dag_spec.name},
                    )
            # Disabled entries were already removed from cron-schedule by next_due_bulk;
            # reschedule them so they aren't lost.
            disabled = [(entry, run_at) for entry, run_at in cron_entries if not entry.enabled]
            if disabled:
                await state_manager.reschedule_cron_entries_bulk(disabled)

        if not work_done:
            await asyncio.sleep(poll_interval)


async def main_with_apps(
    runtime: AppRuntime, poll_interval: float, config_interval: dt.timedelta, role: str, batch_size: int
) -> None:
    """
    Run :func:`main` between the apps' startup and shutdown hooks.

    The state manager is initialized first, so startup hooks can use it (as in the
    Manager and Cleaner).
    """
    state_manager = await db.init_state_manager()
    await runtime.startup()
    try:
        await main(poll_interval, config_interval, role, batch_size, state_manager)
    finally:
        await runtime.shutdown()


def run() -> None:
    parser = argparse.ArgumentParser(description="Jobbers Scheduler")
    add_app_arguments(parser)
    parser.add_argument(
        "--static-config",
        metavar="FILE",
        default=None,
        help="Path to a JSON/YAML static routing config file. Implies ROUTING_BACKEND=static.",
    )
    args = parser.parse_args()

    handlers: list[logging.Handler] = [logging.StreamHandler(stream=sys.stdout)]
    enable_otel(handlers, service_name="jobbers-scheduler")
    logging.basicConfig(level=logging.INFO, handlers=handlers)

    runtime = load_apps("scheduler", args.apps, args.task_module)

    if args.static_config:
        db.register_routing_backend(StaticRoutingBackend.from_file(args.static_config))

    poll_interval = float(os.environ.get("SCHEDULER_POLL_INTERVAL", "5.0"))
    batch_size = int(os.environ.get("SCHEDULER_BATCH_SIZE", "1"))
    role = os.environ.get("SCHEDULER_ROLE", "default")
    config_interval = dt.timedelta(minutes=int(os.environ.get("SCHEDULER_CONFIG_REFRESH_INTERVAL", "3")))

    if install_uvloop():
        logger.info("uvloop installed as the event loop policy")

    try:
        asyncio.run(
            main_with_apps(runtime, poll_interval, config_interval, role, batch_size),
            debug=asyncio_debug_enabled(),
        )
    finally:
        shutdown_otel()
