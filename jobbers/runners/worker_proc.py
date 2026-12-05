from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import os
import signal
import sys
from typing import TYPE_CHECKING

from jobbers import db
from jobbers.adapters.static import StaticRoutingBackend
from jobbers.apps.loader import add_app_arguments, load_apps
from jobbers.constants import DEFAULT_CANCEL_POLL_INTERVAL, DEFAULT_POLL_INTERVAL
from jobbers.models.task_shutdown_policy import TaskShutdownPolicy
from jobbers.task_generator import TaskGenerator
from jobbers.task_processor import TaskProcessor
from jobbers.utils.asyncio_config import asyncio_debug_enabled, install_uvloop
from jobbers.utils.otel import enable_otel, shutdown_otel

if TYPE_CHECKING:
    from collections.abc import Callable

    from jobbers.apps.loader import AppRuntime
    from jobbers.models.task import Task
    from jobbers.state_manager import StateManager

logger = logging.getLogger(__name__)
"""
Important environment variables:
- WORKER_ROLE: Role of the worker (default is "default")
- WORKER_TTL: Time to live for the worker (in seconds) (default is 50)
- WORKER_CONCURRENT_TASKS: Maximum number of concurrent tasks to process (default is 5)

Command-line options other than the task module: --static-config, --poll-interval
(seconds an idle worker waits for a task before it re-reads its queues), and
--cancel-poll-interval (seconds between reads of the stored cancel requests).

Rate limiting should be implemented by limiting the creation of tasks rather
than on the consumption of tasks.
"""


async def _run_cancel_listener_supervised(state_manager: StateManager) -> None:
    """Run the cancellation listener, restarting it (with a short backoff) if it dies unexpectedly."""
    while True:
        try:
            await state_manager.cancels.run_cancel_listener()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception(
                "Cancellation listener crashed; restarting in 1s. "
                "Task cancellation was unavailable in the meantime."
            )
            await asyncio.sleep(1)


def _install_signal_handlers(
    loop: asyncio.AbstractEventLoop, handler: Callable[[], None]
) -> list[signal.Signals]:
    """Route SIGTERM and SIGINT to ``handler``; return the signals that took it."""
    registered: list[signal.Signals] = []
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, handler)
            registered.append(sig)
        except NotImplementedError:
            # add_signal_handler is POSIX-only (e.g. unsupported on Windows);
            # graceful shutdown is best-effort there.
            logger.warning("Signal handling for %s is not supported on this platform.", sig.name)
    return registered


async def _run_task(state_manager: StateManager, task: Task, semaphore: asyncio.Semaphore) -> None:
    """Run one task, then free its slot."""
    logger.debug("Running task: %s[%sv%s]", task.id, task.name, task.version)
    try:
        await TaskProcessor(state_manager).run(task)
    finally:
        semaphore.release()


async def _stop_watchers(*watchers: asyncio.Task[None]) -> None:
    """Cancel the background watchers and wait for each to end."""
    for watcher in watchers:
        watcher.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await watcher


async def _apply_shutdown_policies(active: dict[asyncio.Task[None], Task]) -> None:
    """Cancel each running task unless its ``on_shutdown`` policy is CONTINUE, then wait for all."""
    for t, running_task in active.items():
        policy = (
            running_task.task_config.on_shutdown
            if running_task.task_config is not None
            else TaskShutdownPolicy.STOP
        )
        if policy == TaskShutdownPolicy.CONTINUE:
            logger.info("Task %s has on_shutdown=continue; letting it finish.", running_task.id)
        else:
            t.cancel()
    if active:
        await asyncio.gather(*active, return_exceptions=True)


async def _shut_down(
    task_generator: TaskGenerator, active: dict[asyncio.Task[None], Task], *watchers: asyncio.Task[None]
) -> None:
    """
    Stop fetching, apply each running task's shutdown policy and wait for them, then stop the watchers.

    The cancel listener and poller keep running while tasks drain: a CONTINUE task
    finishing up can still be cancelled by a user, or aborted once the Cleaner marks it
    STALLED.
    """
    task_generator.stop()
    try:
        await _apply_shutdown_policies(active)
    finally:
        await _stop_watchers(*watchers)


async def main(
    poll_interval: float = DEFAULT_POLL_INTERVAL,
    cancel_poll_interval: float = DEFAULT_CANCEL_POLL_INTERVAL,
    state_manager: StateManager | None = None,
) -> None:
    num_concurrent = int(os.environ.get("WORKER_CONCURRENT_TASKS", 5))
    role = os.environ.get("WORKER_ROLE", "default")
    worker_ttl = int(os.environ.get("WORKER_TTL", 50))  # if 0, will run indefinitely
    if state_manager is None:
        state_manager = await db.init_state_manager()
    await state_manager.ensure_default_queue()
    task_generator = TaskGenerator(state_manager, role, max_tasks=worker_ttl, poll_interval=poll_interval)
    await task_generator.queues()  # warm up the refresh tag once

    semaphore = asyncio.Semaphore(num_concurrent)
    active: dict[asyncio.Task[None], Task] = {}
    shutdown_event = asyncio.Event()
    fetch_task: asyncio.Task[Task] | None = None

    def _request_shutdown() -> None:
        if shutdown_event.is_set():
            return
        logger.info("Shutdown signal received; draining in-flight tasks.")
        shutdown_event.set()
        # Interrupt a blocking queue pop immediately rather than waiting for the
        # next loop iteration to notice the event.
        if fetch_task is not None and not fetch_task.done():
            fetch_task.cancel()

    loop = asyncio.get_running_loop()
    registered_signals = _install_signal_handlers(loop, _request_shutdown)

    cancel_listener = asyncio.create_task(_run_cancel_listener_supervised(state_manager))
    cancel_poller = asyncio.create_task(state_manager.cancels.run_cancel_poller(cancel_poll_interval))
    try:
        while not shutdown_event.is_set():
            await semaphore.acquire()
            if shutdown_event.is_set():
                semaphore.release()
                break
            fetch_task = asyncio.ensure_future(anext(task_generator))
            try:
                task = await fetch_task
            except (StopAsyncIteration, asyncio.CancelledError):
                semaphore.release()
                break
            finally:
                fetch_task = None
            t = asyncio.create_task(_run_task(state_manager, task, semaphore))
            active[t] = task
            t.add_done_callback(lambda done: active.pop(done, None))
        if active and not shutdown_event.is_set():
            await asyncio.gather(*active, return_exceptions=True)
    finally:
        logger.info("Worker shutting down")
        for sig in registered_signals:
            loop.remove_signal_handler(sig)
        await _shut_down(task_generator, active, cancel_listener, cancel_poller)


async def main_with_apps(
    runtime: AppRuntime,
    poll_interval: float = DEFAULT_POLL_INTERVAL,
    cancel_poll_interval: float = DEFAULT_CANCEL_POLL_INTERVAL,
) -> None:
    """
    Run :func:`main` between the apps' startup and shutdown hooks.

    The state manager is initialized first, so startup hooks can use it (as in the
    Manager and Cleaner).
    """
    state_manager = await db.init_state_manager()
    await runtime.startup()
    try:
        await main(poll_interval, cancel_poll_interval, state_manager)
    finally:
        await runtime.shutdown()


def _positive_seconds(value: str) -> float:
    seconds = float(value)
    if seconds <= 0:
        raise argparse.ArgumentTypeError(f"must be a positive number of seconds, got {value}")
    return seconds


def run() -> None:
    parser = argparse.ArgumentParser(description="Jobbers Worker")
    add_app_arguments(parser)
    parser.add_argument(
        "--static-config",
        metavar="FILE",
        default=None,
        help="Path to a JSON/YAML static routing config file. Implies ROUTING_BACKEND=static.",
    )
    parser.add_argument(
        "--poll-interval",
        metavar="SECONDS",
        type=_positive_seconds,
        default=DEFAULT_POLL_INTERVAL,
        help=(
            "How long an idle worker waits for a task before it re-reads its queues: the "
            "timeout of Redis's blocking pop, and the wait between SQL's polls. A queue pause "
            "or role change reaches an idle worker within it; on SQL a new task can wait up to "
            f"it. Default {DEFAULT_POLL_INTERVAL}."
        ),
    )
    parser.add_argument(
        "--cancel-poll-interval",
        metavar="SECONDS",
        type=_positive_seconds,
        default=DEFAULT_CANCEL_POLL_INTERVAL,
        help=(
            "How often a worker reads the stored cancel requests for the tasks it is running, "
            "one store read per interval while it runs any: what lands a cancel whose broadcast "
            f"it missed. Default {DEFAULT_CANCEL_POLL_INTERVAL}."
        ),
    )
    args = parser.parse_args()

    handlers: list[logging.Handler] = [logging.StreamHandler(stream=sys.stdout)]
    enable_otel(handlers, service_name="jobbers-worker")
    logging.basicConfig(level=logging.INFO, handlers=handlers)
    logging.getLogger("jobbers").setLevel(logging.DEBUG)

    if install_uvloop():
        logger.info("uvloop installed as the event loop policy")

    runtime = load_apps("worker", args.apps, args.task_module)

    if args.static_config:
        db.register_routing_backend(StaticRoutingBackend.from_file(args.static_config))

    try:
        asyncio.run(
            main_with_apps(runtime, args.poll_interval, args.cancel_poll_interval),
            debug=asyncio_debug_enabled(),
        )
    finally:
        shutdown_otel()
