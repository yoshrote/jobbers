import argparse
import asyncio
import datetime as dt
import logging
import sys

from jobbers import db
from jobbers.adapters.static import StaticRoutingBackend
from jobbers.utils.asyncio_config import asyncio_debug_enabled, install_uvloop
from jobbers.utils.otel import enable_otel, shutdown_otel

logger = logging.getLogger(__name__)

parser = argparse.ArgumentParser(description="Jobbers Cleaner")
parser.add_argument(
    "--static-config",
    metavar="FILE",
    default=None,
    help="Path to a JSON/YAML static routing config file. Implies ROUTING_BACKEND=static.",
)
parser.add_argument(
    "--rate-limit-age",
    type=lambda x: dt.timedelta(seconds=int(x)),
    default=None,
    help="Rate limit age in seconds (default: 7 days)",
)
parser.add_argument(
    "--stale-time",
    type=lambda x: dt.timedelta(seconds=int(x)),
    default=None,
    help="Mark tasks as stalled if their heartbeat is older than this many seconds",
)
parser.add_argument(
    "--frozen-continuation-age",
    type=lambda x: dt.timedelta(seconds=int(x)),
    default=None,
    help=(
        "Mark CONTINUATION_FAILED any DAG task that completed more than this many seconds ago "
        "but whose post-processing never finished (its worker was killed after the function "
        "returned), so its run can be resumed. Must exceed the slowest post-processing, "
        "e.g. a large fan-out dispatch; 600 is a reasonable start."
    ),
)
parser.add_argument(
    "--unclaimed-task-age",
    type=lambda x: dt.timedelta(seconds=int(x)),
    default=None,
    help=(
        "Put back in its queue any task stored SUBMITTED more than this many seconds ago that "
        "is in no queue: a worker popped it and was killed before claiming it, so nothing "
        "would ever run it. Safe at any value (a worker's claim and the put-back cannot both "
        "apply); 300 is a reasonable start."
    ),
)
parser.add_argument(
    "--saga-write-age",
    type=lambda x: dt.timedelta(seconds=int(x)),
    default=None,
    help=(
        "Redo any scheduler or dead-letter-queue add recorded more than this many seconds ago "
        "that never finished: with that store on another datastore than the task state, its "
        "write follows the task state's commit, and a crash in between would leave a task "
        "scheduled but never dispatched, or failed but out of the DLQ. Safe at any value "
        "(both adds overwrite); 300 is a reasonable start."
    ),
)
parser.add_argument(
    "--dlq-age",
    type=lambda x: dt.timedelta(seconds=int(x)),
    default=None,
    help="Remove dead-letter queue entries older than this many seconds",
)
parser.add_argument(
    "--completed-task-age",
    type=lambda x: dt.timedelta(seconds=int(x)),
    default=None,
    help=(
        "Delete task blobs and heartbeat entries for terminal tasks older than this many seconds, "
        "and DAG runs (with their fan-in/scope tracking) submitted longer ago; "
        "a run with a task still submitted, started or scheduled is kept"
    ),
)
parser.add_argument(
    "--cancel-queued-tasks",
    action="store_true",
    default=False,
    help=(
        "Cancel every task waiting in a queue, for resetting queues in development. Tasks are "
        "taken off their queue and marked cancelled, so DAG runs record them. A task a worker "
        "picks up mid-reset runs instead; stop workers first for a clean slate."
    ),
)
parser.add_argument(
    "--clear-scheduled-and-dlq",
    action="store_true",
    default=False,
    help=(
        "Cancel every scheduled task (delayed retries and delayed submissions) and empty the "
        "dead letter queue, for resetting in development. DAG runs record the cancellations; "
        "failed tasks stay failed and resumable."
    ),
)
parser.add_argument(
    "--sweep-in-progress-dag-runs",
    action="store_true",
    default=False,
    help=(
        "With --completed-task-age, also delete DAG runs that still have tasks in flight. "
        "For developer environments: a swept run's remaining joins and collectors never fire."
    ),
)
parser.add_argument(
    "--recover-orphaned-scheduled",
    action="store_true",
    default=False,
    help="Re-add scheduled tasks orphaned by a crash between acquisition and dispatch.",
)
parser.add_argument(
    "--drop-stale-indexes",
    action="store_true",
    default=False,
    help="Drop RediSearch indexes left behind by older schema versions (RedisJSON backends only).",
)
parser.add_argument(
    "--report-stranded-scheduled",
    action="store_true",
    default=False,
    help=(
        "Read-only: log a warning for every deleted queue that still holds scheduled tasks. "
        "Those tasks are never dispatched until the queue is recreated and put in a role."
    ),
)
parser.add_argument(
    "--clean-orphaned-dlq",
    action="store_true",
    default=False,
    help="Remove dead-letter queue index entries whose task blob no longer exists (Redis/RedisJSON backends only).",
)


async def cleaner(args: argparse.Namespace) -> None:
    if args.static_config:
        db.register_routing_backend(StaticRoutingBackend.from_file(args.static_config))

    state_manager = await db.init_state_manager()
    await state_manager.clean(
        rate_limit_age=args.rate_limit_age,
        stale_time=args.stale_time,
        dlq_age=args.dlq_age,
        completed_task_age=args.completed_task_age,
        recover_orphaned_scheduled=args.recover_orphaned_scheduled,
        drop_stale_indexes=args.drop_stale_indexes,
        clean_orphaned_dlq=args.clean_orphaned_dlq,
        sweep_in_progress_dag_runs=args.sweep_in_progress_dag_runs,
        cancel_queued_tasks=args.cancel_queued_tasks,
        clear_scheduled_and_dlq=args.clear_scheduled_and_dlq,
        report_stranded_scheduled=args.report_stranded_scheduled,
        frozen_continuation_age=args.frozen_continuation_age,
        unclaimed_task_age=args.unclaimed_task_age,
        saga_write_age=args.saga_write_age,
    )


def run() -> None:
    handlers: list[logging.Handler] = [logging.StreamHandler(stream=sys.stdout)]
    enable_otel(handlers, service_name="jobbers-cleaner")

    logging.basicConfig(level=logging.INFO, handlers=handlers)
    logging.getLogger("jobbers").setLevel(logging.DEBUG)

    args = parser.parse_args()

    if install_uvloop():
        logger.info("uvloop installed as the event loop policy")

    loop = asyncio.get_event_loop()
    loop.set_debug(asyncio_debug_enabled())
    try:
        loop.run_until_complete(cleaner(args))
    finally:
        shutdown_otel()
