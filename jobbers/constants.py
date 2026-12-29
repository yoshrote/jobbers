import datetime as dt

TIME_ZERO = dt.datetime.fromtimestamp(0, dt.UTC)

# Reserved prefix for tasks jobbers ships and registers itself. User tasks may not claim
# it (enforced in registry.register_task). A double underscore rather than a dot because
# mermaid node labels constrain task names to [a-zA-Z_][a-zA-Z0-9_]* -- a dotted name
# would be unparseable as a label and would break diagram round-tripping.
SYSTEM_TASK_PREFIX = "jobbers__"

# The queue a task or DAG node lands on when none is named, and the role a worker takes
# when WORKER_ROLE is unset. Fixed names, not settings: an unlabelled mermaid edge means
# this queue in every deployment. StateManager.ensure_default_queue creates both at
# Manager and Worker startup when missing, and never overwrites them.
DEFAULT_QUEUE = "default"
DEFAULT_ROLE = "default"

# How long a worker waits for a task before it re-reads its queues (a pause, a role change,
# a capacity freed): the timeout of Redis's blocking pop, and the wait between SQL's
# polls. A worker's --poll-interval overrides it. Bounds how long a pause or role edit
# takes to reach an idle worker, and on SQL how long a task can wait for one.
DEFAULT_POLL_INTERVAL = 1.0

# How often a worker reads the stored cancel requests for the tasks it is running: the
# fallback for a cancel broadcast it missed (pub/sub delivers at most once). A worker's
# --cancel-poll-interval overrides it. Bounds how long a missed cancel takes to land.
DEFAULT_CANCEL_POLL_INTERVAL = 5.0

# Stands in for a router node whose selection failed. Re-runs the router against the
# parent's stored results when resumed; see jobbers/system_tasks.py.
RERUN_ROUTER_TASK = f"{SYSTEM_TASK_PREFIX}rerun_router"
