import datetime as dt

TIME_ZERO = dt.datetime.fromtimestamp(0, dt.UTC)

# Reserved prefix for tasks jobbers ships and registers itself. User tasks may not claim
# it (enforced in registry.register_task). A double underscore rather than a dot because
# mermaid node labels constrain task names to [a-zA-Z_][a-zA-Z0-9_]* -- a dotted name
# would be unparseable as a label and would break diagram round-tripping.
SYSTEM_TASK_PREFIX = "jobbers__"

# Stands in for a router node whose selection failed. Re-runs the router against the
# parent's stored results when resumed; see jobbers/system_tasks.py.
RERUN_ROUTER_TASK = f"{SYSTEM_TASK_PREFIX}rerun_router"

# How a DAG run tracks completion, written into the run's metadata when it is created.
# 1 = arm-instance scopes (a fan-out's collector waits on its arm instances, not on task
# ids). Nothing reads it yet: it exists so that a future change to tracking can tell old
# runs from new without guessing. There is no legacy path; a run without it predates
# scopes and is unsupported.
DAG_RUN_TRACKING_VERSION = 1
