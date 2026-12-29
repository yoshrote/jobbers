"""Central SQLAlchemy DDL definitions for the Jobbers schema."""

from __future__ import annotations

from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    Text,
)

metadata = MetaData()

# ---------------------------------------------------------------------------
# Routing tables (feature: "routing")
# ---------------------------------------------------------------------------

roles = Table(
    "roles",
    metadata,
    Column("name", String, primary_key=True),
)

queues = Table(
    "queues",
    metadata,
    Column("name", String, primary_key=True),
    Column("max_concurrent", Integer, nullable=True),
    Column("rate_numerator", Integer, nullable=True),
    Column("rate_denominator", Integer, nullable=True),
    Column("rate_period", String, nullable=True),
    Column("paused", Boolean, nullable=False, server_default="0"),
    Column("priority", Integer, nullable=False, server_default="0"),
)

role_queues = Table(
    "role_queues",
    metadata,
    Column(
        "role",
        String,
        ForeignKey("roles.name", ondelete="CASCADE"),
        nullable=False,
        primary_key=True,
    ),
    Column(
        "queue",
        String,
        ForeignKey("queues.name", ondelete="CASCADE"),
        nullable=False,
        primary_key=True,
    ),
)

Index("idx_role_queues_role_queue", role_queues.c.role, role_queues.c.queue)

# ---------------------------------------------------------------------------
# Task state tables (feature: "task_state")
# ---------------------------------------------------------------------------

tasks = Table(
    "tasks",
    metadata,
    Column("id", String(26), primary_key=True),
    Column("name", String, nullable=False),
    Column("queue", String, nullable=False),
    Column("version", Integer, nullable=False),
    Column("parameters", Text, nullable=False, default="{}"),
    Column("results", Text, nullable=False, default="{}"),
    Column("errors", Text, nullable=False, default="[]"),
    Column("status", String, nullable=False),
    Column("retry_attempt", Integer, nullable=False, default=0),
    Column("submitted_at", DateTime(timezone=True), nullable=True),
    Column("retried_at", DateTime(timezone=True), nullable=True),
    Column("started_at", DateTime(timezone=True), nullable=True),
    Column("heartbeat_at", DateTime(timezone=True), nullable=True),
    # A user's cancel request, part of the heartbeat lease: set only while heartbeat_at is,
    # cleared with it. Never written by a record save (Task has no such field).
    Column("cancel_requested", Boolean, nullable=False, server_default="0"),
    Column("completed_at", DateTime(timezone=True), nullable=True),
    Column("parent_ids", Text, nullable=False, default="[]"),
    Column("cron_id", String(26), nullable=True),
    Column("dag_run_id", String(26), nullable=True),
    Column("dag_callbacks", Text, nullable=False, default="[]"),
    # The fan-out arm instance the task belongs to (Task.scope_id); NULL at a run's top level.
    Column("scope_id", String(26), nullable=True),
    # Copies of the registered TaskConfig's values (Task.attach_config), so the Cleaner can
    # detect stalls without importing the task module. Seconds; NULL means no heartbeat check.
    Column("max_heartbeat_interval", Float, nullable=True),
    Column("dead_letter_policy", String, nullable=False, server_default="none"),
    # Task.continuation_pending / Task.pending_fanout: post-processing to redo on resume.
    Column("continuation_pending", Boolean, nullable=False, server_default="0"),
    Column("pending_fanout", Text, nullable=True),
)

Index("idx_tasks_queue_submitted", tasks.c.queue, tasks.c.submitted_at)
Index("idx_tasks_queue_status", tasks.c.queue, tasks.c.status)
Index("idx_tasks_queue_status_submitted", tasks.c.queue, tasks.c.status, tasks.c.submitted_at)
Index("idx_tasks_queue_name_status", tasks.c.queue, tasks.c.name, tasks.c.status)
Index("idx_tasks_name_status", tasks.c.name, tasks.c.status)
Index("idx_tasks_dag_run_id", tasks.c.dag_run_id)
Index("idx_tasks_queue_heartbeat", tasks.c.queue, tasks.c.heartbeat_at)
Index("idx_tasks_status_completed", tasks.c.status, tasks.c.completed_at)
# The Cleaner's frozen-continuation check: the few tasks still flagged, not every
# retained completed task (which is all (status, completed_at) narrows it to).
# Two equality columns before the range, so a planner without statistics (SQLite)
# always ranks it above idx_tasks_status_completed rather than tying with it.
Index(
    "idx_tasks_continuation_pending",
    tasks.c.continuation_pending,
    tasks.c.status,
    tasks.c.completed_at,
)

# Saga writes (jobbers.models.saga) recorded with the task-state commit they follow and
# deleted once run: at most one per (kind, task). Holds only unfinished writes.
task_saga_writes = Table(
    "task_saga_writes",
    metadata,
    Column("kind", String, primary_key=True),
    Column("task_id", String(26), primary_key=True),
    Column("token", String(26), nullable=False),
    Column("recorded_at", DateTime(timezone=True), nullable=False),
    Column("at", DateTime(timezone=True), nullable=False),
)
Index("idx_task_saga_writes_recorded", task_saga_writes.c.kind, task_saga_writes.c.recorded_at)

task_queue = Table(
    "task_queue",
    metadata,
    Column(
        "task_id",
        String(26),
        ForeignKey("tasks.id", ondelete="CASCADE"),
        primary_key=True,
    ),
    Column("queue", String, nullable=False),
    Column("submitted_at", DateTime(timezone=True), nullable=False),
)

Index("idx_task_queue_queue_submitted", task_queue.c.queue, task_queue.c.submitted_at)

task_fan_in = Table(
    "task_fan_in",
    metadata,
    Column("fan_in_key", String, nullable=False, primary_key=True),
    Column("task_id", String(26), nullable=False, primary_key=True),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("completed", Boolean, nullable=False, server_default="0"),
    # The run the join belongs to, so clean_dag_runs can delete its rows with the run's.
    # fan_in_key alone is already unique; this is for cleanup, not lookup.
    Column("dag_run_id", String(26), nullable=True),
)

Index("idx_task_fan_in_created", task_fan_in.c.created_at)
Index("idx_task_fan_in_dag_run", task_fan_in.c.dag_run_id)

# Pure lock anchor, one row per fan_in_key, holding no data of its own -- mirrors
# rate_limit_anchors below. task_fan_in has no natural one-row-per-fan_in_key anchor
# (its rows are per-predecessor membership rows), so fan_in_complete locks this
# instead, the same way close_dag_run_task locks the single dag_runs row for a run.
fan_in_anchors = Table(
    "fan_in_anchors",
    metadata,
    Column("fan_in_key", String, primary_key=True),
    Column("dag_run_id", String(26), nullable=True),  # for clean_dag_runs, as on task_fan_in
)

Index("idx_fan_in_anchors_dag_run", fan_in_anchors.c.dag_run_id)

dag_runs = Table(
    "dag_runs",
    metadata,
    Column("dag_run_id", String(26), primary_key=True),
    Column("submitted_at", DateTime(timezone=True), nullable=False),
    Column("name", String, nullable=False, server_default=""),
    Column("status", String, nullable=False, server_default="running"),
    Column("completed_count", Integer, nullable=False, server_default="0"),
    Column("failed_count", Integer, nullable=False, server_default="0"),
    # Set once, idempotently, by StateManager.request_dag_cancellation. NULL means
    # cancellation was never requested for this run.
    Column("cancelled_at", DateTime(timezone=True), nullable=True),
)

Index("idx_dag_runs_submitted", dag_runs.c.submitted_at)

dag_run_pending = Table(
    "dag_run_pending",
    metadata,
    Column("dag_run_id", String(26), nullable=False, primary_key=True),
    Column("task_id", String(26), nullable=False, primary_key=True),
    Column("closed", Boolean, nullable=False, server_default="0"),
)

Index("idx_dag_run_pending_run", dag_run_pending.c.dag_run_id)

# One row per task with a recorded outcome in its run: "failed" (a stuck status) or
# "completed". dag_runs.failed_count/completed_count are these rows' counts, rewritten in
# the same transaction as any change here; recording an outcome twice changes nothing, and
# a task going back on its queue drops its row (see SQLTaskState._outcomes_in_session).
dag_run_outcomes = Table(
    "dag_run_outcomes",
    metadata,
    Column("dag_run_id", String(26), nullable=False, primary_key=True),
    Column("task_id", String(26), nullable=False, primary_key=True),
    Column("outcome", String, nullable=False),
)

# ---------------------------------------------------------------------------
# Arm-instance scopes (TaskStateProtocol's scope operations)
# ---------------------------------------------------------------------------

# One row per fan-out that dispatched. fanout_id is the collector's id. The row doubles
# as the lock anchor for the fan-out's open-instance countdown.
dag_fanouts = Table(
    "dag_fanouts",
    metadata,
    Column("fanout_id", String(26), primary_key=True),
    Column("dag_run_id", String(26), nullable=False),
    Column("open_instances", Integer, nullable=False),
)

Index("idx_dag_fanouts_run", dag_fanouts.c.dag_run_id)

# One row per scope that has had a task registered in it. fanout_id/item_index are NULL
# for a scope that is not an arm instance of a recorded fan-out. Locked FOR UPDATE by
# every close, which serialises concurrent closers in one arm instance.
dag_scopes = Table(
    "dag_scopes",
    metadata,
    Column("scope_id", String(26), primary_key=True),
    Column("dag_run_id", String(26), nullable=False),
    Column("fanout_id", String(26), nullable=True),
    Column("item_index", Integer, nullable=True),
    Column("pending_count", Integer, nullable=False, server_default="0"),
)

Index("idx_dag_scopes_run", dag_scopes.c.dag_run_id)

# A task's membership in its scope. `marked` = it registered a successor there, so it is
# not a terminal.
dag_scope_members = Table(
    "dag_scope_members",
    metadata,
    Column("scope_id", String(26), primary_key=True),
    Column("task_id", String(26), primary_key=True),
    Column("dag_run_id", String(26), nullable=False),
    Column("pending", Boolean, nullable=False, server_default="0"),
    Column("marked", Boolean, nullable=False, server_default="0"),
)

Index("idx_dag_scope_members_run", dag_scope_members.c.dag_run_id)

# The tasks that ended an arm instance: a fan-out collector's parents, read in
# (item_index, task_id) order.
dag_scope_terminals = Table(
    "dag_scope_terminals",
    metadata,
    Column("scope_id", String(26), primary_key=True),
    Column("task_id", String(26), primary_key=True),
    Column("dag_run_id", String(26), nullable=False),
    Column("fanout_id", String(26), nullable=False),
    Column("item_index", Integer, nullable=False),
)

Index("idx_dag_scope_terminals_fanout", dag_scope_terminals.c.fanout_id, dag_scope_terminals.c.item_index)

# Lock anchor only -- holds no rate-limit data itself. SELECT ... FOR UPDATE needs an
# existing row to lock, but rate_limit_entries may have zero rows for a queue (first
# submission, or window just emptied out). Without a guaranteed-present row, two
# concurrent submitters could both read "count < limit" before either inserts. Rows are
# lazily inserted on first rate-limited submission per queue and never cleaned up --
# bounded by queue count, not task count.
rate_limit_anchors = Table(
    "rate_limit_anchors",
    metadata,
    Column("queue", String, primary_key=True),
)

rate_limit_entries = Table(
    "rate_limit_entries",
    metadata,
    Column(
        "queue",
        String,
        ForeignKey("rate_limit_anchors.queue", ondelete="CASCADE"),
        primary_key=True,
    ),
    Column("task_id", String(26), primary_key=True),
    Column("submitted_at", DateTime(timezone=True), nullable=False),
)

Index("idx_rate_limit_entries_queue_submitted", rate_limit_entries.c.queue, rate_limit_entries.c.submitted_at)

# ---------------------------------------------------------------------------
# Dead-letter queue table (feature: "dead_letter")
# ---------------------------------------------------------------------------

dead_letter_queue = Table(
    "dead_letter_queue",
    metadata,
    Column("id", String(26), primary_key=True),
    Column("queue", String, nullable=False),
    Column("name", String, nullable=False),
    Column("version", Integer, nullable=False),
    Column("failed_at", DateTime(timezone=True), nullable=False),
    Column("task_data", Text, nullable=False),  # full serialised Task as JSON
)

Index("idx_dlq_failed_at", dead_letter_queue.c.failed_at)
Index("idx_dlq_queue", dead_letter_queue.c.queue)
Index("idx_dlq_name", dead_letter_queue.c.name)
Index("idx_dlq_queue_name", dead_letter_queue.c.queue, dead_letter_queue.c.name)

# ---------------------------------------------------------------------------
# Task scheduler table (feature: "task_schedule")
# ---------------------------------------------------------------------------

task_schedule = Table(
    "task_schedule",
    metadata,
    Column("task_id", String(26), primary_key=True),
    Column("queue", String, nullable=False),
    Column("task_data", Text, nullable=False),  # Task snapshot as JSON; self-contained
    Column("run_at", DateTime(timezone=True), nullable=False),
)

Index("idx_task_schedule_queue_run_at", task_schedule.c.queue, task_schedule.c.run_at)
Index("idx_task_schedule_run_at", task_schedule.c.run_at)

# ---------------------------------------------------------------------------
# Cron DAG scheduler tables (feature: "cron_dag")
# ---------------------------------------------------------------------------

cron_dag_entries = Table(
    "cron_dag_entries",
    metadata,
    Column("id", String(26), primary_key=True),
    Column("name", String, nullable=False),
    Column("cron_expr", String, nullable=False),
    Column("dag_spec", Text, nullable=False),  # CronDAGEntry.dag_spec as JSON
    Column("enabled", Boolean, nullable=False),
    Column("concurrency_policy", String, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("next_run_at", DateTime(timezone=True), nullable=True),  # NULL = acquired by scheduler
)

Index("idx_cron_dag_entries_next_run_at", cron_dag_entries.c.next_run_at)

cron_dag_active_runs = Table(
    "cron_dag_active_runs",
    metadata,
    Column(
        "cron_id",
        String(26),
        ForeignKey("cron_dag_entries.id", ondelete="CASCADE"),
        primary_key=True,
    ),
    Column("task_id", String(26), nullable=False),
    Column("expires_at", DateTime(timezone=True), nullable=False),
)

# Short-TTL mutex guarding one dispatch attempt for a cron entry -- distinct from (and
# much shorter-lived than) cron_dag_active_runs, which tracks how long a *dispatched
# run* is expected to take. Self-heals via expires_at if a dispatcher crashes mid-op.
cron_dispatch_locks = Table(
    "cron_dispatch_locks",
    metadata,
    Column(
        "cron_id",
        String(26),
        ForeignKey("cron_dag_entries.id", ondelete="CASCADE"),
        primary_key=True,
    ),
    Column("expires_at", DateTime(timezone=True), nullable=False),
)

# ---------------------------------------------------------------------------
# TABLE_GROUPS — maps feature name → list of tables for selective migrations
# ---------------------------------------------------------------------------

TABLE_GROUPS: dict[str, list[Table]] = {
    "routing": [roles, queues, role_queues],
    "task_state": [
        tasks,
        task_queue,
        task_saga_writes,
        task_fan_in,
        fan_in_anchors,
        dag_runs,
        dag_run_pending,
        dag_run_outcomes,
        dag_fanouts,
        dag_scopes,
        dag_scope_members,
        dag_scope_terminals,
        rate_limit_anchors,
        rate_limit_entries,
    ],
    "dead_letter": [dead_letter_queue],
    "task_schedule": [task_schedule],
    "cron_dag": [cron_dag_entries, cron_dag_active_runs, cron_dispatch_locks],
}
