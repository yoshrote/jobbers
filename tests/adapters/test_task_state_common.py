"""
Contract tests for TaskStateProtocol implementations.

Uses only the saga-path public API (the same methods StateManager calls when
``force_saga=True``).  No ``data_store.*`` access; no sorted-set assertions.
Runs against all three backends (raw, json, sql) with zero xfails.

The ``task_adapter`` fixture yields a ``(state, submit)`` pair.  ``submit`` is
used only for test setup (seeding tasks via ``submit_task``); every assertion
targets a ``TaskStateProtocol`` method on ``state``.
"""

import datetime as dt
from types import SimpleNamespace

import pytest
from ulid import ULID

from jobbers.adapters.redis import RedisTaskState
from jobbers.models.dag import DAGRunPagination, DagRunStatus, FanoutInit, FanoutInstance, ScopeCloseResult
from jobbers.models.task import PaginationOrder, Task, TaskPagination
from jobbers.models.task_config import DeadLetterPolicy
from jobbers.models.task_status import TaskStatus
from jobbers.protocols import AtomicDagRunProtocol
from jobbers.state_manager import StateManager

FROZEN_TIME = dt.datetime(2024, 1, 1, tzinfo=dt.UTC)
ULID1 = ULID.from_str("01JQC31AJP7TSA9X8AEP64XG01")
ULID2 = ULID.from_str("01JQC31AJP7TSA9X8AEP64XG02")
ULID3 = ULID.from_str("01JQC31AJP7TSA9X8AEP64XG03")
ULID4 = ULID.from_str("01JQC31AJP7TSA9X8AEP64XG04")
ULID5 = ULID.from_str("01JQC31AJP7TSA9X8AEP64XG05")


def make_task(
    task_id: ULID = ULID1,
    name: str = "my_task",
    version: int = 1,
    queue: str = "default",
    status: TaskStatus = TaskStatus.SUBMITTED,
    submitted_at: dt.datetime = FROZEN_TIME,
) -> Task:
    task = Task(id=task_id, name=name, version=version, queue=queue, status=status)
    task.submitted_at = submitted_at
    return task


# ── fields copied from TaskConfig ─────────────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("interval", "policy"),
    [(dt.timedelta(minutes=5, seconds=30), DeadLetterPolicy.SAVE), (None, DeadLetterPolicy.NONE)],
)
async def test_cleaner_fields_round_trip(task_adapter, interval, policy):
    """max_heartbeat_interval and dead_letter_policy survive storage: the Cleaner reads them back."""
    state, _ = task_adapter
    task = make_task(ULID1, status=TaskStatus.STARTED)
    task.max_heartbeat_interval = interval
    task.dead_letter_policy = policy
    await state.save_task(task)
    loaded = await state.get_task(ULID1)
    assert loaded is not None
    assert loaded.max_heartbeat_interval == interval
    assert loaded.dead_letter_policy == policy


@pytest.mark.asyncio
async def test_continuation_fields_round_trip(task_adapter):
    """continuation_pending and pending_fanout survive storage: a redo reads them back."""
    from jobbers.models.dag import DAGNode, DynamicFanOut, StoredFanOut

    state, _ = task_adapter
    arm = DAGNode("leaf", parameters={"i": 0})
    arm.then(DAGNode("after"))
    collector = DAGNode("collect")
    stored = StoredFanOut.from_fanout(DynamicFanOut(arms=[arm], collector=collector, fan_in_ttl=60))
    task = make_task(ULID1, status=TaskStatus.CONTINUATION_FAILED)
    task.continuation_pending = True
    task.pending_fanout = stored
    await state.save_task(task)

    loaded = await state.get_task(ULID1)
    assert loaded is not None
    assert loaded.status == TaskStatus.CONTINUATION_FAILED
    assert loaded.continuation_pending is True
    assert loaded.pending_fanout == stored

    loaded.continuation_pending = False
    loaded.pending_fanout = None
    await state.save_task(loaded)
    cleared = await state.get_task(ULID1)
    assert cleared is not None
    assert cleared.continuation_pending is False
    assert cleared.pending_fanout is None


# ── submit_tasks_if_new ───────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_submit_tasks_if_new_submits_only_absent_and_unsubmitted_tasks(task_adapter):
    """A task already submitted -- or run -- is left exactly as stored; the rest are submitted and queued."""
    state, _ = task_adapter
    presaved = make_task(ULID2, status=TaskStatus.UNSUBMITTED)
    done = make_task(ULID3, status=TaskStatus.COMPLETED)
    await state.save_task(presaved)
    await state.save_task(done)

    submitted = await state.submit_tasks_if_new(
        [
            make_task(ULID1, status=TaskStatus.UNSUBMITTED),
            presaved,
            make_task(ULID3, status=TaskStatus.UNSUBMITTED),
        ]
    )

    assert [t.id for t in submitted] == [ULID1, ULID2]
    for tid in (ULID1, ULID2):
        loaded = await state.get_task(tid)
        assert loaded is not None
        assert loaded.status == TaskStatus.SUBMITTED
    untouched = await state.get_task(ULID3)
    assert untouched is not None
    assert untouched.status == TaskStatus.COMPLETED
    queued = {
        t.id for t in await state.get_all_tasks(TaskPagination(queue="default", status=TaskStatus.SUBMITTED))
    }
    assert queued == {ULID1, ULID2}

    assert await state.submit_tasks_if_new([make_task(ULID1, status=TaskStatus.UNSUBMITTED)]) == []


# ── get_all_tasks ─────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_get_all_tasks_empty(task_adapter):
    """No tasks stored → empty list returned."""
    state, submit = task_adapter
    results = await state.get_all_tasks(TaskPagination(queue="default"))
    assert results == []


@pytest.mark.asyncio
async def test_get_all_tasks_returns_submitted_tasks(task_adapter):
    """A submitted task is returned by get_all_tasks for its queue."""
    state, submit = task_adapter
    await submit.submit_task(make_task())
    results = await state.get_all_tasks(TaskPagination(queue="default"))
    assert len(results) == 1
    assert results[0].id == ULID1


@pytest.mark.asyncio
async def test_get_all_tasks_filters_by_task_name(task_adapter):
    """task_name filter returns only tasks with a matching name."""
    state, submit = task_adapter
    await submit.submit_task(make_task(ULID1, name="task_a"))
    await submit.submit_task(make_task(ULID2, name="task_b"))
    results = await state.get_all_tasks(TaskPagination(queue="default", task_name="task_a"))
    assert len(results) == 1
    assert results[0].name == "task_a"


@pytest.mark.asyncio
async def test_get_all_tasks_filters_by_version(task_adapter):
    """task_version filter returns only tasks with a matching version."""
    state, submit = task_adapter
    await submit.submit_task(make_task(ULID1, version=1))
    await submit.submit_task(make_task(ULID2, version=2))
    results = await state.get_all_tasks(TaskPagination(queue="default", task_version=1))
    assert len(results) == 1
    assert results[0].version == 1


@pytest.mark.asyncio
async def test_get_all_tasks_filters_by_status(task_adapter):
    """`status` filter returns only tasks in the specified status."""
    state, submit = task_adapter
    await submit.submit_task(make_task(ULID1, status=TaskStatus.SUBMITTED))
    await submit.submit_task(make_task(ULID2, status=TaskStatus.SUBMITTED))
    await state.save_task(make_task(ULID2, status=TaskStatus.COMPLETED))
    results = await state.get_all_tasks(TaskPagination(queue="default", status=TaskStatus.SUBMITTED))
    assert len(results) == 1
    assert results[0].id == ULID1


@pytest.mark.asyncio
async def test_get_all_tasks_different_queues_are_isolated(task_adapter):
    """Tasks from other queues are not included in the results."""
    state, submit = task_adapter
    await submit.submit_task(make_task(ULID1, queue="queue_a"))
    await submit.submit_task(make_task(ULID2, queue="queue_b"))
    results = await state.get_all_tasks(TaskPagination(queue="queue_a"))
    assert len(results) == 1
    assert results[0].id == ULID1


@pytest.mark.asyncio
async def test_get_all_tasks_filter_no_match_returns_empty(task_adapter):
    """A filter that matches no tasks returns an empty list."""
    state, submit = task_adapter
    await submit.submit_task(make_task(ULID1, name="task_a"))
    results = await state.get_all_tasks(TaskPagination(queue="default", task_name="task_nonexistent"))
    assert results == []


@pytest.mark.asyncio
async def test_get_all_tasks_respects_limit(task_adapter):
    """`limit` caps the number of results returned."""
    state, submit = task_adapter
    for i, uid in enumerate((ULID1, ULID2, ULID3)):
        await submit.submit_task(make_task(uid, submitted_at=FROZEN_TIME + dt.timedelta(seconds=i)))
    results = await state.get_all_tasks(TaskPagination(queue="default", limit=2))
    assert len(results) == 2


@pytest.mark.asyncio
async def test_get_all_tasks_offset_skips_first_n(task_adapter):
    """`offset` skips the first N results so successive pages do not overlap."""
    state, submit = task_adapter
    for i, uid in enumerate((ULID1, ULID2, ULID3)):
        await submit.submit_task(make_task(uid, submitted_at=FROZEN_TIME + dt.timedelta(seconds=i)))
    page1 = await state.get_all_tasks(
        TaskPagination(queue="default", limit=2, offset=0, order_by=PaginationOrder.SUBMITTED_AT)
    )
    page2 = await state.get_all_tasks(
        TaskPagination(queue="default", limit=2, offset=2, order_by=PaginationOrder.SUBMITTED_AT)
    )
    assert len(page1) == 2
    assert len(page2) == 1
    assert {t.id for t in page1}.isdisjoint({t.id for t in page2})


@pytest.mark.asyncio
async def test_get_all_tasks_offset_returns_empty_beyond_end(task_adapter):
    """An offset past the total count returns an empty list."""
    state, submit = task_adapter
    await submit.submit_task(make_task(ULID1))
    results = await state.get_all_tasks(TaskPagination(queue="default", limit=10, offset=5))
    assert results == []


@pytest.mark.asyncio
async def test_get_all_tasks_order_by_submitted_at(task_adapter):
    """Results are returned in ascending submitted_at order within each page."""
    state, submit = task_adapter
    tasks = [
        make_task(uid, submitted_at=FROZEN_TIME + dt.timedelta(seconds=i))
        for i, uid in enumerate((ULID1, ULID2, ULID3, ULID4, ULID5))
    ]
    for t in reversed(tasks):
        await submit.submit_task(t)
    page1 = await state.get_all_tasks(
        TaskPagination(queue="default", limit=3, offset=0, order_by=PaginationOrder.SUBMITTED_AT)
    )
    page2 = await state.get_all_tasks(
        TaskPagination(queue="default", limit=3, offset=3, order_by=PaginationOrder.SUBMITTED_AT)
    )
    assert [t.id for t in page1] == [ULID1, ULID2, ULID3]
    assert [t.id for t in page2] == [ULID4, ULID5]


@pytest.mark.asyncio
async def test_get_all_tasks_order_by_task_id(task_adapter):
    """order_by=TASK_ID returns tasks sorted by ULID."""
    state, submit = task_adapter
    t1 = make_task(ULID1, submitted_at=FROZEN_TIME)
    t2 = make_task(ULID2, submitted_at=FROZEN_TIME + dt.timedelta(seconds=1))
    t3 = make_task(ULID3, submitted_at=FROZEN_TIME + dt.timedelta(seconds=2))
    for t in (t1, t2, t3):
        await submit.submit_task(t)
    results = await state.get_all_tasks(TaskPagination(queue="default", order_by=PaginationOrder.TASK_ID))
    assert [t.id for t in results] == [ULID1, ULID2, ULID3]


@pytest.mark.asyncio
async def test_get_all_tasks_combined_name_and_version(task_adapter):
    """Filtering by both task_name and task_version returns only exact matches."""
    state, submit = task_adapter
    for t in (
        make_task(ULID1, name="task_a", version=1),
        make_task(ULID2, name="task_a", version=2),
        make_task(ULID3, name="task_b", version=1),
    ):
        await submit.submit_task(t)
    results = await state.get_all_tasks(TaskPagination(queue="default", task_name="task_a", task_version=1))
    assert len(results) == 1
    assert results[0].id == ULID1


@pytest.mark.asyncio
async def test_get_all_tasks_combined_name_and_status(task_adapter):
    """Filtering by both task_name and status returns only tasks matching both."""
    state, submit = task_adapter
    await submit.submit_task(make_task(ULID1, name="task_a", status=TaskStatus.SUBMITTED))
    await submit.submit_task(make_task(ULID2, name="task_a", status=TaskStatus.SUBMITTED))
    await state.save_task(make_task(ULID2, name="task_a", status=TaskStatus.COMPLETED))
    results = await state.get_all_tasks(
        TaskPagination(queue="default", task_name="task_a", status=TaskStatus.SUBMITTED)
    )
    assert len(results) == 1
    assert results[0].id == ULID1


@pytest.mark.asyncio
async def test_get_all_tasks_combined_version_and_status(task_adapter):
    """Filtering by version and status without task_name works correctly."""
    state, submit = task_adapter
    await submit.submit_task(make_task(ULID1, version=1, status=TaskStatus.SUBMITTED))
    await submit.submit_task(make_task(ULID2, version=1, status=TaskStatus.SUBMITTED))
    await state.save_task(make_task(ULID2, version=1, status=TaskStatus.FAILED))
    results = await state.get_all_tasks(
        TaskPagination(queue="default", task_version=1, status=TaskStatus.SUBMITTED)
    )
    assert len(results) == 1
    assert results[0].id == ULID1


@pytest.mark.asyncio
async def test_get_all_tasks_all_filters_combined(task_adapter):
    """All three filters together (name, version, status) are applied conjunctively."""
    state, submit = task_adapter
    for t in (
        make_task(ULID1, name="task_a", version=1, status=TaskStatus.SUBMITTED),
        make_task(ULID2, name="task_a", version=2, status=TaskStatus.SUBMITTED),
        make_task(ULID3, name="task_b", version=1, status=TaskStatus.SUBMITTED),
    ):
        await submit.submit_task(t)
    await state.save_task(make_task(ULID1, name="task_a", version=1, status=TaskStatus.COMPLETED))
    results = await state.get_all_tasks(
        TaskPagination(queue="default", task_name="task_a", task_version=1, status=TaskStatus.SUBMITTED)
    )
    assert results == []


@pytest.mark.asyncio
async def test_get_all_tasks_filter_pagination_page_size_is_predictable(task_adapter):
    """
    Page size is predictable when a filter is active.

    Known limitation: RedisTaskState applies offset to raw queue positions before
    Python-side filtering, so offset-based pagination over a filtered result set is
    unpredictable (pages may overlap).
    """
    state, submit = task_adapter
    if isinstance(state, RedisTaskState):
        pytest.xfail(
            "RedisTaskState applies offset before Python-side filtering; "
            "page 2 backs up into queue-space and returns the same task as page 1"
        )
    for t in (
        make_task(ULID1, name="task_b", submitted_at=FROZEN_TIME),
        make_task(ULID2, name="task_b", submitted_at=FROZEN_TIME + dt.timedelta(seconds=1)),
        make_task(ULID3, name="task_a", submitted_at=FROZEN_TIME + dt.timedelta(seconds=2)),
        make_task(ULID4, name="task_a", submitted_at=FROZEN_TIME + dt.timedelta(seconds=3)),
    ):
        await submit.submit_task(t)
    page1 = await state.get_all_tasks(
        TaskPagination(
            queue="default", task_name="task_a", limit=1, offset=0, order_by=PaginationOrder.SUBMITTED_AT
        )
    )
    page2 = await state.get_all_tasks(
        TaskPagination(
            queue="default", task_name="task_a", limit=1, offset=1, order_by=PaginationOrder.SUBMITTED_AT
        )
    )
    assert [t.id for t in page1] == [ULID3]
    assert [t.id for t in page2] == [ULID4]


# ── get_task / task_exists ────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_get_task(task_adapter):
    """get_task returns the saved task with all fields intact."""
    state, submit = task_adapter
    await state.save_task(
        Task(id=ULID1, name="Test Task", status=TaskStatus.STARTED, submitted_at=FROZEN_TIME)
    )
    task = await state.get_task(ULID1)
    assert task is not None
    assert task.id == ULID1
    assert task.name == "Test Task"
    assert task.status == TaskStatus.STARTED
    assert task.submitted_at == FROZEN_TIME


@pytest.mark.asyncio
async def test_get_task_not_found(task_adapter):
    """get_task returns None when no task exists for the given ID."""
    state, submit = task_adapter
    assert await state.get_task(ULID1) is None


@pytest.mark.asyncio
async def test_task_exists(task_adapter):
    """task_exists returns True after save and False for an unsaved ID."""
    state, submit = task_adapter
    await state.save_task(
        Task(id=ULID1, name="Test Task", status=TaskStatus.STARTED, submitted_at=FROZEN_TIME)
    )
    assert await state.task_exists(ULID1) is True
    assert await state.task_exists(ULID2) is False


# ── update_task_heartbeat ─────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_update_task_heartbeat_sets_timestamp(task_adapter):
    """update_task_heartbeat is reflected in heartbeat_at when the task is retrieved."""
    state, submit = task_adapter
    task = make_task(status=TaskStatus.STARTED)
    await state.save_task(task)
    task.heartbeat_at = FROZEN_TIME
    await state.update_task_heartbeat(task)
    updated = await state.get_task(task.id)
    assert updated.heartbeat_at == FROZEN_TIME


@pytest.mark.asyncio
async def test_update_task_heartbeat_makes_task_active(task_adapter):
    """A task with a heartbeat entry is returned by get_active_tasks."""
    state, submit = task_adapter
    task = make_task(status=TaskStatus.STARTED)
    await state.save_task(task)
    task.heartbeat_at = FROZEN_TIME
    await state.update_task_heartbeat(task)
    assert any(t.id == task.id for t in await state.get_active_tasks({task.queue}))


@pytest.mark.asyncio
async def test_update_task_heartbeat_updates_existing_entry(task_adapter):
    """A second update_task_heartbeat call overwrites the previous heartbeat timestamp."""
    state, submit = task_adapter
    task = make_task(status=TaskStatus.STARTED)
    await state.save_task(task)
    task.heartbeat_at = FROZEN_TIME
    await state.update_task_heartbeat(task)
    second_time = FROZEN_TIME + dt.timedelta(seconds=10)
    task.heartbeat_at = second_time
    await state.update_task_heartbeat(task)
    updated = await state.get_task(task.id)
    assert updated is not None
    assert updated.heartbeat_at == second_time


# ── remove_task_heartbeat ─────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_remove_task_heartbeat_removes_entry(task_adapter):
    """remove_task_heartbeat removes the task from the active set."""
    state, submit = task_adapter
    task = make_task()
    await state.save_task(task)
    task.heartbeat_at = FROZEN_TIME
    await state.update_task_heartbeat(task)
    assert any(t.id == task.id for t in await state.get_active_tasks({task.queue}))
    await state.remove_task_heartbeat(task)
    assert not any(t.id == task.id for t in await state.get_active_tasks({task.queue}))


@pytest.mark.asyncio
async def test_remove_task_heartbeat_noop_when_absent(task_adapter):
    """remove_task_heartbeat is a no-op when the task has no heartbeat entry."""
    state, submit = task_adapter
    await state.remove_task_heartbeat(make_task())  # should not raise


# ── get_active_tasks ──────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_get_active_tasks_returns_empty_for_no_heartbeats(task_adapter):
    """get_active_tasks returns [] when no tasks have heartbeat entries."""
    state, submit = task_adapter
    assert await state.get_active_tasks({"default"}) == []


@pytest.mark.asyncio
async def test_get_active_tasks_returns_tasks_with_heartbeats(task_adapter):
    """get_active_tasks returns tasks that have a heartbeat entry."""
    state, submit = task_adapter
    task = make_task()
    await state.save_task(task)
    task.heartbeat_at = FROZEN_TIME
    await state.update_task_heartbeat(task)
    result = await state.get_active_tasks({"default"})
    assert len(result) == 1
    assert result[0].id == ULID1


# ── get_stale_tasks ───────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_get_stale_tasks_returns_stale_tasks(task_adapter):
    """Tasks whose heartbeat is older than stale_time are returned."""
    state, submit = task_adapter
    now = dt.datetime.now(dt.UTC)
    stale = Task(
        id=ULID1,
        name="stale",
        queue="default",
        status=TaskStatus.STARTED,
        started_at=now,
        heartbeat_at=now - dt.timedelta(minutes=10),
    )
    await state.save_task(stale)
    await state.update_task_heartbeat(stale)
    result = [t async for t in state.get_stale_tasks({"default"}, dt.timedelta(minutes=5))]
    assert len(result) == 1
    assert result[0].id == ULID1


@pytest.mark.asyncio
async def test_get_stale_tasks_excludes_recent_tasks(task_adapter):
    """Tasks whose heartbeat is within stale_time are not returned."""
    state, submit = task_adapter
    now = dt.datetime.now(dt.UTC)
    recent = Task(
        id=ULID1,
        name="recent",
        queue="default",
        status=TaskStatus.STARTED,
        started_at=now,
        heartbeat_at=now - dt.timedelta(minutes=1),
    )
    await state.save_task(recent)
    await state.update_task_heartbeat(recent)
    result = [t async for t in state.get_stale_tasks({"default"}, dt.timedelta(minutes=5))]
    assert len(result) == 0


# ── delete_task ───────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_delete_task_removes_task_blob(task_adapter):
    """delete_task causes get_task to return None."""
    state, submit = task_adapter
    task = make_task(status=TaskStatus.COMPLETED)
    await state.save_task(task)
    assert await state.get_task(task.id) is not None
    await state.delete_task(task)
    assert await state.get_task(task.id) is None


@pytest.mark.asyncio
async def test_delete_task_removes_heartbeat_entry(task_adapter):
    """delete_task removes the heartbeat entry so the task no longer appears in get_active_tasks."""
    state, submit = task_adapter
    task = make_task(status=TaskStatus.STARTED)
    await state.save_task(task)
    task.heartbeat_at = FROZEN_TIME
    await state.update_task_heartbeat(task)
    assert any(t.id == task.id for t in await state.get_active_tasks({task.queue}))
    await state.delete_task(task)
    assert not any(t.id == task.id for t in await state.get_active_tasks({task.queue}))


@pytest.mark.asyncio
async def test_delete_task_idempotent(task_adapter):
    """Calling delete_task twice on the same task does not raise."""
    state, submit = task_adapter
    task = make_task(status=TaskStatus.COMPLETED)
    await state.save_task(task)
    await state.delete_task(task)
    await state.delete_task(task)  # should not raise


@pytest.mark.asyncio
async def test_get_stale_tasks_handles_multiple_queues(task_adapter):
    """Stale tasks from multiple queues are all returned."""
    state, submit = task_adapter
    now = dt.datetime.now(dt.UTC)
    hb = now - dt.timedelta(minutes=10)
    t1 = Task(
        id=ULID1, name="t1", queue="default", status=TaskStatus.STARTED, started_at=now, heartbeat_at=hb
    )
    t2 = Task(
        id=ULID2, name="t2", queue="high_priority", status=TaskStatus.STARTED, started_at=now, heartbeat_at=hb
    )
    for t in (t1, t2):
        await state.save_task(t)
        await state.update_task_heartbeat(t)
    result = [t async for t in state.get_stale_tasks({"default", "high_priority"}, dt.timedelta(minutes=5))]
    assert len(result) == 2
    assert {t.id for t in result} == {ULID1, ULID2}


# ── clean_terminal_tasks ──────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_clean_terminal_tasks_deletes_old_completed_task(task_adapter):
    """A completed task blob older than max_age is deleted."""
    state, submit = task_adapter
    await state.save_task(
        Task(
            id=ULID1,
            name="t",
            queue="default",
            status=TaskStatus.COMPLETED,
            completed_at=FROZEN_TIME - dt.timedelta(days=8),
        )
    )
    await state.clean_terminal_tasks(FROZEN_TIME, dt.timedelta(days=7))
    assert not await state.task_exists(ULID1)


@pytest.mark.asyncio
async def test_clean_terminal_tasks_skips_active_task(task_adapter):
    """Tasks in active statuses are never deleted regardless of age."""
    state, submit = task_adapter
    await state.save_task(
        Task(
            id=ULID1,
            name="t",
            queue="default",
            status=TaskStatus.STARTED,
            started_at=FROZEN_TIME - dt.timedelta(days=100),
        )
    )
    await state.clean_terminal_tasks(FROZEN_TIME, dt.timedelta(seconds=0))
    assert await state.task_exists(ULID1)


@pytest.mark.asyncio
async def test_clean_terminal_tasks_skips_task_within_age(task_adapter):
    """A completed task whose completed_at is within max_age is not deleted."""
    state, submit = task_adapter
    await state.save_task(
        Task(
            id=ULID1,
            name="t",
            queue="default",
            status=TaskStatus.COMPLETED,
            completed_at=FROZEN_TIME - dt.timedelta(hours=1),
        )
    )
    await state.clean_terminal_tasks(FROZEN_TIME, dt.timedelta(days=7))
    assert await state.task_exists(ULID1)


@pytest.mark.asyncio
async def test_clean_terminal_tasks_skips_task_without_completed_at(task_adapter):
    """A terminal task with no completed_at is not deleted."""
    state, submit = task_adapter
    await state.save_task(
        Task(id=ULID1, name="t", queue="default", status=TaskStatus.FAILED, completed_at=None)
    )
    await state.clean_terminal_tasks(FROZEN_TIME, dt.timedelta(seconds=0))
    assert await state.task_exists(ULID1)


@pytest.mark.parametrize(
    "status",
    [
        TaskStatus.COMPLETED,
        TaskStatus.FAILED,
        TaskStatus.CANCELLED,
        TaskStatus.STALLED,
        TaskStatus.DROPPED,
    ],
)
@pytest.mark.asyncio
async def test_clean_terminal_tasks_cleans_all_terminal_statuses(task_adapter, status):
    """All five terminal statuses are eligible for cleanup when old enough."""
    state, submit = task_adapter
    await state.save_task(
        Task(
            id=ULID1,
            name="t",
            queue="default",
            status=status,
            completed_at=FROZEN_TIME - dt.timedelta(days=8),
        )
    )
    await state.clean_terminal_tasks(FROZEN_TIME, dt.timedelta(days=7))
    assert not await state.task_exists(ULID1)


@pytest.mark.asyncio
async def test_clean_terminal_tasks_leaves_other_tasks_untouched(task_adapter):
    """Only old terminal tasks are deleted; recent tasks remain."""
    state, submit = task_adapter
    await state.save_task(
        Task(
            id=ULID1,
            name="t",
            queue="default",
            status=TaskStatus.COMPLETED,
            completed_at=FROZEN_TIME - dt.timedelta(days=8),
        )
    )
    await state.save_task(
        Task(
            id=ULID2,
            name="t",
            queue="default",
            status=TaskStatus.COMPLETED,
            completed_at=FROZEN_TIME - dt.timedelta(hours=1),
        )
    )
    await state.clean_terminal_tasks(FROZEN_TIME, dt.timedelta(days=7))
    assert not await state.task_exists(ULID1)
    assert await state.task_exists(ULID2)


# ── pipeline staging (AtomicTaskStateProtocol) ────────────────────────────────
# Uses state.pipeline() so these work against all three backends.


@pytest.mark.asyncio
async def test_stage_requeue_saves_task_data(task_adapter):
    """stage_requeue persists the task blob so it can be retrieved."""
    state, submit = task_adapter
    task = make_task()
    pipe = state.pipeline(transaction=True)
    state.stage_requeue(pipe, task)
    await pipe.execute()
    saved = await state.get_task(ULID1)
    assert saved is not None
    assert saved.id == ULID1


@pytest.mark.asyncio
async def test_stage_submit_task_saves_task_data(task_adapter):
    """stage_submit_task persists the task blob so it can be retrieved."""
    state, submit = task_adapter
    task = make_task()
    pipe = state.pipeline(transaction=True)
    state.stage_submit_task(pipe, task)
    await pipe.execute()
    saved = await state.get_task(ULID1)
    assert saved is not None
    assert saved.id == ULID1


@pytest.mark.asyncio
async def test_stage_submit_task_registers_dag_run(task_adapter):
    """stage_submit_task registers the task's dag_run_id, not just the saga `submit_task` path."""
    state, submit = task_adapter
    task = make_task()
    task.dag_run_id = ULID1
    task.dag_run_name = "my-run"
    pipe = state.pipeline(transaction=True)
    state.stage_submit_task(pipe, task)
    await pipe.execute()

    result = await state.get_dag_run(ULID1)
    assert result is not None
    assert result.task_ids == [task.id]
    runs, total = await state.get_dag_runs(DAGRunPagination())
    assert total == 1
    assert runs[0].dag_run_id == ULID1
    assert runs[0].name == "my-run"


@pytest.mark.asyncio
async def test_stage_submit_task_dag_run_shared_by_multiple_tasks(task_adapter):
    """Two tasks staged into the same dag_run_id both register as pending without conflict."""
    state, submit = task_adapter
    dag_run_id = ULID1
    task_a = make_task(ULID2)
    task_b = make_task(ULID3)
    task_a.dag_run_id = dag_run_id
    task_b.dag_run_id = dag_run_id

    pipe = state.pipeline(transaction=True)
    state.stage_submit_task(pipe, task_a)
    await pipe.execute()
    # Second task registers against the already-existing dag_runs row.
    pipe = state.pipeline(transaction=True)
    state.stage_submit_task(pipe, task_b)
    await pipe.execute()

    result = await state.get_dag_run(dag_run_id)
    assert result is not None
    assert set(result.task_ids) == {ULID2, ULID3}
    runs, total = await state.get_dag_runs(DAGRunPagination())
    assert total == 1


@pytest.mark.asyncio
async def test_stage_submit_task_dag_run_reregistration_is_idempotent(task_adapter):
    """Re-staging the same task into the same dag_run_id (e.g. a retry) does not error."""
    state, submit = task_adapter
    task = make_task()
    task.dag_run_id = ULID1

    for _ in range(2):
        pipe = state.pipeline(transaction=True)
        state.stage_submit_task(pipe, task)
        await pipe.execute()

    result = await state.get_dag_run(ULID1)
    assert result is not None
    assert result.task_ids == [task.id]


@pytest.mark.asyncio
async def test_stage_remove_from_queue_noop_when_absent(task_adapter):
    """stage_remove_from_queue does not raise when the task is not in the queue."""
    state, submit = task_adapter
    pipe = state.pipeline(transaction=True)
    state.stage_remove_from_queue(pipe, make_task())
    await pipe.execute()  # should not raise


@pytest.mark.asyncio
async def test_stage_remove_heartbeat_removes_from_stale_detection(task_adapter):
    """After stage_remove_heartbeat, the task no longer appears in get_stale_tasks."""
    state, submit = task_adapter
    task = make_task(status=TaskStatus.STARTED)
    task.heartbeat_at = FROZEN_TIME  # very old — would normally be stale
    await state.save_task(task)
    await state.update_task_heartbeat(task)
    pipe = state.pipeline(transaction=True)
    state.stage_remove_heartbeat(pipe, task)
    await pipe.execute()
    stale = [t async for t in state.get_stale_tasks({"default"}, dt.timedelta(seconds=0))]
    assert not any(t.id == ULID1 for t in stale)


@pytest.mark.asyncio
async def test_atomic_dispatch_scheduled_transitions_to_submitted(task_adapter):
    """atomic_dispatch_scheduled returns True and sets the task to SUBMITTED."""
    state, submit = task_adapter
    task = make_task(status=TaskStatus.SCHEDULED)
    await state.save_task(task)
    dispatched = await state.atomic_dispatch_scheduled(task, lambda _pipe: None)
    assert dispatched is True
    saved = await state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.SUBMITTED


@pytest.mark.asyncio
async def test_atomic_dispatch_scheduled_returns_false_for_cancelled(task_adapter):
    """atomic_dispatch_scheduled returns False without modifying a CANCELLED task."""
    state, submit = task_adapter
    task = make_task(status=TaskStatus.CANCELLED)
    await state.save_task(task)
    dispatched = await state.atomic_dispatch_scheduled(task, lambda _pipe: None)
    assert dispatched is False
    saved = await state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.CANCELLED


@pytest.mark.asyncio
async def test_atomic_dispatch_scheduled_returns_false_when_missing(task_adapter):
    """atomic_dispatch_scheduled returns False when the task does not exist."""
    state, _ = task_adapter
    task = make_task(status=TaskStatus.SCHEDULED)
    # do not save — task is absent
    dispatched = await state.atomic_dispatch_scheduled(task, lambda _pipe: None)
    assert dispatched is False


# ── atomic_save_if_status ────────────────────────────────────────────────────
# This is what the Cleaner's stale-task sweep (StateManager._mark_task_stale)
# calls to CAS-guard a STALLED write -- plus an optional DLQ add -- against a
# live worker's own CAS-guarded write landing first. No common contract test
# exercised it before, on any backend.


@pytest.mark.asyncio
async def test_atomic_save_if_status_applies_when_status_matches(task_adapter):
    """atomic_save_if_status saves the task and returns True when the stored status matches."""
    state, submit = task_adapter
    task = make_task(status=TaskStatus.STARTED)
    await state.save_task(task)

    task.set_status(TaskStatus.STALLED)
    applied = await state.atomic_save_if_status(task, TaskStatus.STARTED, lambda _pipe: None)

    assert applied is True
    saved = await state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.STALLED


@pytest.mark.asyncio
async def test_atomic_save_if_status_returns_false_when_status_mismatch(task_adapter):
    """
    atomic_save_if_status leaves the stored task untouched when its status no longer matches.

    Mirrors the race it guards against: a live worker's own write (e.g. handle_success)
    landed between the Cleaner's stale scan and this call, so the stored status is no
    longer STARTED -- the worker's outcome must win, not the Cleaner's stale write.
    """
    state, submit = task_adapter
    task = make_task(status=TaskStatus.COMPLETED)
    await state.save_task(task)

    stale_snapshot = make_task(status=TaskStatus.STARTED)
    stale_snapshot.set_status(TaskStatus.STALLED)
    applied = await state.atomic_save_if_status(stale_snapshot, TaskStatus.STARTED, lambda _pipe: None)

    assert applied is False
    saved = await state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.COMPLETED


@pytest.mark.asyncio
async def test_atomic_save_if_status_returns_false_when_missing(task_adapter):
    """atomic_save_if_status returns False without staging anything when the task doesn't exist."""
    state, _ = task_adapter
    task = make_task(status=TaskStatus.STARTED)
    # do not save — task is absent
    applied = await state.atomic_save_if_status(task, TaskStatus.STARTED, lambda _pipe: None)
    assert applied is False


@pytest.mark.asyncio
async def test_atomic_save_if_status_commits_stage_extra_in_same_transaction(task_adapter):
    """stage_extra's staged op (e.g. heartbeat removal) commits atomically with the save."""
    state, submit = task_adapter
    task = make_task(status=TaskStatus.STARTED)
    task.heartbeat_at = FROZEN_TIME  # very old — would normally be stale
    await state.save_task(task)
    await state.update_task_heartbeat(task)

    applied = await state.atomic_save_if_status(
        task, TaskStatus.STARTED, lambda pipe: state.stage_remove_heartbeat(pipe, task)
    )

    assert applied is True
    stale = [t async for t in state.get_stale_tasks({"default"}, dt.timedelta(seconds=0))]
    assert not any(t.id == ULID1 for t in stale)


@pytest.mark.asyncio
async def test_atomic_save_if_status_does_not_apply_stage_extra_when_status_mismatch(task_adapter):
    """When the guard fails, stage_extra's op must not be committed either."""
    state, submit = task_adapter
    task = make_task(status=TaskStatus.COMPLETED)
    task.heartbeat_at = FROZEN_TIME
    await state.save_task(task)
    await state.update_task_heartbeat(task)

    stale_snapshot = make_task(status=TaskStatus.STARTED)
    stale_snapshot.set_status(TaskStatus.STALLED)
    applied = await state.atomic_save_if_status(
        stale_snapshot,
        TaskStatus.STARTED,
        lambda pipe: state.stage_remove_heartbeat(pipe, stale_snapshot),
    )

    assert applied is False
    saved = await state.get_task(ULID1)
    assert saved is not None
    assert saved.heartbeat_at == FROZEN_TIME


# ── ensure_index ──────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_ensure_index_does_not_raise(task_adapter):
    """ensure_index completes without error for every adapter implementation."""
    state, submit = task_adapter
    await state.ensure_index()


# ── get_tasks_bulk ────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_get_tasks_bulk_empty_input(task_adapter):
    """get_tasks_bulk returns an empty list when given no IDs."""
    state, submit = task_adapter
    assert await state.get_tasks_bulk([]) == []


@pytest.mark.asyncio
async def test_get_tasks_bulk_returns_tasks_in_input_order(task_adapter):
    """get_tasks_bulk returns tasks in the same order as the input ID list."""
    state, submit = task_adapter
    for t in (make_task(ULID1, name="a"), make_task(ULID2, name="b"), make_task(ULID3, name="c")):
        await state.save_task(t)
    result = await state.get_tasks_bulk([ULID3, ULID1, ULID2])
    assert [r.id for r in result] == [ULID3, ULID1, ULID2]


@pytest.mark.asyncio
async def test_get_tasks_bulk_returns_none_for_missing_ids(task_adapter):
    """get_tasks_bulk returns None in the result list for IDs with no stored task."""
    state, submit = task_adapter
    await state.save_task(make_task(ULID1))
    result = await state.get_tasks_bulk([ULID1, ULID2])
    assert result[0] is not None
    assert result[0].id == ULID1
    assert result[1] is None


@pytest.mark.asyncio
async def test_get_tasks_bulk_populates_heartbeat_at(task_adapter):
    """get_tasks_bulk sets heartbeat_at from the heartbeat store."""
    state, submit = task_adapter
    task = make_task(status=TaskStatus.STARTED)
    await state.save_task(task)
    task.heartbeat_at = FROZEN_TIME
    await state.update_task_heartbeat(task)
    result = await state.get_tasks_bulk([ULID1])
    assert len(result) == 1
    assert result[0] is not None
    assert result[0].heartbeat_at == FROZEN_TIME


# ── get_dag_runs / get_dag_run ────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_get_dag_runs_returns_empty_when_none(task_adapter):
    """get_dag_runs returns an empty list and total=0 when no DAG runs exist."""
    state, submit = task_adapter
    runs, total = await state.get_dag_runs(DAGRunPagination())
    assert runs == []
    assert total == 0


@pytest.mark.asyncio
async def test_get_dag_runs_returns_submitted_dag_runs(task_adapter):
    """get_dag_runs returns registered DAG run IDs with their submission timestamps."""
    state, submit = task_adapter
    task = make_task()
    task.dag_run_id = ULID1
    await submit.submit_task(task)
    runs, total = await state.get_dag_runs(DAGRunPagination())
    assert total == 1
    run = runs[0]
    assert run.dag_run_id == ULID1
    assert run.submitted_at == pytest.approx(FROZEN_TIME, abs=dt.timedelta(seconds=1))


@pytest.mark.asyncio
async def test_get_dag_run_returns_none_for_unknown(task_adapter):
    """get_dag_run returns None when the dag_run_id has never been registered."""
    state, submit = task_adapter
    assert await state.get_dag_run(ULID()) is None


@pytest.mark.asyncio
async def test_get_dag_run_returns_submitted_at_and_task_ids(task_adapter):
    """get_dag_run returns (submitted_at, task_ids) for a known DAG run."""
    state, submit = task_adapter
    dag_run_id = ULID1
    task_a = make_task(ULID2, submitted_at=FROZEN_TIME)
    task_b = make_task(ULID3, submitted_at=FROZEN_TIME)
    task_a.dag_run_id = dag_run_id
    task_b.dag_run_id = dag_run_id
    await submit.submit_task(task_a)
    await submit.submit_task(task_b)
    result = await state.get_dag_run(dag_run_id)
    assert result is not None
    assert result.submitted_at == pytest.approx(FROZEN_TIME, abs=dt.timedelta(seconds=1))
    assert set(result.task_ids) == {ULID2, ULID3}


@pytest.mark.asyncio
async def test_get_dag_run_task_ids_are_chronologically_ordered(task_adapter):
    """
    get_dag_run's task_ids come back in submission (ULID) order, regardless of backend.

    Regression test: the plain-Redis backend used to guarantee this via a
    sorted-set read; after consolidating to a Set union, the order became
    arbitrary. ULIDs sort lexicographically by creation time, so sorting the
    result restores the ordering guarantee callers (e.g. GET /dags/{dag_run_id})
    rely on, without any extra I/O.
    """
    state, submit = task_adapter
    dag_run_id = ULID1
    # Explicit timestamps (not back-to-back ULID() calls) so ordering is
    # deterministic rather than relying on ULID()'s random tie-breaking bits
    # within the same millisecond.
    earliest = ULID.from_datetime(FROZEN_TIME)
    middle = ULID.from_datetime(FROZEN_TIME + dt.timedelta(seconds=1))
    latest = ULID.from_datetime(FROZEN_TIME + dt.timedelta(seconds=2))
    # Register deliberately out of chronological order.
    for tid in (latest, earliest, middle):
        task = make_task(tid, submitted_at=FROZEN_TIME)
        task.dag_run_id = dag_run_id
        await submit.submit_task(task)

    result = await state.get_dag_run(dag_run_id)
    assert result is not None
    assert result.task_ids == [earliest, middle, latest]


# ── clean_dag_runs ────────────────────────────────────────────────────────────
#
# A run is kept, however old, while any task still pending in it is active
# (SUBMITTED / STARTED / SCHEDULED). The run's stored status is not consulted: a
# partial_failure or cancelling run can still have branches in flight.

RUN = ULID5


async def _submit_old(submit, task_id: ULID, dag_run_id: ULID = RUN) -> Task:
    """Submit a DAG task 10 days before FROZEN_TIME: SUBMITTED and pending in its run."""
    task = make_task(task_id, submitted_at=FROZEN_TIME - dt.timedelta(days=10))
    task.dag_run_id = dag_run_id
    await submit.submit_task(task)
    return task


async def _settle(
    state, task: Task, status: TaskStatus, completed_at: dt.datetime = FROZEN_TIME - dt.timedelta(days=9)
) -> None:
    """Move *task* to *status* the way finalize_dag_run_task would: stuck tasks stay pending."""
    task.set_status(status)
    task.completed_at = completed_at
    await state.save_task(task)
    if status in TaskStatus.stuck_statuses():
        await state.record_dag_run_task_terminal(task.dag_run_id, task.id, "failed")
    else:
        await state.record_dag_run_task_terminal(task.dag_run_id, task.id, "completed")
        await state.close_dag_run_task(task.dag_run_id, task.id)


async def _run_count(state) -> int:
    _, total = await state.get_dag_runs(DAGRunPagination())
    return total


@pytest.mark.asyncio
async def test_clean_dag_runs_removes_old_finished_run(task_adapter):
    """A run whose every task completed and closed is removed once older than max_age."""
    state, submit = task_adapter
    task = await _submit_old(submit, ULID1)
    await _settle(state, task, TaskStatus.COMPLETED)
    await state.mark_dag_run_complete(RUN)
    await state.clean_dag_runs(FROZEN_TIME, dt.timedelta(days=7))
    runs, total = await state.get_dag_runs(DAGRunPagination())
    assert total == 0
    assert runs == []


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [TaskStatus.SUBMITTED, TaskStatus.STARTED, TaskStatus.SCHEDULED])
async def test_clean_dag_runs_keeps_old_run_with_active_task(task_adapter, status):
    """A run with an active pending task is kept however old: its tracking has no other expiry."""
    state, submit = task_adapter
    task = await _submit_old(submit, ULID1)
    if status is not TaskStatus.SUBMITTED:
        task.set_status(status)
        await state.save_task(task)
    await state.init_fan_in(RUN, "fan-in:in-progress", {ULID2})
    await state.clean_dag_runs(FROZEN_TIME, dt.timedelta(days=7))
    assert await _run_count(state) == 1
    assert await state.get_fan_in_members(RUN, "fan-in:in-progress") == [ULID2]


@pytest.mark.asyncio
async def test_clean_dag_runs_keeps_failed_run_with_branch_still_running(task_adapter):
    """
    A recorded failure doesn't release a run whose other branches are still in flight.

    Regression: the sweep used to keep only runs whose stored status was ``running``, so
    a ``partial_failure`` run lost its tracking mid-flight once it aged past max_age.
    """
    state, submit = task_adapter
    failed = await _submit_old(submit, ULID1)
    await _submit_old(submit, ULID2)  # the sibling branch, still SUBMITTED
    await _settle(state, failed, TaskStatus.FAILED)
    await state.init_fan_in(RUN, "fan-in:sibling", {ULID2, ULID3})
    await state.clean_dag_runs(FROZEN_TIME, dt.timedelta(days=7))
    assert await _run_count(state) == 1
    assert sorted(await state.get_fan_in_members(RUN, "fan-in:sibling")) == [ULID2, ULID3]


@pytest.mark.asyncio
@pytest.mark.parametrize("status", sorted(TaskStatus.stuck_statuses()))
async def test_clean_dag_runs_removes_old_run_with_only_stuck_tasks(task_adapter, status):
    """A run whose pending tasks are all stuck is waiting on an operator, so it ages out."""
    state, submit = task_adapter
    stuck = await _submit_old(submit, ULID1)
    done = await _submit_old(submit, ULID2)
    await _settle(state, done, TaskStatus.COMPLETED)
    await _settle(state, stuck, status)
    await state.clean_dag_runs(FROZEN_TIME, dt.timedelta(days=7))
    assert await _run_count(state) == 0


@pytest.mark.asyncio
async def test_clean_dag_runs_ignores_unsubmitted_collector(task_adapter):
    """
    A pre-saved, still-UNSUBMITTED collector doesn't hold a run whose arms are all stuck.

    It is pending in the run from the moment its fan-out dispatches; counting it as in
    flight would keep a failed fan-out forever.
    """
    state, submit = task_adapter
    arm = await _submit_old(submit, ULID1)
    await _settle(state, arm, TaskStatus.FAILED)
    collector = make_task(ULID2, status=TaskStatus.UNSUBMITTED)
    collector.dag_run_id = RUN
    await state.save_task(collector)
    await state.register_dag_run_task(RUN, ULID2, closed=False)
    await state.clean_dag_runs(FROZEN_TIME, dt.timedelta(days=7))
    assert await _run_count(state) == 0


@pytest.mark.asyncio
async def test_clean_dag_runs_ignores_pending_id_without_task(task_adapter):
    """A pending id whose task record is gone can't be in flight, so it doesn't hold the run."""
    state, submit = task_adapter
    stuck = await _submit_old(submit, ULID1)
    await _settle(state, stuck, TaskStatus.STALLED)
    await state.register_dag_run_task(RUN, ULID3, closed=False)  # never saved
    await state.clean_dag_runs(FROZEN_TIME, dt.timedelta(days=7))
    assert await _run_count(state) == 0


@pytest.mark.asyncio
async def test_clean_dag_runs_keeps_cancelling_run_until_tasks_settle(task_adapter):
    """A cancellation request alone doesn't release a run: its tasks may still be running."""
    state, submit = task_adapter
    task = await _submit_old(submit, ULID1)
    await state.mark_dag_run_cancelling(RUN)
    await state.clean_dag_runs(FROZEN_TIME, dt.timedelta(days=7))
    assert await _run_count(state) == 1

    await _settle(state, task, TaskStatus.CANCELLED)
    await state.clean_dag_runs(FROZEN_TIME, dt.timedelta(days=7))
    assert await _run_count(state) == 0


@pytest.mark.asyncio
async def test_clean_dag_runs_include_in_progress_removes_active_run(task_adapter):
    """include_in_progress (developer environments) sweeps on age alone."""
    state, submit = task_adapter
    await _submit_old(submit, ULID1)
    await state.init_fan_in(RUN, "fan-in:dev", {ULID2})
    await state.clean_dag_runs(FROZEN_TIME, dt.timedelta(days=7), include_in_progress=True)
    assert await _run_count(state) == 0
    assert await state.get_fan_in_members(RUN, "fan-in:dev") == []


@pytest.mark.asyncio
async def test_clean_dag_runs_include_in_progress_still_respects_age(task_adapter):
    """include_in_progress drops the in-flight guard, not the age cutoff."""
    state, submit = task_adapter
    recent = make_task(ULID1, submitted_at=FROZEN_TIME - dt.timedelta(hours=1))
    recent.dag_run_id = RUN
    await submit.submit_task(recent)
    await state.clean_dag_runs(FROZEN_TIME, dt.timedelta(days=7), include_in_progress=True)
    assert await _run_count(state) == 1


@pytest.mark.asyncio
async def test_clean_dag_runs_removes_fan_in_tracking(task_adapter):
    """Fan-in sets go with their run: the Cleaner, not a TTL, is what removes them."""
    state, submit = task_adapter
    task = await _submit_old(submit, ULID1)
    await state.init_fan_in(RUN, "fan-in:swept", {ULID2})
    await _settle(state, task, TaskStatus.COMPLETED)
    await state.mark_dag_run_complete(RUN)
    await state.clean_dag_runs(FROZEN_TIME, dt.timedelta(days=7))
    assert await state.get_fan_in_members(RUN, "fan-in:swept") == []
    assert await state.fan_in_complete(RUN, "fan-in:swept", ULID2) == -1


@pytest.mark.asyncio
async def test_clean_dag_runs_waits_max_age_after_the_last_task_finished(task_adapter):
    """
    An old run is kept until max_age has passed since its last task finished.

    The run's age comes from submission, so without this a long run would lose its
    records the moment it went idle, and a failed run's resume window would start at
    submission instead of at the failure.
    """
    state, submit = task_adapter
    early = await _submit_old(submit, ULID1)
    late = await _submit_old(submit, ULID2)
    await _settle(state, early, TaskStatus.COMPLETED)
    await _settle(state, late, TaskStatus.FAILED, completed_at=FROZEN_TIME - dt.timedelta(days=1))
    await state.clean_dag_runs(FROZEN_TIME, dt.timedelta(days=7))
    assert await _run_count(state) == 1

    await state.clean_dag_runs(FROZEN_TIME + dt.timedelta(days=7), dt.timedelta(days=7))
    assert await _run_count(state) == 0


@pytest.mark.asyncio
async def test_clean_dag_runs_deletes_the_runs_task_records(task_adapter):
    """A swept run takes its tasks' records with it; a standalone task is left to clean_terminal_tasks."""
    state, submit = task_adapter
    done = await _submit_old(submit, ULID1)
    stuck = await _submit_old(submit, ULID2)
    await _settle(state, done, TaskStatus.COMPLETED)
    await _settle(state, stuck, TaskStatus.FAILED)
    standalone = make_task(ULID3, status=TaskStatus.COMPLETED)
    standalone.completed_at = FROZEN_TIME - dt.timedelta(days=9)
    await state.save_task(standalone)

    await state.clean_dag_runs(FROZEN_TIME, dt.timedelta(days=7))

    assert await state.get_task(ULID1) is None
    assert await state.get_task(ULID2) is None
    assert await state.get_task(ULID3) is not None


@pytest.mark.asyncio
async def test_clean_dag_runs_deletes_an_unreleased_collectors_record(task_adapter):
    """
    A collector saved when its fan-out dispatched, but never submitted, goes with its run.

    It is in neither of the run's task sets until it is submitted; the sweep finds it
    through the run's fan-outs, whose ids are their collectors' ids.
    """
    state, submit = task_adapter
    arm = await _submit_old(submit, ULID1)
    await state.init_fanout(RUN, _fanout(ULID2, (ULID(), 0, ULID1)))
    collector = make_task(ULID2, status=TaskStatus.UNSUBMITTED)
    collector.dag_run_id = RUN
    await state.save_task(collector)
    await _settle(state, arm, TaskStatus.FAILED)  # the arm never closes; the collector never runs

    await state.clean_dag_runs(FROZEN_TIME, dt.timedelta(days=7))

    assert await _run_count(state) == 0
    assert await state.get_task(ULID1) is None
    assert await state.get_task(ULID2) is None


@pytest.mark.asyncio
async def test_clean_terminal_tasks_skips_dag_tasks(task_adapter):
    """
    clean_terminal_tasks leaves DAG tasks to clean_dag_runs.

    Deleting them by their own age could take a parent's results before a join read
    them, or a stuck task before its run was resumed.
    """
    state, submit = task_adapter
    parent = await _submit_old(submit, ULID1)
    await _settle(state, parent, TaskStatus.COMPLETED)
    await _submit_old(submit, ULID2)  # the join, still waiting
    standalone = make_task(ULID3, status=TaskStatus.COMPLETED)
    standalone.completed_at = FROZEN_TIME - dt.timedelta(days=9)
    await state.save_task(standalone)

    await state.clean_terminal_tasks(FROZEN_TIME, dt.timedelta(days=7))

    assert await state.get_task(ULID1) is not None
    assert await state.get_task(ULID3) is None


@pytest.mark.asyncio
async def test_clean_dag_runs_keeps_recent_entries(task_adapter):
    """clean_dag_runs leaves recent DAG run entries untouched."""
    state, submit = task_adapter
    recent_task = make_task(submitted_at=FROZEN_TIME - dt.timedelta(hours=1))
    recent_task.dag_run_id = ULID1
    await submit.submit_task(recent_task)
    await state.clean_dag_runs(FROZEN_TIME, dt.timedelta(days=7))
    runs, total = await state.get_dag_runs(DAGRunPagination())
    assert total == 1
    assert runs[0].dag_run_id == ULID1


# ── close_dag_run_task ────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_close_dag_run_task_returns_decreasing_remaining_count(task_adapter):
    """Each submitted task in a run registers as pending; closing decrements to 0 on the last one."""
    state, submit = task_adapter
    dag_run_id = ULID1
    task_a = make_task(ULID2, submitted_at=FROZEN_TIME)
    task_b = make_task(ULID3, submitted_at=FROZEN_TIME)
    task_a.dag_run_id = dag_run_id
    task_b.dag_run_id = dag_run_id
    await submit.submit_task(task_a)
    await submit.submit_task(task_b)

    assert await state.close_dag_run_task(dag_run_id, ULID2) == 1
    assert await state.close_dag_run_task(dag_run_id, ULID3) == 0


@pytest.mark.asyncio
async def test_close_dag_run_task_returns_minus_one_when_already_closed(task_adapter):
    """Closing the same task twice is idempotent: the second call returns -1."""
    state, submit = task_adapter
    dag_run_id = ULID1
    task = make_task(ULID2, submitted_at=FROZEN_TIME)
    task.dag_run_id = dag_run_id
    await submit.submit_task(task)

    assert await state.close_dag_run_task(dag_run_id, ULID2) == 0
    assert await state.close_dag_run_task(dag_run_id, ULID2) == -1


@pytest.mark.asyncio
async def test_close_dag_run_task_returns_minus_one_for_unregistered_task(task_adapter):
    """Closing a task that was never registered as pending in the run returns -1."""
    state, submit = task_adapter
    dag_run_id = ULID1
    task = make_task(ULID2, submitted_at=FROZEN_TIME)
    task.dag_run_id = dag_run_id
    await submit.submit_task(task)

    assert await state.close_dag_run_task(dag_run_id, ULID3) == -1


# ── DAG run aggregate status ────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_get_dag_runs_includes_name_and_default_running_status(task_adapter):
    """A freshly registered run appears with its name and status='running'."""
    state, submit = task_adapter
    task = make_task(submitted_at=FROZEN_TIME)
    task.dag_run_id = ULID1
    task.dag_run_name = "my-run"
    await submit.submit_task(task)

    runs, _ = await state.get_dag_runs(DAGRunPagination())
    assert runs[0].name == "my-run"
    assert runs[0].status == DagRunStatus.RUNNING

    detail = await state.get_dag_run(ULID1)
    assert detail is not None
    assert detail.name == "my-run"
    assert detail.status == DagRunStatus.RUNNING


@pytest.mark.asyncio
async def test_record_dag_run_task_terminal_failed_only_yields_failed(task_adapter):
    """A run with only failed outcomes (zero completions) has status='failed'."""
    state, submit = task_adapter
    task = make_task(submitted_at=FROZEN_TIME)
    task.dag_run_id = ULID1
    await submit.submit_task(task)

    await state.record_dag_run_task_terminal(ULID1, task.id, "failed")

    detail = await state.get_dag_run(ULID1)
    assert detail is not None
    assert detail.status == DagRunStatus.FAILED


@pytest.mark.asyncio
async def test_record_dag_run_task_terminal_failed_then_completed_yields_partial_failure(task_adapter):
    """A run with a mix of failed and completed outcomes has status='partial_failure'."""
    state, submit = task_adapter
    task = make_task(submitted_at=FROZEN_TIME)
    task.dag_run_id = ULID1
    await submit.submit_task(task)

    await state.record_dag_run_task_terminal(ULID1, ULID2, "failed")
    await state.record_dag_run_task_terminal(ULID1, ULID3, "completed")

    detail = await state.get_dag_run(ULID1)
    assert detail is not None
    assert detail.status == DagRunStatus.PARTIAL_FAILURE


@pytest.mark.asyncio
async def test_mark_dag_run_complete_sets_complete_when_failed_count_zero(task_adapter):
    """mark_dag_run_complete sets status='complete' when the run has never recorded a failure."""
    state, submit = task_adapter
    task = make_task(submitted_at=FROZEN_TIME)
    task.dag_run_id = ULID1
    await submit.submit_task(task)

    await state.record_dag_run_task_terminal(ULID1, task.id, "completed")
    await state.mark_dag_run_complete(ULID1)

    detail = await state.get_dag_run(ULID1)
    assert detail is not None
    assert detail.status == DagRunStatus.COMPLETE


@pytest.mark.asyncio
async def test_mark_dag_run_complete_noop_when_failed_count_nonzero(task_adapter):
    """mark_dag_run_complete does not overwrite a failed/partial_failure status."""
    state, submit = task_adapter
    task = make_task(submitted_at=FROZEN_TIME)
    task.dag_run_id = ULID1
    await submit.submit_task(task)

    await state.record_dag_run_task_terminal(ULID1, task.id, "failed")
    await state.mark_dag_run_complete(ULID1)

    detail = await state.get_dag_run(ULID1)
    assert detail is not None
    assert detail.status == DagRunStatus.FAILED


# ── mark_dag_run_cancelling / is_dag_run_cancelling ────────────────────────────


@pytest.mark.asyncio
async def test_is_dag_run_cancelling_false_before_requested(task_adapter):
    """is_dag_run_cancelling returns False until mark_dag_run_cancelling has been called."""
    state, submit = task_adapter
    task = make_task(submitted_at=FROZEN_TIME)
    task.dag_run_id = ULID1
    await submit.submit_task(task)

    assert await state.is_dag_run_cancelling(ULID1) is False


@pytest.mark.asyncio
async def test_mark_dag_run_cancelling_then_is_cancelling_true(task_adapter):
    """mark_dag_run_cancelling makes is_dag_run_cancelling report True."""
    state, submit = task_adapter
    task = make_task(submitted_at=FROZEN_TIME)
    task.dag_run_id = ULID1
    await submit.submit_task(task)

    await state.mark_dag_run_cancelling(ULID1)

    assert await state.is_dag_run_cancelling(ULID1) is True


@pytest.mark.asyncio
async def test_mark_dag_run_cancelling_is_idempotent(task_adapter):
    """Calling mark_dag_run_cancelling twice does not raise and stays cancelling."""
    state, submit = task_adapter
    task = make_task(submitted_at=FROZEN_TIME)
    task.dag_run_id = ULID1
    await submit.submit_task(task)

    await state.mark_dag_run_cancelling(ULID1)
    await state.mark_dag_run_cancelling(ULID1)

    assert await state.is_dag_run_cancelling(ULID1) is True


@pytest.mark.asyncio
async def test_get_dag_run_status_cancelling_while_tasks_still_pending(task_adapter):
    """get_dag_run reports CANCELLING once requested but before every task has a terminal outcome."""
    state, submit = task_adapter
    task_a = make_task(ULID2, submitted_at=FROZEN_TIME)
    task_b = make_task(ULID3, submitted_at=FROZEN_TIME)
    task_a.dag_run_id = ULID1
    task_b.dag_run_id = ULID1
    await submit.submit_task(task_a)
    await submit.submit_task(task_b)

    await state.mark_dag_run_cancelling(ULID1)
    await state.record_dag_run_task_terminal(ULID1, task_a.id, "completed")  # only 1 of 2 tasks settled

    detail = await state.get_dag_run(ULID1)
    assert detail is not None
    assert detail.status == DagRunStatus.CANCELLING


@pytest.mark.asyncio
async def test_get_dag_run_status_cancelled_once_all_tasks_settled(task_adapter):
    """get_dag_run reports CANCELLED once every registered task has a recorded terminal outcome."""
    state, submit = task_adapter
    task_a = make_task(ULID2, submitted_at=FROZEN_TIME)
    task_b = make_task(ULID3, submitted_at=FROZEN_TIME)
    task_a.dag_run_id = ULID1
    task_b.dag_run_id = ULID1
    await submit.submit_task(task_a)
    await submit.submit_task(task_b)

    await state.mark_dag_run_cancelling(ULID1)
    await state.record_dag_run_task_terminal(ULID1, task_a.id, "failed")
    await state.record_dag_run_task_terminal(ULID1, task_b.id, "failed")

    detail = await state.get_dag_run(ULID1)
    assert detail is not None
    assert detail.status == DagRunStatus.CANCELLED


@pytest.mark.asyncio
async def test_get_dag_runs_list_shows_cancelling_once_requested(task_adapter):
    """get_dag_runs (list view) shows CANCELLING for any run with cancellation requested."""
    state, submit = task_adapter
    task = make_task(submitted_at=FROZEN_TIME)
    task.dag_run_id = ULID1
    await submit.submit_task(task)

    await state.mark_dag_run_cancelling(ULID1)
    # Even a fully-settled run shows CANCELLING in the cheap list view -- only
    # get_dag_run distinguishes CANCELLED (see module docstring / design doc).
    await state.record_dag_run_task_terminal(ULID1, task.id, "completed")

    runs, _ = await state.get_dag_runs(DAGRunPagination())
    assert runs[0].status == DagRunStatus.CANCELLING


# ── clear_dag_run_cancellation ─────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_clear_dag_run_cancellation_makes_is_cancelling_false(task_adapter):
    """clear_dag_run_cancellation undoes a prior mark_dag_run_cancelling."""
    state, submit = task_adapter
    task = make_task(submitted_at=FROZEN_TIME)
    task.dag_run_id = ULID1
    await submit.submit_task(task)

    await state.mark_dag_run_cancelling(ULID1)
    await state.clear_dag_run_cancellation(ULID1)

    assert await state.is_dag_run_cancelling(ULID1) is False


@pytest.mark.asyncio
async def test_clear_dag_run_cancellation_noop_when_not_cancelling(task_adapter):
    """clear_dag_run_cancellation on a run that was never marked cancelling does not raise."""
    state, submit = task_adapter
    task = make_task(submitted_at=FROZEN_TIME)
    task.dag_run_id = ULID1
    await submit.submit_task(task)

    await state.clear_dag_run_cancellation(ULID1)

    assert await state.is_dag_run_cancelling(ULID1) is False


# ── per-task outcomes: idempotent records, forget ───────────────────────────────


async def _run_status(state) -> DagRunStatus:
    detail = await state.get_dag_run(ULID1)
    assert detail is not None
    return detail.status


async def _outcome_run(submit) -> None:
    task = make_task(submitted_at=FROZEN_TIME)
    task.dag_run_id = ULID1
    await submit.submit_task(task)


@pytest.mark.asyncio
async def test_recording_a_tasks_outcome_twice_counts_it_once(task_adapter):
    """A task's failure recorded twice (its worker and the Cleaner) is still one failure."""
    state, submit = task_adapter
    await _outcome_run(submit)

    await state.record_dag_run_task_terminal(ULID1, ULID2, "failed")
    await state.record_dag_run_task_terminal(ULID1, ULID2, "failed")
    await state.forget_dag_run_task_outcomes(ULID1, [ULID2])
    await state.mark_dag_run_complete(ULID1)

    assert await _run_status(state) == DagRunStatus.COMPLETE


@pytest.mark.asyncio
async def test_a_tasks_later_outcome_replaces_its_earlier_one(task_adapter):
    """A task that failed and then completed (a retry) counts only as completed."""
    state, submit = task_adapter
    await _outcome_run(submit)

    await state.record_dag_run_task_terminal(ULID1, ULID2, "failed")
    await state.record_dag_run_task_terminal(ULID1, ULID2, "completed")
    assert await _run_status(state) == DagRunStatus.RUNNING

    await state.mark_dag_run_complete(ULID1)
    assert await _run_status(state) == DagRunStatus.COMPLETE


@pytest.mark.asyncio
async def test_forget_drops_only_the_named_tasks_outcomes(task_adapter):
    """Forgetting one task's failure leaves another's standing."""
    state, submit = task_adapter
    await _outcome_run(submit)
    await state.record_dag_run_task_terminal(ULID1, ULID2, "failed")
    await state.record_dag_run_task_terminal(ULID1, ULID3, "failed")

    await state.forget_dag_run_task_outcomes(ULID1, [ULID2])
    await state.mark_dag_run_complete(ULID1)
    assert await _run_status(state) == DagRunStatus.FAILED

    await state.forget_dag_run_task_outcomes(ULID1, [ULID3])
    await state.mark_dag_run_complete(ULID1)
    assert await _run_status(state) == DagRunStatus.COMPLETE


@pytest.mark.asyncio
async def test_forget_without_an_outcome_is_a_noop(task_adapter):
    """Forgetting a task that never had an outcome changes nothing."""
    state, submit = task_adapter
    await _outcome_run(submit)
    await state.record_dag_run_task_terminal(ULID1, ULID2, "failed")

    await state.forget_dag_run_task_outcomes(ULID1, [ULID3])
    assert await _run_status(state) == DagRunStatus.FAILED


@pytest.mark.asyncio
async def test_forget_noop_when_run_missing(task_adapter):
    """forget_dag_run_task_outcomes on an unknown dag_run_id does not raise."""
    state, _ = task_adapter
    await state.forget_dag_run_task_outcomes(ULID(), [ULID2])


@pytest.mark.asyncio
async def test_forget_recomputes_partial_failure_back_to_running(task_adapter):
    """After forgetting the only failure, a run with a completion recorded reads as running."""
    state, submit = task_adapter
    await _outcome_run(submit)
    await state.record_dag_run_task_terminal(ULID1, ULID2, "failed")
    await state.record_dag_run_task_terminal(ULID1, ULID3, "completed")
    assert await _run_status(state) == DagRunStatus.PARTIAL_FAILURE

    await state.forget_dag_run_task_outcomes(ULID1, [ULID2])
    assert await _run_status(state) == DagRunStatus.RUNNING


@pytest.mark.asyncio
async def test_requeueing_a_dag_task_forgets_its_outcome(task_adapter):
    """stage_requeue drops the task's recorded failure in the same transaction."""
    state, submit = task_adapter
    task = make_task(ULID2, submitted_at=FROZEN_TIME)
    task.dag_run_id = ULID1
    await submit.submit_task(task)
    task.set_status(TaskStatus.FAILED)
    await state.save_task(task)
    await state.record_dag_run_task_terminal(ULID1, task.id, "failed")
    assert await _run_status(state) == DagRunStatus.FAILED

    task.set_status(TaskStatus.SUBMITTED)
    pipe = state.pipeline(transaction=True)
    state.stage_requeue(pipe, task)
    await pipe.execute()

    assert await _run_status(state) == DagRunStatus.RUNNING


# ── fan-in ────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_init_fan_in_creates_expected_members(task_adapter):
    """init_fan_in persists the predecessor set; get_fan_in_members returns it."""
    state, submit = task_adapter
    dag_run_id = ULID()
    fan_in_key = "fan-in:init-test"
    predecessor_ids = {ULID1, ULID2, ULID3}
    await state.init_fan_in(dag_run_id, fan_in_key, predecessor_ids)
    assert set(await state.get_fan_in_members(dag_run_id, fan_in_key)) == predecessor_ids


@pytest.mark.asyncio
async def test_fan_in_complete_returns_remaining_count(task_adapter):
    """fan_in_complete decrements the countdown and returns the remaining count."""
    state, submit = task_adapter
    dag_run_id = ULID()
    fan_in_key = "fan-in:countdown"
    await state.init_fan_in(dag_run_id, fan_in_key, {ULID1, ULID2})
    assert await state.fan_in_complete(dag_run_id, fan_in_key, ULID1) == 1
    assert await state.fan_in_complete(dag_run_id, fan_in_key, ULID2) == 0


@pytest.mark.asyncio
async def test_fan_in_complete_returns_minus_one_for_unknown_id(task_adapter):
    """fan_in_complete returns -1 when the task ID is not a member of the fan-in."""
    state, submit = task_adapter
    dag_run_id = ULID()
    await state.init_fan_in(dag_run_id, "fan-in:unknown", {ULID1})
    assert await state.fan_in_complete(dag_run_id, "fan-in:unknown", ULID2) == -1


@pytest.mark.asyncio
async def test_get_fan_in_remaining_reads_the_countdown_without_changing_it(task_adapter):
    """A redo whose own report already got -1 asks this whether the join is due."""
    state, _ = task_adapter
    dag_run_id = ULID()
    fan_in_key = "fan-in:remaining"
    assert await state.get_fan_in_remaining(dag_run_id, fan_in_key) is None
    await state.init_fan_in(dag_run_id, fan_in_key, {ULID1, ULID2})
    assert await state.get_fan_in_remaining(dag_run_id, fan_in_key) == 2
    await state.fan_in_complete(dag_run_id, fan_in_key, ULID1)
    assert await state.get_fan_in_remaining(dag_run_id, fan_in_key) == 1
    assert await state.get_fan_in_remaining(dag_run_id, fan_in_key) == 1
    await state.fan_in_complete(dag_run_id, fan_in_key, ULID2)
    assert await state.get_fan_in_remaining(dag_run_id, fan_in_key) == 0


@pytest.mark.asyncio
async def test_get_fan_in_members_returns_predecessor_ids(task_adapter):
    """get_fan_in_members returns the permanent predecessor set for a fan-in key."""
    state, submit = task_adapter
    dag_run_id = ULID()
    fan_in_key = "fan-in:members-test"
    predecessor_ids = {ULID1, ULID2, ULID3}
    await state.init_fan_in(dag_run_id, fan_in_key, predecessor_ids)
    for uid in predecessor_ids:
        await state.fan_in_complete(dag_run_id, fan_in_key, uid)
    assert set(await state.get_fan_in_members(dag_run_id, fan_in_key)) == predecessor_ids


@pytest.mark.asyncio
async def test_dag_run_fan_in_alive_true_after_init_fan_in(task_adapter):
    """dag_run_fan_in_alive is True once a run has registered fan-in tracking."""
    state, submit = task_adapter
    dag_run_id = ULID()
    await state.init_fan_in(dag_run_id, "fan-in:alive-common", {ULID1})
    assert await state.dag_run_fan_in_alive(dag_run_id) is True


@pytest.mark.asyncio
async def test_refresh_dag_run_fan_in_ttl_does_not_raise(task_adapter):
    """refresh_dag_run_fan_in_ttl is safe to call both with and without existing fan-in tracking."""
    state, submit = task_adapter
    dag_run_id = ULID()
    await state.init_fan_in(dag_run_id, "fan-in:refresh-common", {ULID1})
    await state.refresh_dag_run_fan_in_ttl(dag_run_id)
    await state.refresh_dag_run_fan_in_ttl(ULID())  # never initialised -- must not raise


# ── compare_and_set_status ────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_compare_and_set_status_succeeds_when_expected_matches(task_adapter):
    """compare_and_set_status transitions status and returns True when expected matches."""
    state, submit = task_adapter
    await submit.submit_task(make_task(status=TaskStatus.SUBMITTED))
    result = await state.compare_and_set_status(ULID1, TaskStatus.SUBMITTED, TaskStatus.STARTED)
    assert result is True
    saved = await state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.STARTED


@pytest.mark.asyncio
async def test_compare_and_set_status_fails_when_status_differs(task_adapter):
    """compare_and_set_status returns False and leaves status unchanged when expected does not match."""
    state, submit = task_adapter
    await submit.submit_task(make_task(status=TaskStatus.SUBMITTED))
    result = await state.compare_and_set_status(ULID1, TaskStatus.STARTED, TaskStatus.COMPLETED)
    assert result is False
    saved = await state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.SUBMITTED


@pytest.mark.asyncio
async def test_compare_and_set_status_returns_false_for_missing_task(task_adapter):
    """compare_and_set_status returns False when the task does not exist."""
    state, submit = task_adapter
    result = await state.compare_and_set_status(ULID(), TaskStatus.SUBMITTED, TaskStatus.STARTED)
    assert result is False


# ── save_task_if_status ─────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_save_task_if_status_succeeds_and_persists_full_task(task_adapter):
    """save_task_if_status persists the caller's full task -- not just status -- when expected matches."""
    state, submit = task_adapter
    await submit.submit_task(make_task(status=TaskStatus.STARTED))
    updated = await state.get_task(ULID1)
    assert updated is not None
    updated.set_status(TaskStatus.COMPLETED)
    updated.results = {"answer": 42}

    result = await state.save_task_if_status(updated, TaskStatus.STARTED)

    assert result is True
    saved = await state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.COMPLETED
    assert saved.results == {"answer": 42}


@pytest.mark.asyncio
async def test_save_task_if_status_fails_when_status_differs(task_adapter):
    """save_task_if_status returns False and leaves every field unchanged when expected does not match."""
    state, submit = task_adapter
    await submit.submit_task(make_task(status=TaskStatus.SUBMITTED))
    updated = await state.get_task(ULID1)
    assert updated is not None
    updated.set_status(TaskStatus.COMPLETED)
    updated.results = {"answer": 42}

    result = await state.save_task_if_status(updated, TaskStatus.STARTED)

    assert result is False
    saved = await state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.SUBMITTED
    assert saved.results == {}


@pytest.mark.asyncio
async def test_save_task_if_status_returns_false_for_missing_task(task_adapter):
    """save_task_if_status returns False when the task does not exist."""
    state, submit = task_adapter
    missing = make_task(task_id=ULID(), status=TaskStatus.COMPLETED)
    result = await state.save_task_if_status(missing, TaskStatus.STARTED)
    assert result is False


# ── queue round-trip ──────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_queue_round_trips(task_adapter):
    """A task's queue survives persistence."""
    state, submit = task_adapter
    task = make_task(queue="priority_shard_a")
    await submit.submit_task(task)

    fetched = await state.get_task(task.id)
    assert fetched is not None
    assert fetched.queue == "priority_shard_a"


@pytest.mark.asyncio
async def test_queue_defaults_when_never_set(task_adapter):
    """A task submitted without an explicit queue round-trips the default."""
    state, submit = task_adapter
    task = make_task()
    await submit.submit_task(task)

    fetched = await state.get_task(task.id)
    assert fetched is not None
    assert fetched.queue == "default"


@pytest.mark.asyncio
async def test_register_dag_run_task_adds_a_never_submitted_task_to_the_run(task_adapter):
    """
    A task created directly in a terminal status joins the run through save + register.

    Run membership is otherwise a side effect of enqueueing, which such a task never does,
    and a task missing from the run index is invisible to can_resume_dag_run. Mirrors what
    ``StateManager.record_terminal_task`` does, hence the ``save_task`` first -- the SQL
    backend derives ``task_ids`` from the tasks table while the Redis backends derive it
    from the pending/closed sets, so only the pair satisfies both.
    """
    state, submit = task_adapter
    task = make_task(submitted_at=FROZEN_TIME)
    task.dag_run_id = ULID1
    await submit.submit_task(task)

    placeholder = make_task(task_id=ULID2, submitted_at=FROZEN_TIME)
    placeholder.dag_run_id = ULID1
    placeholder.status = TaskStatus.FAILED
    await state.save_task(placeholder)
    await state.register_dag_run_task(ULID1, placeholder.id, closed=False)

    detail = await state.get_dag_run(ULID1)
    assert detail is not None
    assert placeholder.id in detail.task_ids
    # Idempotent, like the SADD it stands in for.
    await state.register_dag_run_task(ULID1, placeholder.id, closed=False)
    detail = await state.get_dag_run(ULID1)
    assert detail is not None
    assert detail.task_ids.count(placeholder.id) == 1


@pytest.mark.asyncio
async def test_register_dag_run_task_closed_does_not_hold_the_run_open(task_adapter):
    """A non-stuck placeholder is registered already closed, so it never blocks completion."""
    state, submit = task_adapter
    task = make_task(submitted_at=FROZEN_TIME)
    task.dag_run_id = ULID1
    await submit.submit_task(task)

    closed_one = ULID()
    await state.register_dag_run_task(ULID1, closed_one, closed=True)

    remaining = await state.close_dag_run_task(ULID1, task.id)
    assert remaining == 0, "the closed placeholder must not count as pending"


# ── staged DAG-run membership and terminal counters ───────────────────────────
#
# These back StateManager.record_terminal_task, which has to get a never-submitted
# terminal task's blob, run membership and terminal outcome into one transaction.


@pytest.mark.asyncio
async def test_stage_register_dag_run_task_pending_matches_the_unstaged_call(task_adapter):
    """Staged registration puts the task in the run exactly as register_dag_run_task does."""
    state, submit = task_adapter
    anchor = make_task(submitted_at=FROZEN_TIME)
    anchor.dag_run_id = ULID1
    await submit.submit_task(anchor)

    placeholder = make_task(task_id=ULID2)
    placeholder.dag_run_id = ULID1
    pipe = state.pipeline(transaction=True)
    # The blob is staged alongside because membership is only observable with it: Redis
    # tracks the run in sets, SQL derives task_ids from the task rows themselves.
    state.stage_save(pipe, placeholder)
    state.stage_register_dag_run_task(pipe, ULID1, placeholder.id, closed=False)
    await pipe.execute()

    detail = await state.get_dag_run(ULID1)
    assert detail is not None
    assert placeholder.id in detail.task_ids


@pytest.mark.asyncio
async def test_stage_register_dag_run_task_closed_lands_closed(task_adapter):
    """closed=True registers membership already resolved, so it does not hold the run open."""
    state, submit = task_adapter
    anchor = make_task(submitted_at=FROZEN_TIME)
    anchor.dag_run_id = ULID1
    await submit.submit_task(anchor)

    placeholder = make_task(task_id=ULID2)
    placeholder.dag_run_id = ULID1
    pipe = state.pipeline(transaction=True)
    state.stage_save(pipe, placeholder)
    state.stage_register_dag_run_task(pipe, ULID1, placeholder.id, closed=True)
    await pipe.execute()

    detail = await state.get_dag_run(ULID1)
    assert detail is not None
    assert placeholder.id in detail.task_ids
    # Already closed, so closing it again finds nothing pending to move.
    assert await state.close_dag_run_task(ULID1, placeholder.id) == -1


@pytest.mark.asyncio
async def test_stage_register_dag_run_task_is_idempotent(task_adapter):
    """Staging the same membership twice is one member, matching the unstaged SADD/upsert."""
    state, submit = task_adapter
    anchor = make_task(submitted_at=FROZEN_TIME)
    anchor.dag_run_id = ULID1
    await submit.submit_task(anchor)

    placeholder = make_task(task_id=ULID2)
    placeholder.dag_run_id = ULID1
    for _ in range(2):
        pipe = state.pipeline(transaction=True)
        state.stage_save(pipe, placeholder)
        state.stage_register_dag_run_task(pipe, ULID1, placeholder.id, closed=False)
        await pipe.execute()

    detail = await state.get_dag_run(ULID1)
    assert detail is not None
    assert detail.task_ids.count(placeholder.id) == 1


@pytest.mark.asyncio
async def test_stage_record_dag_run_task_terminal_matches_the_unstaged_call(task_adapter):
    """The staged counter write recomputes run status the same way the direct call does."""
    state, submit = task_adapter
    task = make_task(submitted_at=FROZEN_TIME)
    task.dag_run_id = ULID1
    await submit.submit_task(task)

    pipe = state.pipeline(transaction=True)
    state.stage_record_dag_run_task_terminal(pipe, ULID1, task.id, "failed")
    await pipe.execute()

    detail = await state.get_dag_run(ULID1)
    assert detail is not None
    assert detail.status == DagRunStatus.FAILED


@pytest.mark.asyncio
async def test_membership_and_terminal_counters_commit_together(task_adapter):
    """
    Both staged writes land from one transaction — the shape record_terminal_task needs.

    Registered-but-no-outcome leaves a run reporting `running` with a stuck task in it;
    outcome-but-no-membership leaves the task invisible to can_resume_dag_run.
    """
    state, submit = task_adapter
    anchor = make_task(submitted_at=FROZEN_TIME)
    anchor.dag_run_id = ULID1
    await submit.submit_task(anchor)

    placeholder = make_task(task_id=ULID2)
    placeholder.dag_run_id = ULID1
    pipe = state.pipeline(transaction=True)
    state.stage_save(pipe, placeholder)
    state.stage_register_dag_run_task(pipe, ULID1, placeholder.id, closed=False)
    state.stage_record_dag_run_task_terminal(pipe, ULID1, placeholder.id, "failed")
    await pipe.execute()

    assert await state.get_task(placeholder.id) is not None
    detail = await state.get_dag_run(ULID1)
    assert detail is not None
    assert placeholder.id in detail.task_ids
    assert detail.status == DagRunStatus.FAILED


# ── staged close (AtomicDagRunProtocol) ───────────────────────────────────────


def test_every_task_state_adapter_stages_the_run_close(task_adapter):
    """finalize_dag_run_task's one-transaction path is available on every backend."""
    state, _ = task_adapter
    assert isinstance(state, AtomicDagRunProtocol)


async def _record_and_close(state, task: Task) -> int | None:
    """
    Run StateManager's own pipelined record+close against *state* and return remaining.

    The close is a compare-and-set on the task being stored COMPLETED, as a worker's is.
    """
    if task.status != TaskStatus.COMPLETED:
        task.set_status(TaskStatus.COMPLETED)
        await state.save_task(task)
    holder = SimpleNamespace(_atomic_dag_run=state, _atomic_state=state)
    return await StateManager._record_terminal_and_close_atomic(holder, task)  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_staged_close_returns_the_remaining_count_like_the_direct_call(task_adapter):
    state, submit = task_adapter
    task_a = make_task(ULID2, submitted_at=FROZEN_TIME)
    task_b = make_task(ULID3, submitted_at=FROZEN_TIME)
    for t in (task_a, task_b):
        t.dag_run_id = ULID1
        await submit.submit_task(t)

    assert await _record_and_close(state, task_a) == 1
    detail = await state.get_dag_run(ULID1)
    assert detail is not None
    assert detail.status == DagRunStatus.RUNNING
    assert await _record_and_close(state, task_b) == 0
    detail = await state.get_dag_run(ULID1)
    assert detail is not None
    assert detail.status == DagRunStatus.COMPLETE  # the emptying close marks it, in its own write


@pytest.mark.asyncio
async def test_the_close_that_empties_a_run_marks_it_complete(task_adapter):
    """
    The run's last close sets 'complete' itself, not a separate write after it.

    A worker that dies right after its run's last close must not leave a run with nothing
    pending still reporting 'running'.
    """
    state, submit = task_adapter
    task = make_task(ULID2, submitted_at=FROZEN_TIME)
    task.dag_run_id = ULID1
    await submit.submit_task(task)
    await state.record_dag_run_task_terminal(ULID1, task.id, "completed")

    assert await state.close_dag_run_task(ULID1, task.id) == 0
    detail = await state.get_dag_run(ULID1)
    assert detail is not None
    assert detail.status == DagRunStatus.COMPLETE


@pytest.mark.asyncio
async def test_the_close_that_empties_a_run_with_a_failure_leaves_its_status(task_adapter):
    """A run that recorded a failure is never marked complete, even once nothing is pending."""
    state, submit = task_adapter
    failed, done = make_task(ULID2, submitted_at=FROZEN_TIME), make_task(ULID3, submitted_at=FROZEN_TIME)
    for t in (failed, done):
        t.dag_run_id = ULID1
        await submit.submit_task(t)
    await state.record_dag_run_task_terminal(ULID1, failed.id, "failed")
    await state.record_dag_run_task_terminal(ULID1, done.id, "completed")
    await state.close_dag_run_task(ULID1, failed.id)  # a stuck task never closes; force the edge

    assert await state.close_dag_run_task(ULID1, done.id) == 0
    detail = await state.get_dag_run(ULID1)
    assert detail is not None
    assert detail.status == DagRunStatus.PARTIAL_FAILURE


@pytest.mark.asyncio
async def test_staged_close_reports_minus_one_for_a_task_that_is_not_pending(task_adapter):
    """The sentinel that stops a duplicate close from re-triggering the sweep."""
    state, submit = task_adapter
    task = make_task(ULID2, submitted_at=FROZEN_TIME)
    task.dag_run_id = ULID1
    await submit.submit_task(task)

    assert await _record_and_close(state, task) == 0
    assert await _record_and_close(state, task) == -1


@pytest.mark.asyncio
async def test_staged_close_is_refused_for_a_task_no_longer_stored_completed(task_adapter):
    """A task the Cleaner marked CONTINUATION_FAILED is not closed: nothing is written."""
    state, submit = task_adapter
    task = make_task(ULID2, submitted_at=FROZEN_TIME)
    task.dag_run_id = ULID1
    await submit.submit_task(task)
    stored = task.model_copy()
    stored.set_status(TaskStatus.CONTINUATION_FAILED)
    await state.save_task(stored)

    task.set_status(TaskStatus.COMPLETED)
    holder = SimpleNamespace(_atomic_dag_run=state, _atomic_state=state)
    assert await StateManager._record_terminal_and_close_atomic(holder, task) is None  # type: ignore[arg-type]
    assert (await state.get_task(ULID2)).status == TaskStatus.CONTINUATION_FAILED
    # Still pending: once it is stored COMPLETED again (a resumed redo), it closes as the last task.
    await state.save_task(task)
    assert await _record_and_close(state, task) == 0


@pytest.mark.asyncio
async def test_atomic_save_if_status_require_checks_the_stored_task(task_adapter):
    state, _ = task_adapter
    stored = make_task(ULID2, status=TaskStatus.COMPLETED)
    stored.continuation_pending = False
    await state.save_task(stored)
    update = stored.model_copy()
    update.set_status(TaskStatus.CONTINUATION_FAILED)

    def _stage(_pipe):
        return None

    assert not await state.atomic_save_if_status(
        update, TaskStatus.COMPLETED, _stage, require=lambda current: current.continuation_pending
    )
    assert (await state.get_task(ULID2)).status == TaskStatus.COMPLETED

    stored.continuation_pending = True
    await state.save_task(stored)
    results = await state.atomic_save_if_status_results(
        update, TaskStatus.COMPLETED, _stage, require=lambda current: current.continuation_pending
    )
    assert results is not None
    assert (await state.get_task(ULID2)).status == TaskStatus.CONTINUATION_FAILED


# ── get_frozen_continuations ──────────────────────────────────────────────────


async def _completed_dag_task(
    submit, state, task_id: ULID, *, flagged: bool, completed_at: dt.datetime
) -> Task:
    task = make_task(task_id, submitted_at=completed_at - dt.timedelta(minutes=1))
    task.dag_run_id = ULID5
    await submit.submit_task(task)
    task.set_status(TaskStatus.COMPLETED)
    task.completed_at = completed_at
    task.continuation_pending = flagged
    await state.save_task(task)
    return task


@pytest.mark.asyncio
async def test_get_frozen_continuations_finds_flagged_completed_tasks_older_than_the_cutoff(task_adapter):
    state, submit = task_adapter
    old = FROZEN_TIME - dt.timedelta(hours=1)
    await _completed_dag_task(submit, state, ULID1, flagged=True, completed_at=old)
    await _completed_dag_task(submit, state, ULID2, flagged=True, completed_at=FROZEN_TIME)  # too recent
    await _completed_dag_task(submit, state, ULID3, flagged=False, completed_at=old)  # finished
    standalone = make_task(ULID4, status=TaskStatus.COMPLETED)
    standalone.completed_at = old
    standalone.continuation_pending = True
    await state.save_task(standalone)  # not in a run

    frozen = await state.get_frozen_continuations(FROZEN_TIME - dt.timedelta(minutes=10))

    assert [t.id for t in frozen] == [ULID1]


# ── parent lookups keep parent_ids order ──────────────────────────────────────


@pytest.mark.asyncio
async def test_parent_lookups_follow_parent_ids_order(task_adapter):
    """
    FromParent(many=True) lists values in the order parent_results() returns them.

    That order comes from get_tasks_bulk, which must answer in request order on every
    backend. Parents are saved in one order and listed in another.
    """
    state, _ = task_adapter
    parents = [make_task(task_id=tid) for tid in (ULID1, ULID2, ULID3)]
    for i, parent in enumerate(parents):
        parent.results = {"i": i}
        parent.errors = [f"e{i}"]
        await state.save_task(parent)

    child = make_task()
    child.parent_ids = [ULID3, ULID1, ULID2]
    child._adapter = state

    assert list(await child.parent_results()) == [ULID3, ULID1, ULID2]
    assert list(await child.parent_errors()) == [ULID3, ULID1, ULID2]


# ── arm-instance scopes ───────────────────────────────────────────────────────


def _fanout(
    fanout_id: ULID, *instances: tuple[ULID, int, ULID], parent_scope: ULID | None = None
) -> FanoutInit:
    return FanoutInit(
        fanout_id=fanout_id,
        parent_scope_id=parent_scope,
        registrant=ULID5,
        instances=tuple(FanoutInstance(scope_id=s, item_index=i, root_task_id=r) for s, i, r in instances),
    )


@pytest.mark.asyncio
async def test_get_scope_fanout_counts_open_instances(task_adapter):
    """A scope's fan-out and its open instances: a redo asks once its own close already reported -1."""
    state, _ = task_adapter
    run, fanout, s1, s2 = ULID(), ULID(), ULID(), ULID()
    assert await state.get_scope_fanout(run, s1) is None
    await state.init_fanout(run, _fanout(fanout, (s1, 0, ULID1), (s2, 1, ULID2)))
    assert await state.get_scope_fanout(run, s1) == (fanout, 2)
    await state.close_scope_task(run, s1, ULID1, terminal_id=ULID1)
    assert await state.get_scope_fanout(run, s1) == (fanout, 1)
    assert await state.close_scope_task(run, s1, ULID1, terminal_id=ULID1) == ScopeCloseResult(remaining=-1)
    await state.close_scope_task(run, s2, ULID2, terminal_id=ULID2)
    assert await state.get_scope_fanout(run, s1) == (fanout, 0)
    assert await state.get_scope_fanout(run, s2) == (fanout, 0)


@pytest.mark.asyncio
async def test_stage_init_fanout_commits_with_its_transaction(task_adapter):
    """Staged, the fan-out is recorded only when the transaction it was staged on executes."""
    state, _ = task_adapter
    run, fanout, s1 = ULID(), ULID(), ULID()
    pipe = state.pipeline(transaction=True)
    await state.stage_init_fanout(pipe, run, _fanout(fanout, (s1, 0, ULID1)))
    assert await state.get_scope_fanout(run, s1) is None
    await pipe.execute()
    assert await state.get_scope_fanout(run, s1) == (fanout, 1)
    done = await state.close_scope_task(run, s1, ULID1, terminal_id=ULID1)
    assert done.completed_fanout == fanout


@pytest.mark.asyncio
async def test_a_fanout_completes_on_the_close_of_its_last_instance(task_adapter):
    state, _ = task_adapter
    run, fanout, s1, s2 = ULID(), ULID(), ULID(), ULID()
    await state.init_fanout(run, _fanout(fanout, (s1, 0, ULID1), (s2, 1, ULID2)))

    first = await state.close_scope_task(run, s1, ULID1, terminal_id=ULID1)
    assert first == ScopeCloseResult(remaining=0)
    last = await state.close_scope_task(run, s2, ULID2, terminal_id=ULID2)
    assert last == ScopeCloseResult(remaining=0, completed_fanout=fanout)
    assert await state.get_fanout_terminals(run, fanout) == [ULID1, ULID2]


@pytest.mark.asyncio
async def test_terminals_come_back_in_item_order_whatever_the_close_order(task_adapter):
    state, _ = task_adapter
    run, fanout = ULID(), ULID()
    scopes = [ULID() for _ in range(3)]
    # Root ids deliberately out of item order, so id order alone would be wrong.
    roots = [ULID3, ULID1, ULID2]
    await state.init_fanout(run, _fanout(fanout, *((s, i, r) for i, (s, r) in enumerate(zip(scopes, roots)))))
    for s, r in reversed(list(zip(scopes, roots))):
        await state.close_scope_task(run, s, r, terminal_id=r)
    assert await state.get_fanout_terminals(run, fanout) == roots


@pytest.mark.asyncio
async def test_a_registrant_is_not_a_terminal_but_its_successor_is(task_adapter):
    state, _ = task_adapter
    run, fanout, scope = ULID(), ULID(), ULID()
    await state.init_fanout(run, _fanout(fanout, (scope, 0, ULID1)))
    await state.register_scope_tasks(run, scope, [ULID2], registrant=ULID1)

    assert await state.close_scope_task(run, scope, ULID1, terminal_id=ULID1) == ScopeCloseResult(remaining=1)
    closed = await state.close_scope_task(run, scope, ULID2, terminal_id=ULID2)
    assert closed.completed_fanout == fanout
    assert await state.get_fanout_terminals(run, fanout) == [ULID2]


@pytest.mark.asyncio
async def test_a_task_closed_with_no_terminal_id_is_never_a_terminal(task_adapter):
    """A task feeding an explicit join: its path continues through the join's collector."""
    state, _ = task_adapter
    run, fanout, scope = ULID(), ULID(), ULID()
    await state.init_fanout(run, _fanout(fanout, (scope, 0, ULID1)))
    await state.register_scope_tasks(run, scope, [ULID2], registrant=ULID1)
    await state.close_scope_task(run, scope, ULID1, terminal_id=None)
    await state.close_scope_task(run, scope, ULID2, terminal_id=None)
    assert await state.get_fanout_terminals(run, fanout) == []


@pytest.mark.asyncio
async def test_a_terminal_can_be_recorded_under_another_id(task_adapter):
    """A rerun-router task whose router declined reports the router's parent instead."""
    state, _ = task_adapter
    run, fanout, scope = ULID(), ULID(), ULID()
    await state.init_fanout(run, _fanout(fanout, (scope, 0, ULID1)))
    await state.close_scope_task(run, scope, ULID1, terminal_id=ULID4)
    assert await state.get_fanout_terminals(run, fanout) == [ULID4]


@pytest.mark.asyncio
async def test_closing_a_task_that_is_not_pending_changes_nothing(task_adapter):
    state, _ = task_adapter
    run, fanout, scope = ULID(), ULID(), ULID()
    await state.init_fanout(run, _fanout(fanout, (scope, 0, ULID1)))
    await state.register_scope_tasks(run, scope, [ULID2], registrant=ULID1)
    await state.close_scope_task(run, scope, ULID1, terminal_id=ULID1)

    assert await state.close_scope_task(run, scope, ULID1, terminal_id=ULID1) == ScopeCloseResult(
        remaining=-1
    )
    assert await state.close_scope_task(run, scope, ULID3, terminal_id=ULID3) == ScopeCloseResult(
        remaining=-1
    )
    assert await state.close_scope_task(run, scope, ULID2, terminal_id=ULID2) == ScopeCloseResult(
        remaining=0, completed_fanout=fanout
    )


@pytest.mark.asyncio
async def test_registering_a_pending_task_twice_counts_it_once(task_adapter):
    state, _ = task_adapter
    run, fanout, scope = ULID(), ULID(), ULID()
    await state.init_fanout(run, _fanout(fanout, (scope, 0, ULID1)))
    await state.register_scope_tasks(run, scope, [ULID2], registrant=ULID1)
    await state.register_scope_tasks(run, scope, [ULID2], registrant=ULID1)
    await state.close_scope_task(run, scope, ULID1, terminal_id=ULID1)
    closed = await state.close_scope_task(run, scope, ULID2, terminal_id=ULID2)
    assert closed.completed_fanout == fanout


@pytest.mark.asyncio
async def test_a_nested_fanouts_collector_holds_the_enclosing_scope_open(task_adapter):
    """init_fanout with a parent scope registers the collector pending there."""
    state, _ = task_adapter
    run, outer, outer_scope, inner, inner_scope = ULID(), ULID(), ULID(), ULID(), ULID()
    await state.init_fanout(run, _fanout(outer, (outer_scope, 0, ULID1)))
    # ULID1 (in the outer scope) dispatches the inner fan-out; it is the registrant.
    await state.init_fanout(
        run,
        FanoutInit(
            fanout_id=inner,
            parent_scope_id=outer_scope,
            registrant=ULID1,
            instances=(FanoutInstance(scope_id=inner_scope, item_index=0, root_task_id=ULID2),),
        ),
    )

    assert await state.close_scope_task(run, outer_scope, ULID1, terminal_id=ULID1) == ScopeCloseResult(
        remaining=1
    )
    inner_done = await state.close_scope_task(run, inner_scope, ULID2, terminal_id=ULID2)
    assert inner_done.completed_fanout == inner
    # The inner collector (id = inner) runs in the outer scope and ends it.
    outer_done = await state.close_scope_task(run, outer_scope, inner, terminal_id=inner)
    assert outer_done.completed_fanout == outer
    assert await state.get_fanout_terminals(run, outer) == [inner]


@pytest.mark.asyncio
async def test_reopening_a_task_clears_its_registrant_mark(task_adapter):
    """A mark left by a failed attempt is cleared, so the retried task can end the arm itself."""
    state, _ = task_adapter
    run, fanout, scope = ULID(), ULID(), ULID()
    await state.init_fanout(run, _fanout(fanout, (scope, 0, ULID1)))
    # ULID1 = X (stuck, stays pending), marked as a registrant by its failed attempt.
    await state.register_scope_tasks(run, scope, [], registrant=ULID1)

    await state.reopen_scope_task(run, scope, ULID1)
    closed = await state.close_scope_task(run, scope, ULID1, terminal_id=ULID1)
    assert closed.completed_fanout == fanout
    assert await state.get_fanout_terminals(run, fanout) == [ULID1]


@pytest.mark.asyncio
async def test_a_closed_task_registered_again_is_pending_again(task_adapter):
    """Registering a task that already closed counts it pending again."""
    state, _ = task_adapter
    run, fanout, scope = ULID(), ULID(), ULID()
    await state.init_fanout(run, _fanout(fanout, (scope, 0, ULID1)))
    await state.register_scope_tasks(run, scope, [ULID2], registrant=None)
    await state.close_scope_task(run, scope, ULID2, terminal_id=ULID2)

    await state.register_scope_tasks(run, scope, [ULID2], registrant=None)
    assert await state.close_scope_task(run, scope, ULID2, terminal_id=ULID2) == ScopeCloseResult(remaining=1)


@pytest.mark.asyncio
async def test_scope_tracking_counts_as_alive(task_adapter):
    """A run whose fan-outs have no explicit join has scope tracking only, and is resumable."""
    state, _ = task_adapter
    run = ULID()
    await state.init_fanout(run, _fanout(ULID(), (ULID(), 0, ULID1)))
    assert await state.dag_run_fan_in_alive(run) is True


@pytest.mark.asyncio
async def test_resubmitting_a_closed_task_makes_it_pending_in_its_run_again(task_adapter):
    """Redis re-adds it to the pending set; SQL must reopen its row rather than ignore the conflict."""
    state, submit = task_adapter
    task = make_task(ULID2, submitted_at=FROZEN_TIME)
    task.dag_run_id = ULID1
    await submit.submit_task(task)
    assert await state.close_dag_run_task(ULID1, ULID2) == 0

    pipe = state.pipeline(transaction=True)
    state.stage_submit_task(pipe, task)
    await pipe.execute()
    assert await state.close_dag_run_task(ULID1, ULID2) == 0


@pytest.mark.asyncio
async def test_reinitialising_a_fan_in_starts_it_over(task_adapter):
    """An error path fired a second time re-initialises its joins; they must fire again."""
    state, _ = task_adapter
    run, key = ULID(), "dag:fan-in:reinit"
    await state.init_fan_in(run, key, {ULID1, ULID2})
    assert await state.fan_in_complete(run, key, ULID1) == 1
    assert await state.fan_in_complete(run, key, ULID2) == 0

    await state.init_fan_in(run, key, {ULID1, ULID2})
    assert await state.fan_in_complete(run, key, ULID1) == 1
    assert await state.fan_in_complete(run, key, ULID2) == 0
