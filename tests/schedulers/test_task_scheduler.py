"""Common scheduler contract tests — run against all scheduler implementations."""

import datetime as dt

import pytest
from ulid import ULID

from jobbers.models.queue_config import QueueConfig
from jobbers.models.task import Task
from jobbers.models.task_status import TaskStatus

PAST = dt.datetime(2020, 1, 1, tzinfo=dt.UTC)
FUTURE = dt.datetime(2099, 1, 1, tzinfo=dt.UTC)


def make_task(task_id: str = "01JQC31AJP7TSA9X8AEP64XG08", queue: str = "default") -> Task:
    return Task(id=task_id, name="test_task", version=1, queue=queue, status=TaskStatus.SCHEDULED)


async def schedule(s, task: Task, run_at: dt.datetime) -> None:
    pipe = s.pipeline(transaction=True)
    s.stage_add(pipe, task, run_at)
    await pipe.execute()


# ── basic CRUD ────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_next_due_empty(scheduler):
    assert await scheduler.next_due(["default"]) is None


@pytest.mark.asyncio
async def test_add_and_next_due(scheduler, dummy_task_adapter):
    task = make_task()
    await dummy_task_adapter.save_task(task)
    await schedule(scheduler, task, PAST)
    result = await scheduler.next_due(["default"])
    assert result is not None
    assert result.id == task.id


@pytest.mark.asyncio
async def test_remove_prevents_next_due(scheduler, dummy_task_adapter):
    task = make_task()
    await dummy_task_adapter.save_task(task)
    await schedule(scheduler, task, PAST)
    pipe = scheduler.pipeline(transaction=True)
    scheduler.stage_remove(pipe, task.id, task.queue)
    await pipe.execute()
    assert await scheduler.next_due(["default"]) is None


@pytest.mark.asyncio
async def test_add_replaces_existing(scheduler, dummy_task_adapter):
    """Re-adding a task that was already acquired makes it available again."""
    task = make_task()
    await dummy_task_adapter.save_task(task)
    await schedule(scheduler, task, PAST)
    await scheduler.next_due(["default"])  # acquires (removes from schedule)
    await schedule(scheduler, task, PAST)  # re-adds
    assert await scheduler.next_due(["default"]) is not None


# ── direct add/remove (saga path) ───────────────────────────────────────────
# The tests above exercise `stage_add`/`stage_remove` (the atomic pipeline
# path) exclusively. `add`/`remove` are the direct-write saga-mode methods
# StateManager falls back to when the scheduler isn't paired with an atomic
# task-state adapter, and were otherwise never invoked against a real backend.


@pytest.mark.asyncio
async def test_direct_add_and_next_due(scheduler, dummy_task_adapter):
    task = make_task()
    await dummy_task_adapter.save_task(task)
    await scheduler.add(task, PAST)
    result = await scheduler.next_due(["default"])
    assert result is not None
    assert result.id == task.id


@pytest.mark.asyncio
async def test_direct_remove_prevents_next_due(scheduler, dummy_task_adapter):
    task = make_task()
    await dummy_task_adapter.save_task(task)
    await scheduler.add(task, PAST)
    await scheduler.remove(task.id, task.queue)
    assert await scheduler.next_due(["default"]) is None


@pytest.mark.asyncio
async def test_direct_add_replaces_existing(scheduler, dummy_task_adapter):
    """Re-adding a task via the direct `add` upserts its run_at rather than erroring."""
    task = make_task()
    await dummy_task_adapter.save_task(task)
    await scheduler.add(task, FUTURE)
    await scheduler.add(task, PAST)
    result = await scheduler.next_due(["default"])
    assert result is not None
    assert result.id == task.id


@pytest.mark.asyncio
async def test_direct_remove_nonexistent_is_silent(scheduler):
    await scheduler.remove(ULID(), "default")


# ── run_at filtering ──────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_future_task_not_returned(scheduler):
    await schedule(scheduler, make_task(), FUTURE)
    assert await scheduler.next_due(["default"]) is None


@pytest.mark.asyncio
async def test_past_task_is_returned(scheduler, dummy_task_adapter):
    task = make_task()
    await dummy_task_adapter.save_task(task)
    await schedule(scheduler, task, PAST)
    assert await scheduler.next_due(["default"]) is not None


# ── queue filtering ───────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_next_due_empty_queue_list(scheduler):
    await schedule(scheduler, make_task(), PAST)
    assert await scheduler.next_due([]) is None


@pytest.mark.asyncio
async def test_next_due_wrong_queue_returns_none(scheduler):
    await schedule(scheduler, make_task(queue="other"), PAST)
    assert await scheduler.next_due(["default"]) is None


@pytest.mark.asyncio
async def test_next_due_correct_queue_returned(scheduler, dummy_task_adapter):
    task = make_task(queue="other")
    await dummy_task_adapter.save_task(task)
    await schedule(scheduler, task, PAST)
    result = await scheduler.next_due(["other"])
    assert result is not None


@pytest.mark.asyncio
async def test_next_due_multi_queue_filter(scheduler, dummy_task_adapter):
    t1 = make_task(task_id="01JQC31AJP7TSA9X8AEP64XG01", queue="alpha")
    t2 = make_task(task_id="01JQC31AJP7TSA9X8AEP64XG02", queue="beta")
    for t in (t1, t2):
        await dummy_task_adapter.save_task(t)
        await schedule(scheduler, t, PAST)
    result = await scheduler.next_due(["alpha", "beta"])
    assert result is not None


# ── acquire semantics ─────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_next_due_acquires_once(scheduler, dummy_task_adapter):
    """A second call should not return the same task."""
    task = make_task()
    await dummy_task_adapter.save_task(task)
    await schedule(scheduler, task, PAST)
    first = await scheduler.next_due(["default"])
    second = await scheduler.next_due(["default"])
    assert first is not None
    assert second is None


# ── ordering ──────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_next_due_returns_earliest_run_at(scheduler, dummy_task_adapter):
    earlier = make_task(task_id="01JQC31AJP7TSA9X8AEP64XG01")
    later = make_task(task_id="01JQC31AJP7TSA9X8AEP64XG02")
    earlier_time = dt.datetime(2020, 3, 1, tzinfo=dt.UTC)
    later_time = dt.datetime(2020, 6, 1, tzinfo=dt.UTC)
    for t in (earlier, later):
        await dummy_task_adapter.save_task(t)
    await schedule(scheduler, later, later_time)
    await schedule(scheduler, earlier, earlier_time)
    result = await scheduler.next_due(["default"])
    assert result is not None
    assert result.id == earlier.id


# ── queues=None (all-queues mode) ─────────────────────────────────────────────


@pytest.mark.asyncio
async def test_next_due_none_returns_due_task(scheduler, qca, dummy_task_adapter):
    """next_due(None) matches any queue when queues exist in the config."""
    task = make_task(queue="alpha")
    await dummy_task_adapter.save_task(task)
    await qca.save_queue_config(QueueConfig(name="alpha"))
    await schedule(scheduler, task, PAST)
    assert await scheduler.next_due(None) is not None


@pytest.mark.asyncio
async def test_next_due_none_skips_future_task(scheduler, qca):
    """next_due(None) does not return a task whose run_at is in the future."""
    await qca.save_queue_config(QueueConfig(name="default"))
    await schedule(scheduler, make_task(), FUTURE)
    assert await scheduler.next_due(None) is None


@pytest.mark.asyncio
async def test_next_due_none_acquires_once(scheduler, qca, dummy_task_adapter):
    """next_due(None) will not return the same task twice."""
    task = make_task()
    await dummy_task_adapter.save_task(task)
    await qca.save_queue_config(QueueConfig(name="default"))
    await schedule(scheduler, task, PAST)
    assert await scheduler.next_due(None) is not None
    assert await scheduler.next_due(None) is None


# ── next_due_bulk ──────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_next_due_bulk_returns_task_run_at_tuples(scheduler, dummy_task_adapter):
    """next_due_bulk returns (Task, datetime) pairs."""
    task = make_task()
    await dummy_task_adapter.save_task(task)
    await schedule(scheduler, task, PAST)
    results = await scheduler.next_due_bulk(10, queues=["default"])
    assert len(results) == 1
    t, run_at = results[0]
    assert t.id == task.id
    assert isinstance(run_at, dt.datetime)
    assert run_at.tzinfo is not None


@pytest.mark.asyncio
async def test_next_due_bulk_run_at_matches_scheduled_time(scheduler, dummy_task_adapter):
    """The run_at in each tuple equals the datetime passed to add()."""
    scheduled_time = dt.datetime(2020, 6, 15, 12, 0, 0, tzinfo=dt.UTC)
    task = make_task()
    await dummy_task_adapter.save_task(task)
    await schedule(scheduler, task, scheduled_time)
    ((_, run_at),) = await scheduler.next_due_bulk(10, queues=["default"])
    assert abs((run_at - scheduled_time).total_seconds()) < 0.001


@pytest.mark.asyncio
async def test_next_due_bulk_respects_limit(scheduler, dummy_task_adapter):
    """next_due_bulk returns at most n tasks."""
    tasks = [
        make_task(task_id="01JQC31AJP7TSA9X8AEP64XG01"),
        make_task(task_id="01JQC31AJP7TSA9X8AEP64XG02"),
        make_task(task_id="01JQC31AJP7TSA9X8AEP64XG03"),
    ]
    for t in tasks:
        await dummy_task_adapter.save_task(t)
        await schedule(scheduler, t, PAST)
    assert len(await scheduler.next_due_bulk(2, queues=["default"])) == 2


@pytest.mark.asyncio
async def test_next_due_bulk_empty_queue_list_returns_empty(scheduler, dummy_task_adapter):
    """next_due_bulk(queues=[]) returns [] without touching the backend."""
    task = make_task()
    await dummy_task_adapter.save_task(task)
    await schedule(scheduler, task, PAST)
    assert await scheduler.next_due_bulk(10, queues=[]) == []


@pytest.mark.asyncio
async def test_next_due_bulk_acquires_so_second_call_returns_empty(scheduler, dummy_task_adapter):
    """Tasks returned by next_due_bulk are removed and not returned again."""
    task = make_task()
    await dummy_task_adapter.save_task(task)
    await schedule(scheduler, task, PAST)
    assert len(await scheduler.next_due_bulk(10, queues=["default"])) == 1
    assert await scheduler.next_due_bulk(10, queues=["default"]) == []


# ── get_by_filter ─────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_get_by_filter_returns_scheduled_tasks(scheduler, dummy_task_adapter):
    """get_by_filter returns tasks currently in the schedule for a queue."""
    task = make_task()
    await dummy_task_adapter.save_task(task)
    await schedule(scheduler, task, PAST)
    results = await scheduler.get_by_filter(queue="default")
    assert len(results) == 1
    assert results[0][0].id == task.id


@pytest.mark.asyncio
async def test_get_by_filter_by_task_name(scheduler, dummy_task_adapter):
    """get_by_filter filters by task_name."""
    task = make_task()
    await dummy_task_adapter.save_task(task)
    await schedule(scheduler, task, PAST)
    assert len(await scheduler.get_by_filter(queue="default", task_name="test_task")) == 1
    assert len(await scheduler.get_by_filter(queue="default", task_name="other")) == 0


@pytest.mark.asyncio
async def test_get_by_filter_by_task_version(scheduler, dummy_task_adapter):
    """get_by_filter filters by task_version."""
    task = make_task()
    await dummy_task_adapter.save_task(task)
    await schedule(scheduler, task, PAST)
    assert len(await scheduler.get_by_filter(queue="default", task_version=1)) == 1
    assert len(await scheduler.get_by_filter(queue="default", task_version=99)) == 0


@pytest.mark.asyncio
async def test_get_by_filter_cursor_pagination(scheduler, dummy_task_adapter):
    """start_after excludes tasks whose id <= cursor."""
    t1 = make_task(task_id="01JQC31AJP7TSA9X8AEP64XG01")
    t2 = make_task(task_id="01JQC31AJP7TSA9X8AEP64XG02")
    for t in (t1, t2):
        await dummy_task_adapter.save_task(t)
        await schedule(scheduler, t, PAST)
    results = await scheduler.get_by_filter(queue="default", start_after=str(t1.id))
    assert len(results) == 1
    assert results[0][0].id == t2.id


@pytest.mark.asyncio
async def test_get_by_filter_pagination_consistent_when_task_id_and_run_at_order_differ(
    scheduler, dummy_task_adapter
):
    """
    Cursor pagination must not skip or duplicate rows when task_id order and run_at order differ.

    Regression test: SQLTaskScheduler.get_by_filter previously ordered results by run_at but
    paginated using a task_id cursor -- the two are uncorrelated, so a task whose task_id was
    smaller than an already-yielded cursor but whose run_at came later could be silently
    skipped forever. Ordering (and cursoring) consistently by task_id, matching Redis's own
    task_id-based ordering, fixes this.
    """
    t_low_id_late_run = make_task(task_id="01JQC31AJP7TSA9X8AEP64XG01")
    t_high_id_early_run = make_task(task_id="01JQC31AJP7TSA9X8AEP64XG02")
    await dummy_task_adapter.save_task(t_low_id_late_run)
    await dummy_task_adapter.save_task(t_high_id_early_run)
    await schedule(scheduler, t_low_id_late_run, PAST + dt.timedelta(hours=2))
    await schedule(scheduler, t_high_id_early_run, PAST)

    page1 = await scheduler.get_by_filter(queue="default", limit=1)
    assert len(page1) == 1
    assert page1[0][0].id == t_low_id_late_run.id

    page2 = await scheduler.get_by_filter(queue="default", limit=1, start_after=str(page1[0][0].id))
    assert len(page2) == 1
    assert page2[0][0].id == t_high_id_early_run.id

    page3 = await scheduler.get_by_filter(queue="default", limit=1, start_after=str(page2[0][0].id))
    assert page3 == []


@pytest.mark.asyncio
async def test_get_by_filter_name_filter_does_not_drop_matches_beyond_old_heuristic_cutoff(
    scheduler, dummy_task_adapter
):
    """
    A name filter must not silently drop a real match when many non-matching rows precede it.

    Regression test: SQLTaskScheduler.get_by_filter previously capped its initial SELECT to
    limit*10 rows before applying the name/version filter in Python. With limit=1 that's a
    10-row cutoff -- a match sorted (by task_id) after more than 10 non-matching rows was
    silently dropped instead of being found.
    """
    for i in range(12):
        other = Task(
            id=f"01JQC31AJP7TSA9X8AEP64X{i:03d}",
            name="other_task",
            version=1,
            queue="default",
            status=TaskStatus.SCHEDULED,
        )
        await dummy_task_adapter.save_task(other)
        await schedule(scheduler, other, PAST)
    match = Task(
        id="01JQC31AJP7TSA9X8AEP64XFFF",
        name="test_task",
        version=1,
        queue="default",
        status=TaskStatus.SCHEDULED,
    )
    await dummy_task_adapter.save_task(match)
    await schedule(scheduler, match, PAST)

    results = await scheduler.get_by_filter(queue="default", task_name="test_task", limit=1)
    assert len(results) == 1
    assert results[0][0].id == match.id


# ── get_by_filter: queue=None (all-queues path) ───────────────────────────────


@pytest.mark.asyncio
async def test_get_by_filter_queue_none_returns_from_all_queues(scheduler, qca, dummy_task_adapter):
    """get_by_filter with queue=None fetches tasks from every configured queue."""
    t1 = make_task(task_id="01JQC31AJP7TSA9X8AEP64XG01", queue="q1")
    t2 = make_task(task_id="01JQC31AJP7TSA9X8AEP64XG02", queue="q2")
    for t in (t1, t2):
        await dummy_task_adapter.save_task(t)
        await schedule(scheduler, t, PAST)
    await qca.save_queue_config(QueueConfig(name="q1"))
    await qca.save_queue_config(QueueConfig(name="q2"))

    results = await scheduler.get_by_filter(queue=None)
    assert {r[0].id for r in results} == {t1.id, t2.id}


@pytest.mark.asyncio
async def test_get_by_filter_queue_none_empty_all_queues_returns_empty(scheduler):
    """get_by_filter with queue=None and no configured queues returns []."""
    results = await scheduler.get_by_filter(queue=None)
    assert results == []


# ── get_by_filter: task_name / task_version filters ──────────────────────────


@pytest.mark.asyncio
async def test_get_by_filter_task_name_excludes_non_matching(scheduler, dummy_task_adapter):
    """get_by_filter skips tasks whose name does not match the filter."""
    t1 = make_task(task_id="01JQC31AJP7TSA9X8AEP64XG01")
    t2 = make_task(task_id="01JQC31AJP7TSA9X8AEP64XG02")
    t2.name = "other_task"
    for t in (t1, t2):
        await dummy_task_adapter.save_task(t)
        await schedule(scheduler, t, PAST)

    results = await scheduler.get_by_filter(queue="default", task_name="test_task")
    assert len(results) == 1
    assert results[0][0].id == t1.id


@pytest.mark.asyncio
async def test_get_by_filter_task_version_excludes_non_matching(scheduler, dummy_task_adapter):
    """get_by_filter skips tasks whose version does not match the filter."""
    t1 = make_task(task_id="01JQC31AJP7TSA9X8AEP64XG01")
    t2 = make_task(task_id="01JQC31AJP7TSA9X8AEP64XG02")
    t2.version = 99
    for t in (t1, t2):
        await dummy_task_adapter.save_task(t)
        await schedule(scheduler, t, PAST)

    results = await scheduler.get_by_filter(queue="default", task_version=1)
    assert len(results) == 1
    assert results[0][0].id == t1.id


# ── next_due_bulk: queues=None with no configured queues ──────────────────────


@pytest.mark.asyncio
async def test_next_due_bulk_queues_none_no_queues_returns_empty(scheduler):
    """next_due_bulk with queues=None returns [] when no queues are configured."""
    result = await scheduler.next_due_bulk(1, queues=None)
    assert result == []


# ── get_by_filter: limit edge cases ──────────────────────────────────────────


@pytest.mark.asyncio
async def test_get_by_filter_stops_at_limit(scheduler, dummy_task_adapter):
    """get_by_filter returns at most ``limit`` tasks even when more are scheduled."""
    t1 = make_task(task_id="01JQC31AJP7TSA9X8AEP64XG01")
    t2 = make_task(task_id="01JQC31AJP7TSA9X8AEP64XG02")
    t3 = make_task(task_id="01JQC31AJP7TSA9X8AEP64XG03")
    for t in (t1, t2, t3):
        await dummy_task_adapter.save_task(t)
        await schedule(scheduler, t, PAST)

    results = await scheduler.get_by_filter(queue="default", limit=2)
    assert len(results) == 2


# ── get_run_at ────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_get_run_at_returns_scheduled_time(scheduler):
    """get_run_at returns the exact datetime passed to stage_add."""
    task = make_task()
    scheduled_time = dt.datetime(2020, 6, 15, 12, 0, 0, tzinfo=dt.UTC)
    await schedule(scheduler, task, scheduled_time)
    run_at = await scheduler.get_run_at(task.id)
    assert run_at is not None
    assert abs((run_at - scheduled_time).total_seconds()) < 0.001


@pytest.mark.asyncio
async def test_get_run_at_returns_none_for_unscheduled(scheduler):
    """get_run_at returns None for a task that was never scheduled."""
    unscheduled_id = ULID.from_str("01JQC31AJP7TSA9X8AEP64XG99")
    assert await scheduler.get_run_at(unscheduled_id) is None


@pytest.mark.asyncio
async def test_get_run_at_returns_none_after_removal(scheduler):
    """get_run_at returns None after the task is removed via stage_remove."""
    task = make_task()
    await schedule(scheduler, task, PAST)
    pipe = scheduler.pipeline(transaction=True)
    scheduler.stage_remove(pipe, task.id, task.queue)
    await pipe.execute()
    assert await scheduler.get_run_at(task.id) is None


# ── recover_orphans ───────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_recover_orphans_no_error_when_empty(scheduler):
    """recover_orphans completes without error when there are no scheduled tasks."""
    await scheduler.recover_orphans(PAST)


# ── scheduled_queues ──────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_scheduled_queues_lists_every_queue_holding_a_scheduled_task(scheduler, dummy_task_adapter):
    """Configured or not: it does not go through get_all_queues, so a deleted queue's work shows."""
    assert await scheduler.scheduled_queues() == set()
    for task_id, queue in (
        ("01JQC31AJP7TSA9X8AEP64XG08", "default"),
        ("01JQC31AJP7TSA9X8AEP64XG09", "default"),
        ("01JQC31AJP7TSA9X8AEP64XG0A", "never_configured"),
    ):
        task = make_task(task_id, queue=queue)
        await dummy_task_adapter.save_task(task)
        await schedule(scheduler, task, FUTURE)

    assert await scheduler.scheduled_queues() == {"default", "never_configured"}


@pytest.mark.asyncio
async def test_scheduled_queues_drops_a_queue_once_its_last_task_is_removed(scheduler, dummy_task_adapter):
    task = make_task(queue="default")
    await dummy_task_adapter.save_task(task)
    await schedule(scheduler, task, FUTURE)

    await scheduler.remove(task.id, task.queue)

    assert await scheduler.scheduled_queues() == set()
