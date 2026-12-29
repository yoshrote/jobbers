"""
Contract tests for TaskSubmitProtocol implementations.

Runs against all three backends via the ``task_adapter`` fixture (yields a
``(state, submit)`` pair).  Assertions use ``state`` only to verify that the
submit operation left the expected data; the operations under test are always
called on ``submit``.
"""

import datetime as dt

import pytest
from ulid import ULID

from jobbers.models.queue_config import QueueConfig, RatePeriod
from jobbers.models.task import Task, TaskAlreadyExistsError, TaskPagination
from jobbers.models.task_status import TaskStatus

FROZEN_TIME = dt.datetime(2024, 1, 1, tzinfo=dt.UTC)
ULID1 = ULID.from_str("01JQC31AJP7TSA9X8AEP64XG01")
ULID2 = ULID.from_str("01JQC31AJP7TSA9X8AEP64XG02")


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


# ── submit_task ───────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_submit_task(task_adapter):
    """submit_task enqueues the task and persists its data."""
    state, submit = task_adapter
    task = Task(id=ULID1, name="Test Task", status=TaskStatus.UNSUBMITTED, queue="default")
    task.set_status(TaskStatus.SUBMITTED)
    await submit.submit_task(task)

    saved = await state.get_task(ULID1)
    assert saved is not None
    assert saved.name == "Test Task"
    assert saved.status == TaskStatus.SUBMITTED
    assert saved.submitted_at == task.submitted_at
    assert await state.task_exists(ULID1)


@pytest.mark.asyncio
async def test_submitting_an_existing_id_writes_nothing(task_adapter):
    """A submit is a create: an existing task is left exactly as it is, and the submit raises."""
    state, submit = task_adapter
    task = Task(id=ULID1, name="Initial Task", status="unsubmitted")
    task.set_status(TaskStatus.SUBMITTED)
    await submit.submit_task(task)

    updated = Task(id=ULID1, name="Updated Task", status="completed", submitted_at=task.submitted_at)
    with pytest.raises(TaskAlreadyExistsError):
        await submit.submit_task(updated)

    saved = await state.get_task(ULID1)
    assert saved is not None
    assert saved.name == "Initial Task"
    assert saved.status == TaskStatus.SUBMITTED
    assert len(await state.get_all_tasks(TaskPagination(queue=task.queue))) == 1


@pytest.mark.asyncio
async def test_submitting_an_existing_id_rate_limited_writes_nothing(task_adapter):
    """The rate-limited submit is a create too, and refuses an existing id before the limit check."""
    state, submit = task_adapter
    queue_config = QueueConfig(
        name="default", rate_numerator=5, rate_denominator=1, rate_period=RatePeriod.MINUTE
    )
    now = dt.datetime.now(dt.UTC)
    assert await submit.submit_rate_limited_task(make_task(task_id=ULID1, submitted_at=now), queue_config)
    done = make_task(task_id=ULID1, submitted_at=now)
    done.status = TaskStatus.COMPLETED
    await state.save_task(done)

    with pytest.raises(TaskAlreadyExistsError):
        await submit.submit_rate_limited_task(make_task(task_id=ULID1, submitted_at=now), queue_config)

    saved = await state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.COMPLETED


# ── enqueue ───────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_enqueue_adds_task_to_queue_after_blob_already_saved(task_adapter):
    """
    enqueue() must add the task to its queue even though the blob already exists.

    This is the saga two-step: task_state.save_task() persists the blob first, then
    task_submit.enqueue() adds queue membership. submit_task() is unsuitable for this
    second step on Redis backends — its Lua script only ZADDs when the blob does NOT
    already exist, so calling it after save_task() would silently skip the enqueue.
    """
    state, submit = task_adapter
    task = make_task()

    # Blob already persisted, exactly as it would be after task_state.save_task().
    await state.save_task(task)

    await submit.enqueue(task)

    popped = await submit.get_next_task(queues={"default"}, pop_timeout=1)
    assert popped is not None
    assert popped.id == ULID1


@pytest.mark.asyncio
async def test_enqueue_does_not_duplicate_task_blob_write(task_adapter):
    """enqueue() only touches queue membership — it must not revert fields set after save_task()."""
    state, submit = task_adapter
    task = make_task()
    await state.save_task(task)

    # Mutate the in-memory task after the blob was saved; enqueue() must not re-persist
    # this (stale, in-memory-only) snapshot over the already-saved blob.
    task.results = {"should": "not be persisted by enqueue"}
    await submit.enqueue(task)

    saved = await state.get_task(ULID1)
    assert saved is not None
    assert saved.results == {}


@pytest.mark.asyncio
async def test_enqueue_writes_only_the_queue_entry(task_adapter):
    """
    enqueue() adds the queue entry and nothing else: run membership is task-state data.

    It goes with the record, in the task state's transaction (stage_register_dag_run), so a
    separate queue's after-commit enqueue cannot leave a committed task outside its run, where
    a DAG cancel's listing would miss it.
    """
    state, submit = task_adapter
    dag_run_id = ULID.from_str("01JQC31AJP7TSA9X8AEP64XG09")
    task = make_task()
    task.dag_run_id = dag_run_id
    await state.save_task(task)

    await submit.enqueue(task)

    assert await state.get_dag_run(dag_run_id) is None
    assert (await submit.get_next_task(queues={"default"}, pop_timeout=0)).id == ULID1


@pytest.mark.asyncio
async def test_submit_task_dag_run_shared_by_multiple_tasks(task_adapter):
    """Two tasks submitted into the same dag_run_id both register as pending without conflict."""
    state, submit = task_adapter
    dag_run_id = ULID.from_str("01JQC31AJP7TSA9X8AEP64XG09")
    task_a = make_task(ULID1)
    task_b = make_task(ULID2)
    task_a.dag_run_id = dag_run_id
    task_b.dag_run_id = dag_run_id

    await submit.submit_task(task_a)
    # Second task registers against the already-existing dag_runs row.
    await submit.submit_task(task_b)

    run = await state.get_dag_run(dag_run_id)
    assert run is not None
    assert set(run.task_ids) == {ULID1, ULID2}


@pytest.mark.asyncio
async def test_stage_register_dag_run_registers_and_is_idempotent(task_adapter):
    """
    Staged membership registers the task in its run, and registering it again does not error.

    A retry re-registers the same (dag_run_id, task_id) pair; on SQL that exercises the
    IntegrityError-guarded insert in _register_dag_run.
    """
    state, submit = task_adapter
    dag_run_id = ULID.from_str("01JQC31AJP7TSA9X8AEP64XG09")
    task = make_task()
    task.dag_run_id = dag_run_id
    await state.save_task(task)

    for _ in range(2):
        pipe = state.pipeline(transaction=True)
        state.stage_register_dag_run(pipe, task)
        await pipe.execute()

    run = await state.get_dag_run(dag_run_id)
    assert run is not None
    assert run.task_ids == [ULID1]


# ── get_next_task ─────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_get_next_task_returns_submitted_task(task_adapter):
    """get_next_task pops and returns the next available task, leaving the queue empty."""
    state, submit = task_adapter
    await submit.submit_task(make_task())

    result = await submit.get_next_task(queues={"default"}, pop_timeout=1)
    assert result is not None
    assert result.id == ULID1

    result2 = await submit.get_next_task(queues={"default"}, pop_timeout=1)
    assert result2 is None


# ── submit_rate_limited_task ──────────────────────────────────────────────────


def _rate_limited_queue(name: str = "default") -> QueueConfig:
    return QueueConfig(name=name, rate_numerator=5, rate_denominator=1, rate_period=RatePeriod.MINUTE)


@pytest.mark.asyncio
async def test_submit_rate_limited_task_enqueues_and_stores(task_adapter):
    """submit_rate_limited_task enqueues the task and stores it when the rate limit is not exceeded."""
    state, submit = task_adapter
    task = make_task()
    task.set_status(TaskStatus.SUBMITTED)
    queue_config = _rate_limited_queue()

    result = await submit.submit_rate_limited_task(task, queue_config)

    assert result is True
    saved = await state.get_task(ULID1)
    assert saved is not None
    assert saved.status == TaskStatus.SUBMITTED


@pytest.mark.asyncio
async def test_submit_rate_limited_task_rejects_when_limit_reached(task_adapter):
    """submit_rate_limited_task returns False when the per-period rate limit is exhausted."""
    state, submit = task_adapter
    queue_config = QueueConfig(
        name="default", rate_numerator=1, rate_denominator=1, rate_period=RatePeriod.MINUTE
    )
    first = make_task(task_id=ULID1)
    first.set_status(TaskStatus.SUBMITTED)
    await submit.submit_rate_limited_task(first, queue_config)

    second = make_task(task_id=ULID2, submitted_at=FROZEN_TIME)
    second.set_status(TaskStatus.SUBMITTED)
    result = await submit.submit_rate_limited_task(second, queue_config)

    assert result is False


@pytest.mark.asyncio
async def test_submit_rate_limited_task_resubmit_same_id_is_idempotent(task_adapter):
    """
    An id still in the window whose record is gone (cleanup_on) doesn't take a second slot.

    Resubmitting an id whose record exists is refused outright
    (``test_submitting_an_existing_id_rate_limited_writes_nothing``).
    """
    state, submit = task_adapter
    queue_config = QueueConfig(
        name="default", rate_numerator=1, rate_denominator=1, rate_period=RatePeriod.MINUTE
    )
    # make_task() already builds a SUBMITTED task with the given submitted_at directly
    # via the constructor -- do not call set_status() afterward, since set_status()
    # unconditionally resets submitted_at to real "now" for the SUBMITTED case.
    now = dt.datetime.now(dt.UTC)
    task = make_task(task_id=ULID1, submitted_at=now)
    assert await submit.submit_rate_limited_task(task, queue_config) is True
    await state.delete_task(task)  # its cleanup_on deleted the record; the window entry stays

    resubmit = make_task(task_id=ULID1, submitted_at=now)
    assert await submit.submit_rate_limited_task(resubmit, queue_config) is True

    # The single slot is still held by ULID1 -- a different ID must be rejected.
    other = make_task(task_id=ULID2, submitted_at=now)
    assert await submit.submit_rate_limited_task(other, queue_config) is False


@pytest.mark.asyncio
async def test_submit_rate_limited_task_reused_id_after_window_expiry_respects_current_capacity(
    task_adapter,
):
    """
    A reused task ID whose rate-limit window has expired must respect current capacity.

    A task ID whose rate-limit window entry has expired must go through the full
    capacity check again, even though its blob still exists in storage from a much
    earlier submission (e.g. it ran to completion long ago, its record was deleted, and
    it is now being resubmitted with the same ID).

    Before the fix, the Redis Lua script used blob existence -- which persists
    indefinitely -- as its "already tracked, skip the check" signal instead of the
    rate limiter's own sliding window, letting a stale/reused ID bypass the
    capacity check forever.
    """
    state, submit = task_adapter
    queue_config = QueueConfig(
        name="default", rate_numerator=1, rate_denominator=1, rate_period=RatePeriod.MINUTE
    )

    # Accepted "long ago" -- FROZEN_TIME is far enough in the past that its rate-limit
    # window entry (scored at FROZEN_TIME) will have aged out by the time real
    # wall-clock "now" is used to prune the window on the next call. make_task()
    # already builds a SUBMITTED task with this submitted_at directly via the
    # constructor -- do not call set_status() afterward, since set_status()
    # unconditionally resets submitted_at to real "now" for the SUBMITTED case.
    old_task = make_task(task_id=ULID1, submitted_at=FROZEN_TIME)
    assert await submit.submit_rate_limited_task(old_task, queue_config) is True
    # Long finished and deleted (cleanup_on): an id whose record still exists is refused
    # outright, as test_submitting_an_existing_id_rate_limited_writes_nothing shows.
    await state.delete_task(old_task)

    # A different task now consumes the queue's only current capacity slot.
    now = dt.datetime.now(dt.UTC)
    occupier = make_task(task_id=ULID2, submitted_at=now)
    assert await submit.submit_rate_limited_task(occupier, queue_config) is True

    # Resubmitting ULID1 now must go through the full capacity check and be
    # rejected, since ULID2 already holds the queue's only slot.
    reused = make_task(task_id=ULID1, submitted_at=now)
    result = await submit.submit_rate_limited_task(reused, queue_config)

    assert result is False


# ── clean_rate_limiter ────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_clean_rate_limiter_removes_expired_entries(task_adapter):
    """clean_rate_limiter removes rate-limit entries older than the configured age."""
    state, submit = task_adapter
    queue_config = _rate_limited_queue()
    task = make_task()
    task.set_status(TaskStatus.SUBMITTED)
    await submit.submit_rate_limited_task(task, queue_config)

    far_future = FROZEN_TIME + dt.timedelta(hours=2)
    await submit.clean_rate_limiter({"default"}, now=far_future, rate_limit_age=dt.timedelta(hours=1))

    tasks_in_queue = await state.get_all_tasks(TaskPagination(queue="default"))
    assert len(tasks_in_queue) == 1


# ── get_unqueued_submitted_tasks (a task popped by a worker that never claimed it) ──


def _unclaimed_task(task_id: ULID) -> Task:
    task = Task(id=task_id, name="my_task", version=1, queue="default", status=TaskStatus.SUBMITTED)
    task.submitted_at = FROZEN_TIME
    return task


async def _unclaimed_ids(state) -> list[ULID]:
    cutoff = FROZEN_TIME + dt.timedelta(seconds=1)
    return sorted(t.id for t in await state.get_unqueued_submitted_tasks({"default"}, cutoff))


@pytest.mark.asyncio
async def test_a_popped_unclaimed_task_is_found_and_a_queued_one_is_not(task_adapter):
    state, submit = task_adapter
    await submit.submit_task(_unclaimed_task(ULID1))
    assert await _unclaimed_ids(state) == []  # queued

    assert (await submit.get_next_task(queues={"default"}, pop_timeout=1)).id == ULID1
    assert await _unclaimed_ids(state) == [ULID1]


@pytest.mark.asyncio
async def test_a_popped_rate_limited_submission_is_found(task_adapter):
    """The rate-limited submit path keeps the same record of SUBMITTED tasks as the plain one."""
    state, submit = task_adapter
    assert await submit.submit_rate_limited_task(_unclaimed_task(ULID1), _rate_limited_queue())
    await submit.get_next_task(queues={"default"}, pop_timeout=1)
    assert await _unclaimed_ids(state) == [ULID1]


@pytest.mark.asyncio
async def test_a_claimed_or_cancelled_task_is_not_found(task_adapter):
    state, submit = task_adapter
    for task_id in (ULID1, ULID2):
        await submit.submit_task(_unclaimed_task(task_id))
        await submit.get_next_task(queues={"default"}, pop_timeout=1)
    started = await state.get_task(ULID1)
    started.set_status(TaskStatus.STARTED)
    await state.save_task(started)
    cancelled = await state.get_task(ULID2)
    cancelled.set_status(TaskStatus.CANCELLED)
    await state.save_task(cancelled)

    assert await _unclaimed_ids(state) == []


@pytest.mark.asyncio
async def test_an_unclaimed_task_submitted_after_the_cutoff_is_not_found(task_adapter):
    state, submit = task_adapter
    await submit.submit_task(_unclaimed_task(ULID1))
    await submit.get_next_task(queues={"default"}, pop_timeout=1)
    assert await state.get_unqueued_submitted_tasks({"default"}, FROZEN_TIME) == []


@pytest.mark.asyncio
async def test_an_unclaimed_task_requeued_is_no_longer_found(task_adapter):
    state, submit = task_adapter
    await submit.submit_task(_unclaimed_task(ULID1))
    await submit.get_next_task(queues={"default"}, pop_timeout=1)
    await submit.enqueue(await state.get_task(ULID1))
    assert await _unclaimed_ids(state) == []


@pytest.mark.asyncio
async def test_a_deleted_unclaimed_task_is_not_found(task_adapter):
    state, submit = task_adapter
    await submit.submit_task(_unclaimed_task(ULID1))
    await submit.get_next_task(queues={"default"}, pop_timeout=1)
    await state.delete_task(await state.get_task(ULID1))
    assert await _unclaimed_ids(state) == []
