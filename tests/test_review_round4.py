"""
Reproductions of the fourth code review's findings, run on Redis (FakeRedis) and SQL (SQLite).

Grouped by root cause:

- A. A guard must cover everything its decision read: a batch submit never overwrites a
  task that exists (finding 2), and the Cleaner's stall write is guarded on the
  heartbeat it judged stale (finding 3).
- B. State written ahead of a step is removed by every path that abandons the step: a
  DAG whose root is refused by its rate limit leaves no fan-in tracking (finding 1), and
  a task put back after its worker died keeps no heartbeat (finding 5).

Finding 4 (a scheduler entry left by a dispatch that loses its compare-and-set) is not
reproducible: both ways out of SCHEDULED remove the entry, so a losing dispatch finds it
gone already.
"""

from __future__ import annotations

import datetime as dt
from typing import TYPE_CHECKING, Any

import pytest
from ulid import ULID

from jobbers.models.cron_dag import CronDAGEntry
from jobbers.models.dag import DAGNode, DynamicFanOut, TaskResult
from jobbers.models.queue_config import QueueConfig, RatePeriod
from jobbers.models.task import Task, TaskStatus
from jobbers.registry import register_task, reset_registry
from jobbers.state_manager import TaskRateLimitedError
from jobbers.task_processor import TaskProcessor
from jobbers.utils.mermaid_dag import parse_mermaid_dag

if TYPE_CHECKING:
    from jobbers.state_manager import StateManager

ONE = 'flowchart TD\n    A["first"] --> B["second"]\n'
JOIN = (
    'flowchart TD\n    A["first"] --> B["second"]\n    A --> C["leaf"]\n    B --> J["collect"]\n    C --> J\n'
)
SPAWN = 'flowchart TD\n    S["spawn"]\n'
HEARTBEAT = dt.timedelta(milliseconds=200)
# A tiny age makes every unqueued SUBMITTED task a candidate at once (0 switches the check off).
NOW = dt.timedelta(microseconds=1)


@pytest.fixture(autouse=True)
def _registry():
    reset_registry()

    async def _noop(**kwargs: Any) -> dict[str, Any]:
        return {}

    register_task(name="first", version=0, max_heartbeat_interval=HEARTBEAT)(_noop)
    for name in ("second", "leaf", "collect"):
        register_task(name=name, version=0)(_noop)

    @register_task(name="spawn", version=0)
    async def spawn(**kwargs: Any) -> TaskResult:
        arms = [DAGNode("leaf", parameters={"i": i}) for i in range(2)]
        return TaskResult(results={}, fanout=DynamicFanOut(arms=arms, collector=DAGNode("collect")))

    yield
    reset_registry()


@pytest.fixture(params=["redis", "sql"])
def sm(request, monkeypatch):
    monkeypatch.setattr("jobbers.task_processor.CONTINUATION_ATTEMPTS", 1)
    return request.getfixturevalue(
        "state_manager_real_ta" if request.param == "redis" else "state_manager_sql"
    )


async def _get(sm: StateManager, task_id: ULID) -> Task:
    task = await sm.task_state.get_task(task_id)
    assert task is not None
    return task


async def _named(sm: StateManager, dag_run_id: ULID, name: str) -> list[Task]:
    detail = await sm.task_state.get_dag_run(dag_run_id)
    assert detail is not None
    found = await sm.task_state.get_tasks_bulk(detail.task_ids)
    return [t for t in found if t is not None and t.name == name]


async def _pop(sm: StateManager) -> Task:
    task = await sm.task_submit.get_next_task(["default"], pop_timeout=1)
    assert task is not None
    return task


async def _claim(sm: StateManager, task: Task) -> Task:
    """Claim *task* as a worker does, leaving it STARTED somewhere."""
    started = task.model_copy(deep=True)
    started.set_status(TaskStatus.STARTED)
    started.heartbeat_at = dt.datetime.now(dt.UTC)
    assert await sm.claim_task(started)
    return started


async def _start_with_a_stale_heartbeat(sm: StateManager) -> None:
    """Claim the queued task, then age its heartbeat past its interval."""
    started = await _claim(sm, await _pop(sm))
    started.heartbeat_at = dt.datetime.now(dt.UTC) - dt.timedelta(seconds=1)
    await sm.task_state.update_task_heartbeat(started)


async def _fill_rate_limit(sm: StateManager) -> None:
    """Rate-limit the default queue to one task a minute, and use that one."""
    await sm.save_queue_config(
        QueueConfig(name="default", rate_numerator=1, rate_denominator=1, rate_period=RatePeriod.MINUTE)
    )
    await sm.submit_task(Task(id=ULID(), name="second", version=0, queue="default"))


# ── A. a guard covers everything its decision read ───────────────────────────


@pytest.mark.asyncio
async def test_a_slow_first_attempt_does_not_resubmit_a_running_successor(sm):
    """
    Finding 2: A's first attempt reaches its successor submit after a redo already did.

    The Cleaner marked A's still-live, slow first attempt a frozen continuation, a resume
    redid its post-processing, and B was submitted and claimed. The first attempt's
    submit then must not put B back to SUBMITTED, or B runs twice.
    """
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ONE), name="t")
    await TaskProcessor(sm).process(await _pop(sm))
    (b,) = await _named(sm, dag_run_id, "second")
    await _claim(sm, await _pop(sm))

    await TaskProcessor(sm).post_process(await _get(sm, a.id))

    assert (await _get(sm, b.id)).status == TaskStatus.STARTED
    assert await sm.task_submit.get_next_task(["default"], pop_timeout=0) is None


@pytest.mark.asyncio
async def test_a_late_collector_submit_does_not_resubmit_a_running_collector(sm):
    """Finding 2: the first attempt's last close submits the collector after a redo ran it."""
    dag_run_id, _ = await sm.submit_dag(*parse_mermaid_dag(SPAWN), name="t")
    for _ in range(3):  # the spawner, then its two arms
        await TaskProcessor(sm).process(await _pop(sm))
    collector = await _pop(sm)
    assert collector.name == "collect"
    await _claim(sm, collector)

    await TaskProcessor(sm)._submit_collector(dag_run_id, collector.id)

    assert (await _get(sm, collector.id)).status == TaskStatus.STARTED
    assert await sm.task_submit.get_next_task(["default"], pop_timeout=0) is None


@pytest.mark.asyncio
async def test_a_heartbeat_between_the_cleaners_read_and_write_keeps_the_task(sm, monkeypatch):
    """Finding 3: the stall write is guarded on the heartbeat the Cleaner judged stale."""
    task = Task(id=ULID(), name="first", version=0, queue="default", max_heartbeat_interval=HEARTBEAT)
    await sm.submit_task(task)
    await _start_with_a_stale_heartbeat(sm)

    original = sm._mark_task_stale

    async def _beat_first(stale: Task, needs_dlq: bool, now: dt.datetime) -> bool:
        live = await _get(sm, stale.id)
        live.heartbeat_at = dt.datetime.now(dt.UTC)
        live.heartbeat_at = dt.datetime.now(dt.UTC)
        await sm.task_state.update_task_heartbeat(live)  # the worker heartbeats after the Cleaner's read
        return await original(stale, needs_dlq, now)

    monkeypatch.setattr(sm, "_mark_task_stale", _beat_first)

    marked = await sm._mark_stalled_tasks(
        {"default"}, dt.timedelta(milliseconds=100), dt.datetime.now(dt.UTC)
    )

    assert marked == 0
    assert (await _get(sm, task.id)).status == TaskStatus.STARTED


@pytest.mark.asyncio
async def test_a_stale_heartbeat_is_still_marked_stalled(sm):
    """The guard does not stop the stall check: an unchanged stale heartbeat is marked."""
    task = Task(id=ULID(), name="first", version=0, queue="default", max_heartbeat_interval=HEARTBEAT)
    await sm.submit_task(task)
    await _start_with_a_stale_heartbeat(sm)

    marked = await sm._mark_stalled_tasks(
        {"default"}, dt.timedelta(milliseconds=100), dt.datetime.now(dt.UTC)
    )

    assert marked == 1
    assert (await _get(sm, task.id)).status == TaskStatus.STALLED


# ── B. state written ahead of a step goes when the step is abandoned ─────────


@pytest.mark.asyncio
async def test_a_dag_refused_by_its_rate_limit_leaves_no_fan_in_tracking(sm):
    """Finding 1: the run never joins the run index, so nothing would ever sweep its joins."""
    await _fill_rate_limit(sm)
    (root,) = parse_mermaid_dag(JOIN)
    keys = list(root.fan_in_predecessors())
    assert keys
    dag_run_id = ULID()

    with pytest.raises(TaskRateLimitedError):
        await sm.submit_dag(root, name="t", dag_run_id=dag_run_id)

    for key in keys:
        assert await sm.task_state.get_fan_in_remaining(dag_run_id, key) is None


@pytest.mark.asyncio
async def test_a_cron_run_refused_by_its_rate_limit_leaves_no_fan_in_tracking(sm, monkeypatch):
    """Finding 1, cron: the fan-ins commit with the dispatch, then the root is refused."""
    await _fill_rate_limit(sm)
    (root,) = parse_mermaid_dag(JOIN)
    entry = CronDAGEntry(name="hourly", cron_expr="0 * * * *", dag_spec=root.to_spec())
    run_at = dt.datetime(2026, 1, 1, 12, tzinfo=dt.UTC)
    await sm.cron_dag_scheduler.add(entry, run_at)

    initialised: list[tuple[ULID, str]] = []
    original = sm._atomic_state.stage_init_fan_in

    def _spy(pipe: Any, dag_run_id: ULID, fan_in_key: str, *args: Any, **kwargs: Any) -> None:
        initialised.append((dag_run_id, fan_in_key))
        original(pipe, dag_run_id, fan_in_key, *args, **kwargs)

    monkeypatch.setattr(sm._atomic_state, "stage_init_fan_in", _spy)

    await sm.dispatch_cron_dag(entry, run_at)

    assert initialised
    for dag_run_id, key in initialised:
        assert await sm.task_state.get_fan_in_remaining(dag_run_id, key) is None


@pytest.mark.asyncio
async def test_an_admitted_dag_keeps_its_fan_in_tracking(sm):
    """The removal is for a refused root only: an admitted run's joins are untouched."""
    (root,) = parse_mermaid_dag(JOIN)
    dag_run_id = ULID()

    await sm.submit_dag(root, name="t", dag_run_id=dag_run_id)

    for key in root.fan_in_predecessors():
        assert await sm.task_state.get_fan_in_remaining(dag_run_id, key) == 2


@pytest.mark.asyncio
async def test_a_task_put_back_after_its_worker_died_keeps_no_heartbeat(sm):
    """
    Finding 5: the claim writes the heartbeat before its compare-and-set.

    A worker killed between the two leaves a heartbeat entry on a task stored SUBMITTED.
    The put-back must remove it: otherwise the task shows as running, and if it is then
    cancelled before a worker claims it, the entry stays for good and the queue always
    reports running work.
    """
    task = Task(id=ULID(), name="second", version=0, queue="default")
    await sm.submit_task(task)
    claiming = (await _pop(sm)).model_copy(deep=True)
    claiming.set_status(TaskStatus.STARTED)
    claiming.heartbeat_at = dt.datetime.now(dt.UTC)
    claiming.heartbeat_at = dt.datetime.now(dt.UTC)
    await sm.task_state.update_task_heartbeat(claiming)  # the claim's first write; the worker dies here

    await sm.clean(unclaimed_task_age=NOW)

    stored = await _get(sm, task.id)
    assert stored.status == TaskStatus.SUBMITTED
    assert stored.heartbeat_at is None
    await sm.request_task_cancellation(task.id)
    assert "running" not in await sm.queue_work_remaining("default")
