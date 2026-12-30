"""
Reproductions of the third code review's findings, run on Redis (FakeRedis) and SQL (SQLite).

Grouped by root cause:

- A. Post-processing is the framework's own phase: a user or DAG cancel must not
  interrupt it (finding 1), and a continuation redo keeps its own heartbeat (finding 6).
- B. A run's tasks are the tasks registered in it, on every backend (finding 2).
- C. Creating a task never overwrites one (finding 4), and the API accepts only the
  fields a client may set (finding 7).
- D. A worker's pop waits at most its poll interval, so it re-reads pauses and roles
  (finding 3).

Finding 5 (the DAG view's roots) is a frontend test in ``frontend/src/utils/dagViews.test.js``.
"""

from __future__ import annotations

import asyncio
import datetime as dt
from typing import TYPE_CHECKING, Any

import pytest
from httpx import ASGITransport, AsyncClient
from ulid import ULID

from jobbers import db
from jobbers.cleaner import Cleaner, CleanerOptions
from jobbers.models.dag import DAGNode, DagRunStatus, DynamicFanOut, TaskResult
from jobbers.models.queue_config import QueueConfig
from jobbers.models.task import Task, TaskStatus
from jobbers.registry import register_task, reset_registry
from jobbers.task_generator import TaskGenerator
from jobbers.task_processor import TaskProcessor
from jobbers.task_routes import app
from jobbers.utils.mermaid_dag import parse_mermaid_dag

if TYPE_CHECKING:
    from jobbers.state_manager import StateManager

CALLS: dict[str, int] = {}
ONE = 'flowchart TD\n    A["first"] --> B["second"]\n'
SPAWN = 'flowchart TD\n    S["spawn"]\n'
HEARTBEAT = dt.timedelta(milliseconds=200)
NOW_IS_LATER = dt.timedelta(microseconds=1)


@pytest.fixture(autouse=True)
def _registry():
    reset_registry()
    CALLS.clear()

    def _make(task_name: str):
        async def _task(**kwargs: Any) -> dict[str, Any]:
            CALLS[task_name] = CALLS.get(task_name, 0) + 1
            return {}

        return _task

    register_task(name="first", version=0, max_heartbeat_interval=HEARTBEAT)(_make("first"))
    for name in ("second", "leaf", "collect"):
        register_task(name=name, version=0)(_make(name))

    @register_task(name="spawn", version=0)
    async def spawn(**kwargs: Any) -> TaskResult:
        arms = [DAGNode("leaf", parameters={"i": i}) for i in range(2)]
        return TaskResult(results={}, fanout=DynamicFanOut(arms=arms, collector=DAGNode("collect")))

    yield
    reset_registry()


@pytest.fixture(params=["redis", "sql"])
def sm(request, monkeypatch):
    state_manager = request.getfixturevalue(
        "state_manager_real_ta" if request.param == "redis" else "state_manager_sql"
    )
    monkeypatch.setattr(db, "get_state_manager", lambda: state_manager)
    monkeypatch.setattr("jobbers.task_processor.CONTINUATION_ATTEMPTS", 1)
    return state_manager


async def _get(sm: StateManager, task_id: ULID) -> Task:
    task = await sm.task_state.get_task(task_id)
    assert task is not None
    return task


async def _run(sm: StateManager, task_id: ULID) -> Task:
    """Pick the stored task up as a worker does after popping it, and process it."""
    await TaskProcessor(sm).process(await _get(sm, task_id))
    return await _get(sm, task_id)


async def _named(sm: StateManager, dag_run_id: ULID, name: str) -> list[Task]:
    detail = await sm.task_state.get_dag_run(dag_run_id)
    assert detail is not None
    found = await sm.task_state.get_tasks_bulk(detail.task_ids)
    return [t for t in found if t is not None and t.name == name]


# ── A. post-processing is its own phase ──────────────────────────────────────


@pytest.mark.asyncio
async def test_a_dag_cancel_does_not_interrupt_a_completed_tasks_post_processing(sm, monkeypatch):
    """Finding 1: the task stays COMPLETED and closed, and the successor it spawns is cancelled."""
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ONE), name="t")
    original = sm.submit_in_scope

    async def _cancel_first(*args: Any, **kwargs: Any) -> Any:
        # The cancel lands while A's post-processing runs. Another task of the run is
        # STARTED somewhere, so the cancel is broadcast to every worker holding the run.
        await sm.request_dag_cancellation(dag_run_id)
        sm.cancels.signal_cancel_dag(dag_run_id)
        await asyncio.sleep(0.05)
        return await original(*args, **kwargs)

    monkeypatch.setattr(sm, "submit_in_scope", _cancel_first)
    await TaskProcessor(sm).run(await _get(sm, a.id))

    stored = await _get(sm, a.id)
    assert stored.status == TaskStatus.COMPLETED
    assert stored.continuation_pending is False  # closed out of its run
    (b,) = await _named(sm, dag_run_id, "second")
    assert b.status == TaskStatus.CANCELLED  # spawned into a cancelling run
    detail = await sm.get_dag_run(dag_run_id)
    assert detail is not None
    assert detail.status == DagRunStatus.CANCELLED


@pytest.mark.asyncio
async def test_a_slow_continuation_redo_keeps_its_heartbeat(sm, monkeypatch):
    """Finding 6: a redo outlasting the task's heartbeat interval is not marked STALLED."""
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ONE), name="t")
    original = sm.submit_in_scope

    async def _fail(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("store unavailable")

    monkeypatch.setattr(sm, "submit_in_scope", _fail)
    assert (await _run(sm, a.id)).status == TaskStatus.CONTINUATION_FAILED
    await sm.resume_dag_run(dag_run_id)

    async def _slow(*args: Any, **kwargs: Any) -> Any:
        await asyncio.sleep(HEARTBEAT.total_seconds() * 3)
        return await original(*args, **kwargs)

    monkeypatch.setattr(sm, "submit_in_scope", _slow)
    redo = asyncio.create_task(TaskProcessor(sm).run(await _get(sm, a.id)))
    await asyncio.sleep(HEARTBEAT.total_seconds() * 2)
    marked = await Cleaner(sm)._mark_stalled_tasks(
        {"default"}, dt.timedelta(milliseconds=50), dt.datetime.now(dt.UTC)
    )
    await redo

    assert marked == 0
    stored = await _get(sm, a.id)
    assert stored.status == TaskStatus.COMPLETED
    assert stored.continuation_pending is False
    (b,) = await _named(sm, dag_run_id, "second")
    assert b.status == TaskStatus.SUBMITTED


# ── B. a run's tasks are the tasks registered in it ──────────────────────────


@pytest.mark.asyncio
async def test_a_cancelled_run_with_a_dispatched_fanout_settles_to_cancelled(sm):
    """Finding 2: the fan-out's pre-saved collector is not a task of the run until it is submitted."""
    dag_run_id, (s,) = await sm.submit_dag(*parse_mermaid_dag(SPAWN), name="t")
    await _run(sm, s.id)  # dispatches two arms, still queued; the collector waits

    await sm.request_dag_cancellation(dag_run_id)

    detail = await sm.get_dag_run(dag_run_id)
    assert detail is not None
    assert detail.status == DagRunStatus.CANCELLED


# ── C. creating a task never overwrites one ──────────────────────────────────


@pytest.mark.asyncio
async def test_resubmitting_a_finished_tasks_id_leaves_it_alone(sm):
    """Finding 4: the stored COMPLETED task is not rewritten SUBMITTED, so nothing runs it again."""
    task = Task(id=ULID(), name="second")
    await sm.submit_task(task)
    assert (await _run(sm, task.id)).status == TaskStatus.COMPLETED

    stored = await sm.submit_task(Task(id=task.id, name="second"))

    assert (await _get(sm, task.id)).status == TaskStatus.COMPLETED
    assert stored is not None
    assert stored.status == TaskStatus.COMPLETED
    await Cleaner(sm).run(CleanerOptions(unclaimed_task_age=NOW_IS_LATER))
    assert (await _get(sm, task.id)).status == TaskStatus.COMPLETED
    assert CALLS == {"second": 1}


@pytest.mark.asyncio
async def test_scheduling_a_finished_tasks_id_leaves_it_alone(sm):
    """Finding 4: POST /schedule-task's path does not overwrite an existing task either."""
    task = Task(id=ULID(), name="second")
    await sm.submit_task(task)
    assert (await _run(sm, task.id)).status == TaskStatus.COMPLETED

    later = dt.datetime.now(dt.UTC) + dt.timedelta(hours=1)
    stored = await sm.schedule_new_task(Task(id=task.id, name="second"), later)

    assert stored.status == TaskStatus.COMPLETED
    assert (await _get(sm, task.id)).status == TaskStatus.COMPLETED


@pytest.mark.asyncio
async def test_the_submit_api_ignores_internal_fields(sm):
    """Finding 7: a client cannot set continuation_pending (or any other internal field)."""
    await sm.ensure_default_queue()
    task_id = ULID()
    body = {
        "id": str(task_id),
        "name": "second",
        "status": "completed",
        "continuation_pending": True,
        "scope_id": str(ULID()),
        "dag_run_id": str(ULID()),
        "results": {"forged": True},
    }
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post("/submit-task", json=body)

    assert response.status_code == 200
    stored = await _get(sm, task_id)
    assert stored.status == TaskStatus.SUBMITTED
    assert stored.continuation_pending is False
    assert stored.scope_id is None
    assert stored.dag_run_id is None
    assert stored.results == {}


@pytest.mark.asyncio
async def test_the_submit_api_rejects_system_tasks(sm):
    """Finding 7: jobbers__ tasks are the framework's; a client cannot submit one."""
    await sm.ensure_default_queue()
    body = {"id": str(ULID()), "name": "jobbers__rerun_router", "version": 0}
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        submitted = await client.post("/submit-task", json=body)
        scheduled = await client.post(
            "/schedule-task",
            json={"task": body, "run_at": (dt.datetime.now(dt.UTC) + dt.timedelta(hours=1)).isoformat()},
        )

    assert submitted.status_code == 400
    assert scheduled.status_code == 400


# ── D. the pop waits at most the poll interval ───────────────────────────────


@pytest.mark.asyncio
async def test_an_idle_worker_sees_a_pause_before_it_pops_from_the_queue(state_manager_real_ta):
    """Finding 3: a queue paused while a worker waits for work is not popped from."""
    sm = state_manager_real_ta
    await sm.save_queue_config(QueueConfig(name="default"))
    await sm.save_queue_config(QueueConfig(name="batch"))
    await sm.save_role("default", {"default", "batch"})
    generator = TaskGenerator(sm, "default", max_tasks=0, poll_interval=0.05)

    fetch = asyncio.create_task(generator.__anext__())
    await asyncio.sleep(0.1)  # idle: both queues are empty
    await sm.save_queue_config(QueueConfig(name="batch", paused=True))
    await asyncio.sleep(0.2)  # longer than the poll interval
    await sm.submit_task(Task(id=ULID(), name="second", queue="batch"))
    await asyncio.sleep(0.2)

    try:
        assert not fetch.done(), f"popped {fetch.result().queue} from a paused queue"
        await sm.submit_task(Task(id=ULID(), name="second", queue="default"))
        popped = await asyncio.wait_for(fetch, timeout=2)
        assert popped.queue == "default"
    finally:
        fetch.cancel()


@pytest.mark.asyncio
async def test_an_empty_fetch_waits_out_the_poll_interval_and_returns(sm):
    """Finding 3: on both backends a fetch with nothing queued returns None after about one interval."""
    await sm.ensure_default_queue()
    loop = asyncio.get_running_loop()

    started = loop.time()
    assert await sm.get_next_task({"default"}, 0.2) is None
    assert 0.15 <= loop.time() - started < 2

    await sm.save_queue_config(QueueConfig(name="default", paused=True))
    started = loop.time()
    assert await sm.get_next_task({"default"}, 0.2) is None  # no queue to take from: waits too
    assert 0.15 <= loop.time() - started < 2

    started = loop.time()
    assert await sm.get_next_task({"default"}, 0) is None  # 0: one try, no wait
    assert loop.time() - started < 0.15
