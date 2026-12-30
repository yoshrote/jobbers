"""
Shared harness for the tests that drive a worker through DAG runs on real backends.

Each test module that uses it defines two small fixtures over these helpers:

    @pytest.fixture(autouse=True)
    def _registry():
        yield from registered_tasks()

    @pytest.fixture(params=["redis", "sql"])
    def sm(request, monkeypatch):
        return state_manager(request, monkeypatch)

``sm`` is ``state_manager_real_ta`` (RedisTaskState on the real Redis) or
``state_manager_sql`` (the SQL adapters over SQLite), built only for its own parameter.

The registered tasks count their calls in ``CALLS`` and return ``RESULTS[name]``. A test
steers one task's first call through:

- ``FAIL_FIRST``: raise.
- ``CANCEL_DURING``: cancel the task's own DAG run while it runs.
- ``FIRST_CALL[name]``: ``"fail"``, or have the Cleaner stall the task mid-run and then
  return (``"stall"``), raise (``"stall_then_raise"``), raise an expected error
  (``"stall_then_expected"``) or be cancelled (``"stall_then_cancel"``).
"""

from __future__ import annotations

import asyncio
import datetime as dt
from typing import TYPE_CHECKING, Any

from ulid import ULID

from jobbers import db
from jobbers.cleaner import Cleaner
from jobbers.context import get_current_task
from jobbers.models.dag import DAGNode, DagRunStatus, DynamicFanOut, TaskResult
from jobbers.models.task import Task, TaskStatus
from jobbers.models.task_config import DeadLetterPolicy
from jobbers.registry import register_router, register_task, reset_registry
from jobbers.task_processor import TaskProcessor
from jobbers.utils.mermaid_dag import parse_mermaid_dag

if TYPE_CHECKING:
    from collections.abc import Iterator

    import pytest

    from jobbers.state_manager import StateManager

CALLS: dict[str, int] = {}
RESULTS: dict[str, dict[str, Any]] = {}
FAIL_FIRST: set[str] = set()
CANCEL_DURING: set[str] = set()
FIRST_CALL: dict[str, str] = {}
SM: list[StateManager] = []

# A heartbeat interval short enough for a test to outlast, long enough not to lapse by accident.
HEARTBEAT = dt.timedelta(milliseconds=200)

ONE = 'flowchart TD\n    A["first"] --> B["second"]\n'

JOIN = (
    'flowchart TD\n    A["first"] --> B["second"]\n    A --> C["leaf"]\n    B --> J["collect"]\n    C --> J\n'
)

FANOUT = """
flowchart TD
    A["split"] ==> L["leaf"]
    L --o C["collect"]
"""

SIMPLE_ROUTER = """
flowchart TD
    A["first"] --> R{"route_it"}
    R --> F["fast"]
"""

# A task that returns a two-arm fan-out of ``leaf`` collected by ``collect``.
SPAWN = 'flowchart TD\n    S["spawn"]\n'


def registered_tasks() -> Iterator[None]:
    """Register the harness's tasks for one test, and reset the registry and steering after it."""
    reset_registry()
    for state in (CALLS, RESULTS, FAIL_FIRST, CANCEL_DURING, FIRST_CALL):
        state.clear()

    for name in ("second", "fast", "leaf", "collect", "split", "mid"):
        register_task(name=name, version=0, dead_letter_policy=DeadLetterPolicy.SAVE)(_make(name))
    register_task(
        name="first", version=0, dead_letter_policy=DeadLetterPolicy.SAVE, max_heartbeat_interval=HEARTBEAT
    )(_make("first"))
    register_task(
        name="retrying",
        version=0,
        max_retries=2,
        expected_exceptions=(ValueError,),
        dead_letter_policy=DeadLetterPolicy.SAVE,
    )(_make("retrying"))

    @register_task(name="spawn", version=0)
    async def spawn(**kwargs: Any) -> TaskResult:
        arms = [DAGNode("leaf", parameters={"i": i}) for i in range(2)]
        return TaskResult(results={}, fanout=DynamicFanOut(arms=arms, collector=DAGNode("collect")))

    yield
    SM.clear()
    reset_registry()


def _make(task_name: str) -> Any:
    async def _task(**kwargs: Any) -> dict[str, Any]:
        CALLS[task_name] = CALLS.get(task_name, 0) + 1
        if task_name in FAIL_FIRST:
            FAIL_FIRST.discard(task_name)
            raise RuntimeError("boom")
        if task_name in CANCEL_DURING:
            CANCEL_DURING.discard(task_name)
            me = get_current_task()
            assert me.dag_run_id is not None
            await db.get_state_manager().request_dag_cancellation(me.dag_run_id)
        behaviour = FIRST_CALL.pop(task_name, None)
        if behaviour is not None:
            (sm,) = SM
            me = get_current_task()
            if behaviour == "fail":
                raise RuntimeError("boom")
            await _cleaner_stalls(sm, me.id)  # the heartbeat lapsed mid-run
            if behaviour == "stall_then_raise":
                raise RuntimeError("boom after the stall")
            if behaviour == "stall_then_expected":
                raise ValueError("expected, after the stall")
            if behaviour == "stall_then_cancel":
                sm.cancels.signal_cancel(me.id)
                await asyncio.sleep(10)
        return dict(RESULTS.get(task_name, {}))

    return _task


def state_manager(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> StateManager:
    """Build the state manager for ``request.param`` (``"redis"`` or ``"sql"``) and make it the process's."""
    sm: StateManager = request.getfixturevalue(
        "state_manager_real_ta" if request.param == "redis" else "state_manager_sql"
    )
    SM.append(sm)
    monkeypatch.setattr(db, "get_state_manager", lambda: sm)
    monkeypatch.setattr("jobbers.task_processor.CONTINUATION_ATTEMPTS", 1)
    return sm


def _probe(**kw: Any) -> Task:
    """Return an unregistered task, for tests about storage rather than execution."""
    return Task(id=ULID(), name="probe", version=0, queue="default", **kw)


async def _get(sm: StateManager, task_id: ULID) -> Task:
    task = await sm.task_state.get_task(task_id)
    assert task is not None
    return task


async def _run(sm: StateManager, task_id: ULID) -> Task:
    """Pick the stored task up as a worker does after popping it, and process it."""
    await TaskProcessor(sm).process(await _get(sm, task_id))
    return await _get(sm, task_id)


async def _pop(sm: StateManager) -> Task:
    task = await sm.task_submit.get_next_task(["default"])
    assert task is not None
    return task


async def _claim(sm: StateManager, task: Task) -> Task:
    """Claim *task* as a worker does, leaving it STARTED somewhere."""
    started = task.model_copy(deep=True)
    started.set_status(TaskStatus.STARTED)
    started.heartbeat_at = dt.datetime.now(dt.UTC)
    assert await sm.claim_task(started)
    return started


async def _named(sm: StateManager, dag_run_id: ULID, name: str) -> list[Task]:
    """Return the run's tasks called *name*, whatever their status."""
    detail = await sm.task_state.get_dag_run(dag_run_id)
    assert detail is not None
    found = await sm.task_state.get_tasks_bulk(detail.task_ids)
    return [t for t in found if t is not None and t.name == name]


async def _by_name(sm: StateManager, dag_run_id: ULID) -> dict[str, list[Task]]:
    """Return the run's submitted tasks, grouped by name."""
    detail = await sm.task_state.get_dag_run(dag_run_id)
    assert detail is not None
    grouped: dict[str, list[Task]] = {}
    for task in await sm.task_state.get_tasks_bulk(detail.task_ids):
        if task is not None and task.status != TaskStatus.UNSUBMITTED:
            grouped.setdefault(task.name, []).append(task)
    return grouped


async def _status(sm: StateManager, dag_run_id: ULID) -> DagRunStatus:
    detail = await sm.get_dag_run(dag_run_id)
    assert detail is not None
    return detail.status


async def _cleaner_stalls(sm: StateManager, task_id: ULID) -> None:
    """Do what the Cleaner does to a task whose heartbeat lapsed: STALLED, then record it."""
    (stored,) = await sm.task_state.get_tasks_bulk([task_id])
    assert stored is not None
    stored.set_status(TaskStatus.STALLED)
    assert await Cleaner(sm)._mark_task_stale(stored, needs_dlq=False, now=dt.datetime.now(dt.UTC))


async def _resume_and_finish(sm: StateManager, dag_run_id: ULID, task_id: ULID) -> DagRunStatus:
    """Resume the run, let the stuck task succeed, run its successor; return the run's status."""
    assert (await sm.resume_dag_run(dag_run_id)).resumed_task_ids == [task_id]
    assert (await _run(sm, task_id)).status == TaskStatus.COMPLETED
    for second in (await _by_name(sm, dag_run_id)).get("second", []):
        await _run(sm, second.id)
    return await _status(sm, dag_run_id)


async def _halt_then_resume(sm: StateManager, diagram: str, router: str, choice: str) -> tuple[ULID, ULID]:
    """Run the root with its router unregistered (it halts), register the router, resume."""
    dag_run_id, (root,) = await sm.submit_dag(*parse_mermaid_dag(diagram), name="t")
    await _run(sm, root.id)
    register_router(name=router, version=0)(lambda results: choice)
    (placeholder_id,) = (await sm.resume_dag_run(dag_run_id)).resumed_task_ids
    return dag_run_id, placeholder_id
