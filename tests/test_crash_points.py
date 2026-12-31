"""
Crash-point sweep: kill the worker at every store call of a DAG run, then recover.

See "Testing lessons" in .claude/plans/2026-09-29-consistency-and-races.md. For each scenario, a clean run first
counts the store calls the worker makes (M). Then, for every N in 1..M, a fresh run of the
same scenario is processed with the worker "killed" at its Nth store call: that call and
every later one raise ``_Killed``, a ``BaseException`` nothing in jobbers catches, so no
``finally`` gets to write either, as when the process dies. The surviving processes then
recover it: the Cleaner (stall and frozen-continuation checks) and resumes, with workers
processing whatever is queued, until the run completes or stops making progress.

Asserted for every N:

- the run completes;
- each task ran its function only while its result was not yet stored, so nothing that
  succeeded ran again;
- every node ran exactly as many times as the diagram says (no duplicate successors,
  arms or collectors);
- a fan-out's collector has the arms' terminals as its parents.

Runs on RedisTaskState on the real Redis and on the SQL adapters over SQLite.
"""

from __future__ import annotations

import datetime as dt
import inspect
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import pytest

from jobbers import db
from jobbers.cleaner import Cleaner, CleanerOptions
from jobbers.context import get_current_task
from jobbers.models.dag import DagRunStatus
from jobbers.models.task import Task, TaskStatus
from jobbers.registry import register_router, register_task, reset_registry
from jobbers.task_processor import TaskProcessor
from jobbers.utils.mermaid_dag import parse_mermaid_dag

if TYPE_CHECKING:
    from collections.abc import Iterator

    from ulid import ULID


class _Killed(BaseException):
    """The worker process died at this store call."""


TINY = dt.timedelta(microseconds=1)
RESULTS: dict[str, dict[str, Any]] = {}
# Set while a scenario runs: (task id) -> how many times its function ran with a result already stored.
RERUN_AFTER_RESULT: list[ULID] = []
REAL_GET: list[Any] = []


@dataclass
class Scenario:
    """One DAG shape to sweep, and what its completed run must contain."""

    name: str
    diagram: str
    # Expected number of tasks of each name once the run completes.
    counts: dict[str, int]
    results: dict[str, dict[str, Any]]


SCENARIOS = [
    Scenario("chain", 'flowchart TD\n    A["first"] --> B["second"]\n', {"first": 1, "second": 1}, {}),
    Scenario(
        "join",
        'flowchart TD\n    A["first"] --> B["second"]\n    A --> C["third"]\n'
        '    B --> J["collect"]\n    C --> J\n',
        {"first": 1, "second": 1, "third": 1, "collect": 1},
        {},
    ),
    Scenario(
        "fanout",
        'flowchart TD\n    A["split"] ==> L["leaf"]\n    L --o C["collect"]\n',
        {"split": 1, "leaf": 2, "collect": 1},
        {"split": {"items": [{"i": 0}, {"i": 1}]}},
    ),
    Scenario(
        "router",
        'flowchart TD\n    A["first"] --> R{"pick"}\n    R --> B["second"]\n',
        {"first": 1, "second": 1},
        {},
    ),
]


@pytest.fixture(autouse=True)
def _registry():
    reset_registry()

    def _make(name: str):
        async def _task(**kwargs: Any) -> dict[str, Any]:
            me = get_current_task()
            stored = await REAL_GET[0](me.id)
            if stored is not None and (stored.status == TaskStatus.COMPLETED or stored.continuation_pending):
                RERUN_AFTER_RESULT.append(me.id)
            return dict(RESULTS.get(name, {}))

        return _task

    for name in ("first", "second", "third", "split", "leaf", "collect"):
        register_task(name=name, version=0, max_heartbeat_interval=TINY)(_make(name))
    register_router(name="pick", version=0)(lambda results: "second")
    yield
    reset_registry()
    RESULTS.clear()
    RERUN_AFTER_RESULT.clear()
    REAL_GET.clear()


@pytest.fixture(params=["redis", "sql"])
def sm(request, monkeypatch):
    state_manager = request.getfixturevalue(
        "state_manager_real_ta" if request.param == "redis" else "state_manager_sql"
    )
    monkeypatch.setattr(db, "get_state_manager", lambda: state_manager)
    monkeypatch.setattr("jobbers.task_processor.CONTINUATION_ATTEMPTS", 1)
    REAL_GET.append(state_manager.task_state.get_task)
    return state_manager


class _Counter:
    def __init__(self, kill_at: int | None) -> None:
        self.calls = 0
        self.kill_at = kill_at
        self.dead = False
        self.killed_in = ""

    def tick(self, name: str) -> None:
        if self.dead:
            raise _Killed
        self.calls += 1
        self.killed_in = name
        if self.kill_at is not None and self.calls >= self.kill_at:
            self.dead = True
            raise _Killed


def _stores(sm) -> list[Any]:
    seen: list[Any] = []
    for store in (sm.task_state, sm.task_submit, sm.dead_queue, sm.task_scheduler, sm.cron_dag_scheduler):
        if all(store is not s for s in seen):
            seen.append(store)
    return seen


@contextmanager
def _worker(sm, counter: _Counter) -> Iterator[None]:
    """Count (and, at the kill point, fail) every awaited store call, pipelines' execute included."""
    patched: list[tuple[Any, str]] = []

    def _wrap_coro(fn: Any, name: str) -> Any:
        async def _counted(*args: Any, **kwargs: Any) -> Any:
            counter.tick(name)
            return await fn(*args, **kwargs)

        return _counted

    def _pipeline_wrapper(store: Any) -> Any:
        def _wrap_pipeline(fn: Any) -> Any:
            def _pipeline(*args: Any, **kwargs: Any) -> Any:
                pipe = fn(*args, **kwargs)
                pipe.execute = _wrap_coro(pipe.execute, f"{type(store).__name__}.pipeline().execute")
                return pipe

            return _pipeline

        return _wrap_pipeline

    for store in _stores(sm):
        _wrap_pipeline = _pipeline_wrapper(store)
        for name in dir(type(store)):
            if name.startswith("__"):
                continue
            attr = getattr(store, name, None)
            if name == "pipeline" and callable(attr):
                setattr(store, name, _wrap_pipeline(attr))
            elif inspect.iscoroutinefunction(attr):
                setattr(store, name, _wrap_coro(attr, f"{type(store).__name__}.{name}"))
            else:
                continue
            patched.append((store, name))
    try:
        yield
    finally:
        for store, name in patched:
            delattr(store, name)


async def _run_tasks(sm, dag_run_id: ULID) -> bool:
    """Process every task of the run stored SUBMITTED, as workers would. Returns whether any ran."""
    detail = await sm.task_state.get_dag_run(dag_run_id)
    if detail is None:
        return False
    ran = False
    for task in await sm.task_state.get_tasks_bulk(detail.task_ids):
        if task is not None and task.status == TaskStatus.SUBMITTED:
            await TaskProcessor(sm).process(task)
            ran = True
    return ran


async def _status(sm, dag_run_id: ULID) -> DagRunStatus | None:
    run = await sm.get_dag_run(dag_run_id)
    return None if run is None else run.status


async def _recover(sm, dag_run_id: ULID, rounds: int = 12) -> None:
    for _ in range(rounds):
        while await _run_tasks(sm, dag_run_id):
            pass
        if await _status(sm, dag_run_id) == DagRunStatus.COMPLETE:
            return
        await Cleaner(sm).run(CleanerOptions(stale_time=TINY, frozen_continuation_age=TINY))
        if (await sm.can_resume_dag_run(dag_run_id)).resumable:
            await sm.resume_dag_run(dag_run_id)


async def _check(sm, dag_run_id: ULID, scenario: Scenario, label: str) -> None:
    status = await _status(sm, dag_run_id)
    detail = await sm.task_state.get_dag_run(dag_run_id)
    assert detail is not None, label
    tasks = [t for t in await sm.task_state.get_tasks_bulk(detail.task_ids) if t is not None]
    summary = sorted((t.name, t.status.value) for t in tasks)
    check = await sm.can_resume_dag_run(dag_run_id)
    assert status == DagRunStatus.COMPLETE, (
        f"{label}: run ended {status}; tasks {summary}; resume-check {check.reason}"
    )
    counts: dict[str, int] = {}
    for t in tasks:
        if t.status != TaskStatus.UNSUBMITTED:
            counts[t.name] = counts.get(t.name, 0) + 1
    assert counts == scenario.counts, f"{label}: {counts}"
    assert not RERUN_AFTER_RESULT, f"{label}: a task ran again after its result was stored"
    if scenario.name == "fanout":
        (collector,) = [t for t in tasks if t.name == "collect"]
        leaves = {t.id for t in tasks if t.name == "leaf"}
        assert set(collector.parent_ids) == leaves, f"{label}: collector parents {collector.parent_ids}"


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", SCENARIOS, ids=[s.name for s in SCENARIOS])
async def test_a_run_recovers_from_a_worker_killed_at_any_store_call(sm, scenario):
    RESULTS.clear()
    RESULTS.update(scenario.results)
    specs = parse_mermaid_dag(scenario.diagram)

    # Count the worker's store calls in an undisturbed run.
    counter = _Counter(kill_at=None)
    dag_run_id, _roots = await sm.submit_dag(*specs, name=scenario.name)
    with _worker(sm, counter):
        while await _run_tasks(sm, dag_run_id):
            pass
    await _check(sm, dag_run_id, scenario, "undisturbed")
    total = counter.calls
    assert total > 0

    failures: list[str] = []
    for kill_at in range(1, total + 1):
        RERUN_AFTER_RESULT.clear()
        dag_run_id, _roots = await sm.submit_dag(*parse_mermaid_dag(scenario.diagram), name=scenario.name)
        counter = _Counter(kill_at=kill_at)
        with _worker(sm, counter):
            try:
                while await _run_tasks(sm, dag_run_id):
                    pass
            except _Killed:
                pass
        await _recover(sm, dag_run_id)
        try:
            await _check(sm, dag_run_id, scenario, f"killed at call {kill_at}/{total} ({counter.killed_in})")
        except AssertionError as exc:
            failures.append(str(exc))
    assert not failures, "\n".join(failures)


def test_the_harness_kills_with_something_jobbers_does_not_catch():
    assert not issubclass(_Killed, Exception)
    assert isinstance(_Killed(), BaseException)
    assert Task is not None
