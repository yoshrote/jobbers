"""
Redoing a continuation: a task whose function succeeded but whose post-processing failed.

Such a task ends ``CONTINUATION_FAILED`` with its results and ``continuation_pending``
stored. A resume puts it back on its queue, and the worker redoes only the
post-processing, without calling the function. Each test makes one step of the
post-processing fail partway, resumes, and checks that nothing already done is done
twice and nothing lost stays lost.

These run against real backends (``state_manager_real_ta``: RedisTaskState on the real Redis
with its Lua scripts; ``state_manager_sql``: the SQL adapters over SQLite) driven through
``TaskProcessor.process``, the worker's own entry point: the guarantees are about
atomicity and idempotency, which a stub cannot vouch for.
"""

from __future__ import annotations

from collections import Counter
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

import pytest

from jobbers.models.dag import DAGNode, DagRunStatus, DynamicFanOut, TaskResult
from jobbers.models.router import RouteTo
from jobbers.models.task import Task, TaskStatus
from jobbers.models.task_config import DeadLetterPolicy
from jobbers.registry import register_router, register_task, reset_registry
from jobbers.task_processor import TaskProcessor
from jobbers.utils.mermaid_dag import parse_mermaid_dag

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    from ulid import ULID

CALLS: Counter[str] = Counter()
RESULTS: dict[str, dict[str, Any]] = {}
TASK_NAMES = ("first", "second", "join", "fast", "slow", "notify", "split", "leaf", "collect")


@pytest.fixture(autouse=True)
def _registry():
    reset_registry()
    CALLS.clear()
    RESULTS.clear()
    for name in TASK_NAMES:

        def _make(task_name: str):
            async def _task(**kwargs: Any) -> dict[str, Any]:
                CALLS[task_name] += 1
                return dict(RESULTS.get(task_name, {}))

            return _task

        register_task(name=name, version=0, dead_letter_policy=DeadLetterPolicy.SAVE)(_make(name))

    @register_task(name="spawn", version=0)
    async def spawn(**kwargs: Any) -> TaskResult:
        CALLS["spawn"] += 1
        arms = [DAGNode("leaf", parameters={"i": i}) for i in range(2)]
        return TaskResult(results={}, fanout=DynamicFanOut(arms=arms, collector=DAGNode("collect")))

    yield
    reset_registry()


@pytest.fixture
def single_attempt(monkeypatch):
    """
    Turn the inline retry off, so one injected failure ends the task CONTINUATION_FAILED.

    The resume tests below are about the redo a resume runs; with the inline retry on, the
    worker would redo the step itself before giving up (see the inline-retry tests).
    """
    monkeypatch.setattr("jobbers.task_processor.CONTINUATION_ATTEMPTS", 1)


@pytest.fixture(params=["redis", "sql"])
def sm(request):
    return request.getfixturevalue(
        "state_manager_real_ta" if request.param == "redis" else "state_manager_sql"
    )


@contextmanager
def failing_once(obj: Any, method: str, when: Callable[..., bool]) -> Iterator[list[bool]]:
    """Make *obj.method* raise a store error the first time *when(args)* holds; yields whether it did."""
    real = getattr(obj, method)
    fired: list[bool] = []

    async def _async(*args: Any, **kwargs: Any) -> Any:
        if not fired and when(*args, **kwargs):
            fired.append(True)
            raise ConnectionError("store unavailable")
        return await real(*args, **kwargs)

    setattr(obj, method, _async)
    try:
        yield fired
    finally:
        delattr(obj, method)


def _names(tasks: list[Task]) -> set[str]:
    return {t.name for t in tasks}


def submitting(name: str) -> Callable[..., bool]:
    """Match, for ``failing_once``, a call submitting a task called *name*."""
    return lambda tasks, *a, **kw: name in _names(tasks)


async def _tasks(sm, dag_run_id: ULID) -> dict[str, list[Task]]:
    """Group the run's tasks by name, leaving out a pre-saved collector not yet released."""
    detail = await sm.task_state.get_dag_run(dag_run_id)
    assert detail is not None
    grouped: dict[str, list[Task]] = {}
    for tid in detail.task_ids:
        task = await sm.task_state.get_task(tid)
        if task is not None and task.status != TaskStatus.UNSUBMITTED:
            grouped.setdefault(task.name, []).append(task)
    return grouped


async def _one(sm, dag_run_id: ULID, name: str) -> Task:
    (task,) = (await _tasks(sm, dag_run_id))[name]
    return task


async def _run(processor: TaskProcessor, task_id: ULID) -> Task:
    """Pick the stored task up the way a worker does after popping it, and process it."""
    task = await processor.state_manager.task_state.get_task(task_id)
    assert task is not None
    assert task.status == TaskStatus.SUBMITTED
    await processor.process(task)
    stored = await processor.state_manager.task_state.get_task(task_id)
    assert stored is not None
    return stored


async def _run_status(sm, dag_run_id: ULID) -> DagRunStatus:
    detail = await sm.get_dag_run(dag_run_id)
    assert detail is not None
    return detail.status


async def _resume(sm, dag_run_id: ULID) -> list[ULID]:
    return (await sm.resume_dag_run(dag_run_id)).resumed_task_ids


# ── joins ─────────────────────────────────────────────────────────────────────

JOIN = """
flowchart TD
    A["first"] --> J["join"]
    B["second"] --> J
"""


@pytest.mark.asyncio
async def test_a_lost_join_submission_is_made_by_the_redo(sm, single_attempt):
    """
    The last predecessor reports to the join, then fails to submit it.

    Its report is not repeatable (a second one gets -1), so without the redo checking
    whether the join is due, the join would never run.
    """
    processor = TaskProcessor(sm)
    RESULTS["second"] = {"value": 2}
    dag_run_id, (a, b) = await sm.submit_dag(*parse_mermaid_dag(JOIN), name="t")
    await _run(processor, a.id)

    with failing_once(sm, "submit_in_scope", submitting("join")) as fired:
        b = await _run(processor, b.id)
    assert fired

    assert b.status == TaskStatus.CONTINUATION_FAILED
    assert b.continuation_pending is True
    assert b.results == {"value": 2}
    assert any("post_process failed" in e for e in b.errors)
    assert "join" not in await _tasks(sm, dag_run_id)
    assert await _run_status(sm, dag_run_id) == DagRunStatus.PARTIAL_FAILURE  # held, and visibly failed
    assert [t.id for t in await sm.dead_queue.get_by_ids([str(b.id)])] == [b.id]  # its policy is SAVE

    assert await _resume(sm, dag_run_id) == [b.id]
    b = await _run(processor, b.id)

    assert b.status == TaskStatus.COMPLETED
    assert b.continuation_pending is False
    assert CALLS["second"] == 1, "the function must not run again"
    join = await _one(sm, dag_run_id, "join")
    assert join.status == TaskStatus.SUBMITTED
    assert join.parent_ids == sorted([a.id, b.id])

    await _run(processor, join.id)
    assert await _run_status(sm, dag_run_id) == DagRunStatus.COMPLETE


# ── successors and routers ────────────────────────────────────────────────────

ROUTED = """
flowchart TD
    A["first"] --> R{"pick"}
    R --> F["fast"]
    R --> S["slow"]
    A --> N["notify"]
"""


@pytest.mark.asyncio
async def test_a_successor_the_failed_attempt_submitted_is_not_submitted_again(sm, single_attempt):
    """
    The router's choice is submitted, and has even run, before the chain successor fails.

    The redo re-runs the router (pure, same stored results, same choice) but must leave
    the chosen task alone, and submit only the successor that was lost.
    """
    picks: list[str] = []

    @register_router(name="pick", version=0)
    def pick(results: dict[str, Any]) -> str:
        picks.append("fast")
        return "fast"

    processor = TaskProcessor(sm)
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ROUTED), name="t")
    with failing_once(sm, "submit_in_scope", submitting("notify")):
        a = await _run(processor, a.id)
    assert a.status == TaskStatus.CONTINUATION_FAILED

    fast = await _run(processor, (await _one(sm, dag_run_id, "fast")).id)
    assert fast.status == TaskStatus.COMPLETED

    await _resume(sm, dag_run_id)
    a = await _run(processor, a.id)

    assert a.status == TaskStatus.COMPLETED
    assert CALLS["first"] == 1
    assert picks == ["fast", "fast"]
    after = await _tasks(sm, dag_run_id)
    assert [t.status for t in after["fast"]] == [TaskStatus.COMPLETED], "the routed task was not resubmitted"
    assert after["fast"][0].completed_at == fast.completed_at
    assert CALLS["fast"] == 1
    assert "slow" not in after

    await _run(processor, after["notify"][0].id)
    assert await _run_status(sm, dag_run_id) == DagRunStatus.COMPLETE


@pytest.mark.asyncio
async def test_a_routing_that_failed_into_a_placeholder_is_left_to_it(sm, monkeypatch, single_attempt):
    """
    The router is not registered (a rolling deploy), so it halts into a placeholder; then a later step fails.

    Resuming requeues both. The parent's redo must not route -- the placeholder is the
    routing's own retry -- or both would submit the chosen task.
    """
    from jobbers import db
    from jobbers.context import _current_task
    from jobbers.system_tasks import rerun_router

    monkeypatch.setattr(db, "get_state_manager", lambda: sm)
    processor = TaskProcessor(sm)
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ROUTED), name="t")
    with failing_once(sm, "submit_in_scope", submitting("notify")):
        a = await _run(processor, a.id)
    assert a.status == TaskStatus.CONTINUATION_FAILED

    @register_router(name="pick", version=0)
    def pick(results: dict[str, Any]) -> RouteTo:
        return RouteTo("fast")

    resumed = await _resume(sm, dag_run_id)
    assert len(resumed) == 2
    (placeholder_id,) = [tid for tid in resumed if tid != a.id]

    a = await _run(processor, a.id)
    assert a.status == TaskStatus.COMPLETED
    assert "fast" not in await _tasks(sm, dag_run_id), (
        "the parent's redo must leave routing to the placeholder"
    )

    placeholder = await sm.task_state.get_task(placeholder_id)
    assert placeholder is not None
    token = _current_task.set(placeholder)
    try:
        await rerun_router(**placeholder.parameters)
    finally:
        _current_task.reset(token)
    assert len((await _tasks(sm, dag_run_id))["fast"]) == 1


# ── fan-outs ──────────────────────────────────────────────────────────────────

FANOUT = """
flowchart TD
    D["split"] ==> X["leaf"]
    X --o C["collect"]
"""

FANOUT_AND_SUCCESSOR = """
flowchart TD
    D["split"] ==> X["leaf"]
    X --o C["collect"]
    D --> N["notify"]
"""


def _collector_id(dispatcher: Task) -> ULID:
    (cb,) = [c for c in dispatcher.dag_callbacks if getattr(c, "type", None) == "dynamic_fanout"]
    return cb.collector.id  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_a_fanout_dispatch_is_all_or_nothing(sm, single_attempt):
    """
    Recording the fan-out fails after the arm joins and the collector were staged.

    All of the dispatch is one transaction, so nothing of it is left: no arms, no
    collector record. The redo dispatches it once.
    """
    processor = TaskProcessor(sm)
    RESULTS["split"] = {"items": [{"i": 0}, {"i": 1}]}
    dag_run_id, (d,) = await sm.submit_dag(*parse_mermaid_dag(FANOUT), name="t")

    real_stage = sm.task_state.stage_init_fanout

    async def _stage_then_fail(*args: Any, **kwargs: Any) -> None:
        await real_stage(*args, **kwargs)
        raise ConnectionError("store unavailable")

    sm.task_state.stage_init_fanout = _stage_then_fail
    try:
        d = await _run(processor, d.id)
    finally:
        del sm.task_state.stage_init_fanout
    assert d.status == TaskStatus.CONTINUATION_FAILED
    assert "leaf" not in await _tasks(sm, dag_run_id)
    assert await sm.task_state.get_task(_collector_id(d)) is None, "the collector's pre-save rolled back too"

    await _resume(sm, dag_run_id)
    d = await _run(processor, d.id)
    assert d.status == TaskStatus.COMPLETED
    assert CALLS["split"] == 1

    leaves = sorted((await _tasks(sm, dag_run_id))["leaf"], key=lambda t: t.parameters["i"])
    assert len(leaves) == 2
    for leaf in leaves:
        await _run(processor, leaf.id)
    collect = await _one(sm, dag_run_id, "collect")
    assert collect.parent_ids == [leaf.id for leaf in leaves]
    await _run(processor, collect.id)
    assert await _run_status(sm, dag_run_id) == DagRunStatus.COMPLETE


@pytest.mark.asyncio
async def test_a_dispatched_fanout_is_not_dispatched_again(sm, single_attempt):
    """The fan-out went out, then a successor failed: the redo submits the successor and no second set of arms."""
    processor = TaskProcessor(sm)
    RESULTS["split"] = {"items": [{"i": 0}, {"i": 1}]}
    dag_run_id, (d,) = await sm.submit_dag(*parse_mermaid_dag(FANOUT_AND_SUCCESSOR), name="t")
    with failing_once(sm, "submit_in_scope", submitting("notify")):
        d = await _run(processor, d.id)
    assert d.status == TaskStatus.CONTINUATION_FAILED
    first_leaves = {t.id for t in (await _tasks(sm, dag_run_id))["leaf"]}
    assert len(first_leaves) == 2

    await _resume(sm, dag_run_id)
    d = await _run(processor, d.id)
    assert d.status == TaskStatus.COMPLETED

    after = await _tasks(sm, dag_run_id)
    assert {t.id for t in after["leaf"]} == first_leaves
    assert len(after["notify"]) == 1
    for task in [*after["leaf"], *after["notify"]]:
        await _run(processor, task.id)
    await _run(processor, (await _one(sm, dag_run_id, "collect")).id)
    assert await _run_status(sm, dag_run_id) == DagRunStatus.COMPLETE


@pytest.mark.asyncio
async def test_a_lost_collector_submission_is_made_by_the_redo(sm, single_attempt):
    """
    The last arm closes its fan-out, then fails to submit the collector.

    Its close is not repeatable (a second one reports nothing), so the redo asks whether
    the fan-out is finished and submits the collector if it is.
    """
    processor = TaskProcessor(sm)
    RESULTS["split"] = {"items": [{"i": 0}]}
    dag_run_id, (d,) = await sm.submit_dag(*parse_mermaid_dag(FANOUT), name="t")
    await _run(processor, d.id)
    leaf = await _one(sm, dag_run_id, "leaf")

    with failing_once(sm, "submit_tasks_batch", submitting("collect")) as fired:
        leaf = await _run(processor, leaf.id)
    assert fired
    assert leaf.status == TaskStatus.CONTINUATION_FAILED
    assert "collect" not in await _tasks(sm, dag_run_id)

    await _resume(sm, dag_run_id)
    leaf = await _run(processor, leaf.id)
    assert leaf.status == TaskStatus.COMPLETED
    assert CALLS["leaf"] == 1

    collect = await _one(sm, dag_run_id, "collect")
    assert collect.status == TaskStatus.SUBMITTED
    assert collect.parent_ids == [leaf.id]
    await _run(processor, collect.id)
    assert await _run_status(sm, dag_run_id) == DagRunStatus.COMPLETE


@pytest.mark.asyncio
async def test_a_returned_fanout_is_stored_and_dispatched_by_the_redo(sm, single_attempt):
    """
    A fan-out the function returned exists only in the worker's memory, so it is stored with the failure.

    The redo dispatches the stored copy, with the arm and collector ids the function minted.
    """
    processor = TaskProcessor(sm)
    dag_run_id, (a,) = await sm.submit_dag(DAGNode("spawn"), name="t")
    with failing_once(sm, "dispatch_fanout", lambda *a, **kw: True):
        a = await _run(processor, a.id)
    assert a.status == TaskStatus.CONTINUATION_FAILED
    assert a.pending_fanout is not None
    arm_ids = [arm.id for arm in a.pending_fanout.arms]
    collector_id = a.pending_fanout.collector.id

    await _resume(sm, dag_run_id)
    a = await _run(processor, a.id)
    assert a.status == TaskStatus.COMPLETED
    assert a.pending_fanout is None
    assert CALLS["spawn"] == 1

    leaves = (await _tasks(sm, dag_run_id))["leaf"]
    assert sorted(t.id for t in leaves) == sorted(arm_ids)
    for leaf in leaves:
        await _run(processor, leaf.id)
    collect = await _one(sm, dag_run_id, "collect")
    assert collect.id == collector_id
    await _run(processor, collect.id)
    assert await _run_status(sm, dag_run_id) == DagRunStatus.COMPLETE


@pytest.mark.asyncio
async def test_a_failing_redo_fails_again_and_stays_resumable(sm, single_attempt):
    """A redo whose post-processing fails again ends CONTINUATION_FAILED again, still without calling the function."""
    processor = TaskProcessor(sm)
    dag_run_id, (a, b) = await sm.submit_dag(*parse_mermaid_dag(JOIN), name="t")
    await _run(processor, a.id)
    with failing_once(sm, "submit_in_scope", submitting("join")):
        await _run(processor, b.id)

    await _resume(sm, dag_run_id)
    with failing_once(sm, "submit_in_scope", submitting("join")):
        b = await _run(processor, b.id)
    assert b.status == TaskStatus.CONTINUATION_FAILED
    assert b.continuation_pending is True
    assert CALLS["second"] == 1

    await _resume(sm, dag_run_id)
    b = await _run(processor, b.id)
    assert b.status == TaskStatus.COMPLETED
    assert len((await _tasks(sm, dag_run_id))["join"]) == 1


# ── the inline retry ──────────────────────────────────────────────────────────
#
# Before marking a task CONTINUATION_FAILED, the worker retries its post-processing
# (CONTINUATION_ATTEMPTS attempts in all), each retry a redo. These tests run with that
# retry on: a brief failure is absorbed without a resume, and nothing is done twice.


def failing_times(obj: Any, method: str, when: Callable[..., bool], times: int):
    """Like ``failing_once``, but raise on the first *times* matching calls."""
    real = getattr(obj, method)
    fired: list[bool] = []

    async def _async(*args: Any, **kwargs: Any) -> Any:
        if len(fired) < times and when(*args, **kwargs):
            fired.append(True)
            raise ConnectionError("store unavailable")
        return await real(*args, **kwargs)

    return _async, fired


@pytest.mark.asyncio
async def test_a_brief_failure_is_retried_inline_and_the_join_is_submitted_once(sm):
    """The lost-join case, absorbed by the worker: the retry finds the join due and submits it, once."""
    processor = TaskProcessor(sm)
    dag_run_id, (a, b) = await sm.submit_dag(*parse_mermaid_dag(JOIN), name="t")
    await _run(processor, a.id)

    with failing_once(sm, "submit_in_scope", submitting("join")) as fired:
        b = await _run(processor, b.id)
    assert fired

    assert b.status == TaskStatus.COMPLETED
    assert b.continuation_pending is False
    assert await sm.dead_queue.get_by_ids([str(b.id)]) == []
    assert CALLS["second"] == 1
    (join,) = (await _tasks(sm, dag_run_id))["join"]
    assert join.parent_ids == sorted([a.id, b.id])
    await _run(processor, join.id)
    assert await _run_status(sm, dag_run_id) == DagRunStatus.COMPLETE


@pytest.mark.asyncio
async def test_an_inline_retry_does_not_resubmit_what_the_failed_attempt_did(sm):
    """The router's choice went out before the chain successor failed: the retry submits only the successor."""

    @register_router(name="pick", version=0)
    def pick(results: dict[str, Any]) -> str:
        return "fast"

    processor = TaskProcessor(sm)
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ROUTED), name="t")
    with failing_once(sm, "submit_in_scope", submitting("notify")):
        a = await _run(processor, a.id)

    assert a.status == TaskStatus.COMPLETED
    after = await _tasks(sm, dag_run_id)
    assert len(after["fast"]) == 1
    assert len(after["notify"]) == 1
    assert "slow" not in after


@pytest.mark.asyncio
async def test_an_inline_retry_does_not_dispatch_a_fanout_twice(sm):
    processor = TaskProcessor(sm)
    RESULTS["split"] = {"items": [{"i": 0}, {"i": 1}]}
    dag_run_id, (d,) = await sm.submit_dag(*parse_mermaid_dag(FANOUT_AND_SUCCESSOR), name="t")
    with failing_once(sm, "submit_in_scope", submitting("notify")):
        d = await _run(processor, d.id)

    assert d.status == TaskStatus.COMPLETED
    after = await _tasks(sm, dag_run_id)
    assert len(after["leaf"]) == 2
    assert len(after["notify"]) == 1


@pytest.mark.asyncio
async def test_a_failure_on_every_attempt_ends_continuation_failed(sm, monkeypatch):
    """Once every inline attempt has failed, the task is marked CONTINUATION_FAILED, as before."""
    from jobbers import task_processor

    processor = TaskProcessor(sm)
    dag_run_id, (a, b) = await sm.submit_dag(*parse_mermaid_dag(JOIN), name="t")
    await _run(processor, a.id)

    failing, fired = failing_times(
        sm, "submit_in_scope", submitting("join"), task_processor.CONTINUATION_ATTEMPTS
    )
    with monkeypatch.context() as m:
        m.setattr(sm, "submit_in_scope", failing)
        b = await _run(processor, b.id)

    assert len(fired) == task_processor.CONTINUATION_ATTEMPTS
    assert b.status == TaskStatus.CONTINUATION_FAILED
    assert sum("post_process failed" in e for e in b.errors) == 1
    assert "join" not in await _tasks(sm, dag_run_id)

    await _resume(sm, dag_run_id)
    b = await _run(processor, b.id)
    assert b.status == TaskStatus.COMPLETED
    assert len((await _tasks(sm, dag_run_id))["join"]) == 1
