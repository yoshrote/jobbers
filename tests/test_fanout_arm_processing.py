"""
Runtime tests for fan-out arms tracked as scopes.

Each arm instance is a scope (``Task.scope_id``) that closes when it has no pending
work left, and a fan-out's collector waits on its instances rather than on task ids.
So whatever an arm does at runtime -- route, fan out again, run an error handler --
the collector waits for all of it. These run against ``scoped_sm``
(RedisTaskState / RedisTaskSubmit over FakeRedis, real Lua scripts): the guarantees
are about ordering and atomicity a stub cannot vouch for.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pytest

from jobbers.models.dag import DagRunStatus
from jobbers.models.router import RouteTo
from jobbers.models.task import Task, TaskStatus
from jobbers.registry import register_router, register_task, reset_registry
from jobbers.task_processor import TaskProcessor
from jobbers.utils.mermaid_dag import parse_mermaid_dag

if TYPE_CHECKING:
    from ulid import ULID

TASK_NAMES = (
    "split",
    "prepare",
    "fan_again",
    "leaf",
    "inner_collect",
    "outer_collect",
    "after_inner",
    "side_step",
    "dispatch",
    "arm",
    "collect",
    "side",
    "rejoin",
    "load",
    "publish",
    "classify",
    "fast",
    "slow",
    "finish",
    "notify",
)


@pytest.fixture(autouse=True)
def _clean_registry():
    reset_registry()
    for name in TASK_NAMES:

        @register_task(name=name, version=0)
        async def _task(**kwargs):  # pragma: no cover - never executed here
            return {}

    yield
    reset_registry()


@pytest.fixture(params=["redis", "sql"])
def scoped_sm(request):
    """Every test here runs against both a Redis- and a SQL-backed StateManager."""
    return request.getfixturevalue(
        "state_manager_real_ta" if request.param == "redis" else "state_manager_sql"
    )


async def _by_name(sm, dag_run_id: ULID) -> dict[str, list[Task]]:
    """
    Group the run's *released* tasks by name.

    A fan-out's collector is pre-saved at dispatch, UNSUBMITTED, until its last arm
    finishes. SQL lists it among the run's tasks from then on (run membership is read from
    the tasks table); Redis only once it is submitted. Skipping UNSUBMITTED tasks makes
    "the collector has not been released yet" read the same on both.
    """
    detail = await sm.task_state.get_dag_run(dag_run_id)
    assert detail is not None
    grouped: dict[str, list[Task]] = {}
    for tid in detail.task_ids:
        task = await sm.task_state.get_task(tid)
        if task is not None and task.status != TaskStatus.UNSUBMITTED:
            grouped.setdefault(task.name, []).append(task)
    return grouped


async def _one(sm, dag_run_id: ULID, name: str) -> Task:
    (task,) = (await _by_name(sm, dag_run_id))[name]
    return task


async def _complete(processor: TaskProcessor, task: Task, results: dict | None = None) -> None:
    """Complete *task* the way the worker does: save, post-process, then close it out of its run."""
    task.status = TaskStatus.COMPLETED
    task.results = results or {}
    await processor.state_manager.save_task(task)
    await processor.post_process(task)
    await processor.state_manager.finalize_dag_run_task(task)


async def _fail(processor: TaskProcessor, task: Task) -> None:
    """Fail *task* permanently the way the worker does."""
    task.status = TaskStatus.FAILED
    await processor.state_manager.save_task(task)
    await processor.post_process_error(task)
    await processor.state_manager.finalize_dag_run_task(task)


# ── nested fan-outs ───────────────────────────────────────────────────────────

NESTED_FANOUT = """
flowchart TD
    A["split"]
    B["fan_again"]
    Y["leaf"]
    IC["inner_collect"]
    OC["outer_collect"]

    A ==> B
    B ==> Y
    Y --o IC
    IC --o OC
"""

MID_ARM_NESTED_FANOUT = """
flowchart TD
    A["split"]
    X["prepare"]
    B["fan_again"]
    Y["leaf"]
    IC["inner_collect"]
    OC["outer_collect"]

    A ==> X
    X --> B
    B ==> Y
    Y --o IC
    IC --o OC
"""


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "diagram", [NESTED_FANOUT, MID_ARM_NESTED_FANOUT], ids=["nested-at-arm-root", "nested-mid-arm"]
)
async def test_a_nested_fanout_holds_the_outer_collector_until_it_finishes(scoped_sm, diagram):
    """
    The outer collector waits for B's whole nested fan-out.

    B's collector is registered pending in B's own arm instance when B dispatches, so
    the outer arm cannot close until it has run. Its parent is the inner collector:
    the task that ended the outer arm.
    """
    sm = scoped_sm
    processor = TaskProcessor(sm)
    dag_run_id, (root,) = await sm.submit_dag(*parse_mermaid_dag(diagram), name="t")
    await _complete(processor, root, {"items": [{"i": 0}]})

    if diagram is MID_ARM_NESTED_FANOUT:
        await _complete(processor, await _one(sm, dag_run_id, "prepare"))

    await _complete(processor, await _one(sm, dag_run_id, "fan_again"), {"items": [{"j": 0}, {"j": 1}]})
    assert "outer_collect" not in await _by_name(sm, dag_run_id)

    for leaf in (await _by_name(sm, dag_run_id))["leaf"]:
        await _complete(processor, leaf)
    assert "outer_collect" not in await _by_name(sm, dag_run_id)

    inner = await _one(sm, dag_run_id, "inner_collect")
    await _complete(processor, inner)
    outer = await _one(sm, dag_run_id, "outer_collect")
    assert outer.status == TaskStatus.SUBMITTED
    assert outer.parent_ids == [inner.id]


@pytest.mark.asyncio
async def test_a_nested_dispatcher_may_have_its_own_successors(scoped_sm):
    """
    `B --> Q` beside `B ==> Y`: the outer arm stays open for both Q and B's fan-out.

    Before scopes this was a parse error -- B handed its arm's obligation to its
    collector, so Q would have run with nothing waiting on it.
    """
    sm = scoped_sm
    processor = TaskProcessor(sm)
    diagram = NESTED_FANOUT + '    B --> Q["side_step"]\n'
    dag_run_id, (root,) = await sm.submit_dag(*parse_mermaid_dag(diagram), name="t")
    await _complete(processor, root, {"items": [{"i": 0}]})
    await _complete(processor, await _one(sm, dag_run_id, "fan_again"), {"items": [{"j": 0}]})

    await _complete(processor, await _one(sm, dag_run_id, "leaf"))
    inner = await _one(sm, dag_run_id, "inner_collect")
    await _complete(processor, inner)
    assert "outer_collect" not in await _by_name(sm, dag_run_id), "still waiting on Q"

    side = await _one(sm, dag_run_id, "side_step")
    await _complete(processor, side)
    outer = await _one(sm, dag_run_id, "outer_collect")
    assert set(outer.parent_ids) == {inner.id, side.id}


@pytest.mark.asyncio
async def test_work_after_a_nested_collector_is_part_of_the_arm(scoped_sm):
    """`IC --> Z; Z --o OC`: the outer collector waits for Z, and Z is its parent."""
    sm = scoped_sm
    processor = TaskProcessor(sm)
    diagram = """
    flowchart TD
        A["split"] ==> B["fan_again"]
        B ==> Y["leaf"]
        Y --o IC["inner_collect"]
        IC --> Z["after_inner"]
        Z --o OC["outer_collect"]
    """
    dag_run_id, (root,) = await sm.submit_dag(*parse_mermaid_dag(diagram), name="t")
    await _complete(processor, root, {"items": [{"i": 0}]})
    await _complete(processor, await _one(sm, dag_run_id, "fan_again"), {"items": [{"j": 0}]})
    await _complete(processor, await _one(sm, dag_run_id, "leaf"))
    await _complete(processor, await _one(sm, dag_run_id, "inner_collect"))
    assert "outer_collect" not in await _by_name(sm, dag_run_id)

    after = await _one(sm, dag_run_id, "after_inner")
    await _complete(processor, after)
    assert (await _one(sm, dag_run_id, "outer_collect")).parent_ids == [after.id]


# ── routers inside an arm ─────────────────────────────────────────────────────

ROUTER_IN_ARM = """
flowchart TD
    D["dispatch"] ==> X["classify"]
    X --> R{"route_by_size"}
    R --> F["fast"]
    R --> S["slow"]
    F --o C["collect"]
    S --o C
"""


@pytest.mark.asyncio
async def test_a_router_inside_an_arm_holds_the_collector_for_the_routed_branch(scoped_sm):
    @register_router(name="route_by_size", version=0)
    def route_by_size(results):
        return "fast" if results["small"] else "slow"

    sm = scoped_sm
    processor = TaskProcessor(sm)
    dag_run_id, (root,) = await sm.submit_dag(*parse_mermaid_dag(ROUTER_IN_ARM), name="t")
    await _complete(processor, root, {"items": [{"i": 0}, {"i": 1}]})

    classified = sorted((await _by_name(sm, dag_run_id))["classify"], key=lambda t: t.parameters["i"])
    await _complete(processor, classified[0], {"small": True})
    await _complete(processor, classified[1], {"small": False})
    assert "collect" not in await _by_name(sm, dag_run_id), "routed branches still pending"

    fast = await _one(sm, dag_run_id, "fast")
    slow = await _one(sm, dag_run_id, "slow")
    await _complete(processor, slow)
    await _complete(processor, fast)
    assert (await _one(sm, dag_run_id, "collect")).parent_ids == [fast.id, slow.id]  # item order


@pytest.mark.asyncio
async def test_a_router_that_declines_inside_an_arm_makes_its_parent_the_terminal(scoped_sm):
    @register_router(name="route_by_size", version=0)
    def route_by_size(results):
        return None

    sm = scoped_sm
    processor = TaskProcessor(sm)
    dag_run_id, (root,) = await sm.submit_dag(*parse_mermaid_dag(ROUTER_IN_ARM), name="t")
    await _complete(processor, root, {"items": [{"i": 0}]})
    classified = await _one(sm, dag_run_id, "classify")
    await _complete(processor, classified, {"small": True})

    assert (await _one(sm, dag_run_id, "collect")).parent_ids == [classified.id]


@pytest.mark.asyncio
async def test_a_halted_router_inside_an_arm_holds_the_collector_until_resumed(scoped_sm, monkeypatch):
    """The FAILED placeholder is pending in the arm; resuming routes and the arm closes."""
    from jobbers import db
    from jobbers.system_tasks import rerun_router

    monkeypatch.setattr(db, "get_state_manager", lambda: scoped_sm)
    sm = scoped_sm
    processor = TaskProcessor(sm)
    dag_run_id, (root,) = await sm.submit_dag(*parse_mermaid_dag(ROUTER_IN_ARM), name="t")
    await _complete(processor, root, {"items": [{"i": 0}]})
    classified = await _one(sm, dag_run_id, "classify")
    await _complete(processor, classified, {"small": True})  # router not registered yet: halts

    assert "collect" not in await _by_name(sm, dag_run_id)
    detail = await sm.get_dag_run(dag_run_id)
    assert detail is not None
    assert detail.status == DagRunStatus.PARTIAL_FAILURE  # the halted routing; earlier tasks succeeded

    @register_router(name="route_by_size", version=0)
    def route_by_size(results):
        return RouteTo("fast")

    result = await sm.resume_dag_run(dag_run_id)
    (placeholder_id,) = result.resumed_task_ids
    placeholder = await sm.task_state.get_task(placeholder_id)
    assert placeholder is not None
    from jobbers.context import _current_task

    token = _current_task.set(placeholder)
    try:
        placeholder.results = await rerun_router(**placeholder.parameters)
    finally:
        _current_task.reset(token)
    await _complete(processor, placeholder, placeholder.results)
    assert "collect" not in await _by_name(sm, dag_run_id), "the routed task is still pending"

    fast = await _one(sm, dag_run_id, "fast")
    await _complete(processor, fast)
    assert (await _one(sm, dag_run_id, "collect")).parent_ids == [fast.id]


# ── failures inside an arm ────────────────────────────────────────────────────

ERROR_IN_ARM = """
flowchart TD
    D["dispatch"] ==> X["classify"]
    X --> Y["finish"]
    Y --o C["collect"]
    X -.-> E["notify"]
"""


@pytest.mark.asyncio
async def test_an_error_handler_does_not_release_the_collector(scoped_sm):
    """E runs when X fails, but X is still stuck: the arm stays open and the run failed."""
    sm = scoped_sm
    processor = TaskProcessor(sm)
    dag_run_id, (root,) = await sm.submit_dag(*parse_mermaid_dag(ERROR_IN_ARM), name="t")
    await _complete(processor, root, {"items": [{"i": 0}]})
    await _fail(processor, await _one(sm, dag_run_id, "classify"))

    await _complete(processor, await _one(sm, dag_run_id, "notify"))
    assert "collect" not in await _by_name(sm, dag_run_id)
    detail = await sm.get_dag_run(dag_run_id)
    assert detail is not None
    assert detail.status == DagRunStatus.PARTIAL_FAILURE


@pytest.mark.asyncio
async def test_a_resumed_task_drops_its_error_handlers_terminal(scoped_sm):
    """
    After a resume that succeeds, the collector sees the resumed path -- not the handler.

    E completed as a terminal of the arm while X was failed. Resuming X drops that
    entry, so the collector's parents are only Y.
    """
    sm = scoped_sm
    processor = TaskProcessor(sm)
    dag_run_id, (root,) = await sm.submit_dag(*parse_mermaid_dag(ERROR_IN_ARM), name="t")
    await _complete(processor, root, {"items": [{"i": 0}]})
    await _fail(processor, await _one(sm, dag_run_id, "classify"))
    await _complete(processor, await _one(sm, dag_run_id, "notify"))

    await sm.resume_dag_run(dag_run_id)
    await _complete(processor, await _one(sm, dag_run_id, "classify"))
    finish = await _one(sm, dag_run_id, "finish")
    await _complete(processor, finish)

    assert (await _one(sm, dag_run_id, "collect")).parent_ids == [finish.id]


@pytest.mark.asyncio
async def test_a_second_failure_fires_the_error_handler_again(scoped_sm):
    """Resume, fail again: E is re-registered pending and becomes the arm's terminal again."""
    sm = scoped_sm
    processor = TaskProcessor(sm)
    dag_run_id, (root,) = await sm.submit_dag(*parse_mermaid_dag(ERROR_IN_ARM), name="t")
    await _complete(processor, root, {"items": [{"i": 0}]})
    await _fail(processor, await _one(sm, dag_run_id, "classify"))
    await _complete(processor, await _one(sm, dag_run_id, "notify"))

    await sm.resume_dag_run(dag_run_id)
    await _fail(processor, await _one(sm, dag_run_id, "classify"))
    notify = await _one(sm, dag_run_id, "notify")
    assert notify.status == TaskStatus.SUBMITTED, "re-fired under its pre-assigned id"
    await _complete(processor, notify)
    assert "collect" not in await _by_name(sm, dag_run_id), "X is stuck again"


# ── siblings of a fan-out ─────────────────────────────────────────────────────

DISPATCHER_INTO_JOIN = """
flowchart TD
    A["load"]
    B["dispatch"]
    X["arm"]
    C["collect"]
    J["publish"]

    B ==> X
    X --o C
    A --> J
    B --> J
"""


@pytest.mark.asyncio
async def test_an_edge_from_a_dispatcher_means_after_the_dispatcher(scoped_sm):
    """
    `B --> J` with `A --> J`: J waits for A and B, not for B's fan-out.

    J and the fan-out are independent siblings: both are enqueued once B completes,
    J reads B's results, and a failing arm leaves J alone. The run reports the arm's
    failure as a partial failure.
    """
    sm = scoped_sm
    processor = TaskProcessor(sm)
    dag_run_id, roots = await sm.submit_dag(*parse_mermaid_dag(DISPATCHER_INTO_JOIN), name="t")
    load = next(t for t in roots if t.name == "load")
    dispatch = next(t for t in roots if t.name == "dispatch")
    await _complete(processor, load)
    await _complete(processor, dispatch, {"items": [{"i": 0}, {"i": 1}]})

    publish = await _one(sm, dag_run_id, "publish")
    assert publish.status == TaskStatus.SUBMITTED
    assert set(publish.parent_ids) == {load.id, dispatch.id}

    arms = (await _by_name(sm, dag_run_id))["arm"]
    await _fail(processor, arms[0])
    await _complete(processor, publish)  # unaffected by the failed arm
    detail = await sm.get_dag_run(dag_run_id)
    assert detail is not None
    assert detail.status == DagRunStatus.PARTIAL_FAILURE


REJOIN_AFTER_FANOUT = """
flowchart TD
    B["dispatch"]
    X["arm"]
    C["collect"]
    J["side"]
    K["rejoin"]

    B ==> X
    X --o C
    B --> J
    C --> K
    J --> K
"""


@pytest.mark.asyncio
async def test_a_collector_branch_can_rejoin_a_sibling_branch(scoped_sm):
    """
    `J` runs independently of the fan-out; `K` joins `J`'s branch with the collector's.

    `submit_dag` initialises `K`'s fan-in set with the collector's parse-time id. The
    fan-out used to re-mint the collector's ids when it dispatched, so the collector
    then closed a different, never-initialised set and `K` never ran.
    """
    sm = scoped_sm
    processor = TaskProcessor(sm)
    dag_run_id, (root,) = await sm.submit_dag(*parse_mermaid_dag(REJOIN_AFTER_FANOUT), name="t")
    await _complete(processor, root, {"items": [{"i": 0}, {"i": 1}]})

    # J is enqueued as soon as B completes, alongside the arms -- not after them.
    grouped = await _by_name(sm, dag_run_id)
    side = await _one(sm, dag_run_id, "side")
    assert len(grouped["arm"]) == 2
    await _complete(processor, side)
    assert "rejoin" not in await _by_name(sm, dag_run_id)

    for arm in grouped["arm"]:
        await _complete(processor, arm)
    collect = await _one(sm, dag_run_id, "collect")
    await _complete(processor, collect)

    rejoin = await _one(sm, dag_run_id, "rejoin")
    assert sorted(map(str, rejoin.parent_ids)) == sorted(map(str, [side.id, collect.id]))


FLAT_FANOUT = """
flowchart TD
    D["dispatch"] ==> X["arm"]
    X --o C["collect"]
"""


@pytest.mark.asyncio
async def test_a_collectors_parents_come_in_item_order(scoped_sm):
    """Arms finish in any order; the collector lists them in item order."""
    sm = scoped_sm
    processor = TaskProcessor(sm)
    dag_run_id, (root,) = await sm.submit_dag(*parse_mermaid_dag(FLAT_FANOUT), name="t")
    await _complete(processor, root, {"items": [{"i": i} for i in range(5)]})

    arms = sorted((await _by_name(sm, dag_run_id))["arm"], key=lambda t: t.parameters["i"])
    for arm in reversed(arms):
        await _complete(processor, arm)

    collect = await _one(sm, dag_run_id, "collect")
    assert collect.parent_ids == [arm.id for arm in arms]


@pytest.mark.asyncio
async def test_a_run_completes_once_the_collector_does(scoped_sm):
    """The collector is pending in the run before the last arm closes: no early completion."""
    sm = scoped_sm
    processor = TaskProcessor(sm)
    dag_run_id, (root,) = await sm.submit_dag(*parse_mermaid_dag(FLAT_FANOUT), name="t")
    await _complete(processor, root, {"items": [{"i": 0}]})
    await _complete(processor, await _one(sm, dag_run_id, "arm"))

    detail = await sm.get_dag_run(dag_run_id)
    assert detail is not None
    assert detail.status == DagRunStatus.RUNNING
    await _complete(processor, await _one(sm, dag_run_id, "collect"))
    detail = await sm.get_dag_run(dag_run_id)
    assert detail is not None
    assert detail.status == DagRunStatus.COMPLETE


NESTED_PER_ITEM = """
flowchart TD
    D["dispatch"] ==> B["fan_again"]
    B ==> R{"route_by_region"}
    R -->|us| US["leaf"]
    US --o IC["inner_collect"]
    IC --o OC["outer_collect"]
"""


@pytest.mark.asyncio
async def test_resuming_a_nested_per_item_fanout_holds_the_outer_arm_until_it_finishes(
    scoped_sm, monkeypatch
):
    """
    A per-item router fails inside an arm; the resume must not release the outer arm early.

    The placeholder is pending in the outer arm instance, and the re-driven fan-out's
    collector is registered there as the re-running task's successor -- so the outer
    collector waits for the whole re-driven fan-out. Before scopes the placeholder held
    the outer fan-in obligation and released it as soon as the arms were enqueued
    (code review finding 3).
    """
    from jobbers import db
    from jobbers.context import _current_task
    from jobbers.system_tasks import rerun_router

    monkeypatch.setattr(db, "get_state_manager", lambda: scoped_sm)
    sm = scoped_sm
    processor = TaskProcessor(sm)
    dag_run_id, (root,) = await sm.submit_dag(*parse_mermaid_dag(NESTED_PER_ITEM), name="t")
    await _complete(processor, root, {"items": [{"i": 0}]})
    # No router registered yet: the per-item routing halts and the inner fan-out is abandoned.
    await _complete(processor, await _one(sm, dag_run_id, "fan_again"), {"items": [{"region": "us"}]})
    assert "leaf" not in await _by_name(sm, dag_run_id)

    @register_router(name="route_by_region", version=0)
    def route_by_region(item):
        return RouteTo("leaf", queue=item["region"])

    (placeholder_id,) = (await sm.resume_dag_run(dag_run_id)).resumed_task_ids
    placeholder = await sm.task_state.get_task(placeholder_id)
    assert placeholder is not None
    token = _current_task.set(placeholder)
    try:
        results = await rerun_router(**placeholder.parameters)
    finally:
        _current_task.reset(token)
    await _complete(processor, placeholder, results)
    assert "outer_collect" not in await _by_name(sm, dag_run_id), "the re-driven arms are still pending"

    await _complete(processor, await _one(sm, dag_run_id, "leaf"))
    assert "outer_collect" not in await _by_name(sm, dag_run_id), "the inner collector is still pending"
    inner = await _one(sm, dag_run_id, "inner_collect")
    await _complete(processor, inner)
    assert (await _one(sm, dag_run_id, "outer_collect")).parent_ids == [inner.id]


# ── error edges on leaf nodes ─────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_a_failing_arm_leaf_fires_its_error_handler_in_the_arm(scoped_sm):
    """`X --o C; X -.-> E`: E runs when X fails; the arm stays open, as for any failure."""
    sm = scoped_sm
    processor = TaskProcessor(sm)
    diagram = """
    flowchart TD
        D["dispatch"] ==> X["arm"]
        X --o C["collect"]
        X -.-> E["notify"]
    """
    dag_run_id, (root,) = await sm.submit_dag(*parse_mermaid_dag(diagram), name="t")
    await _complete(processor, root, {"items": [{"i": 0}]})
    arm = await _one(sm, dag_run_id, "arm")
    await _fail(processor, arm)

    notify = await _one(sm, dag_run_id, "notify")
    assert notify.status == TaskStatus.SUBMITTED
    assert notify.scope_id == arm.scope_id, "the handler runs inside the arm"
    await _complete(processor, notify)
    assert "collect" not in await _by_name(sm, dag_run_id)


@pytest.mark.asyncio
async def test_a_failing_top_level_leaf_fires_its_error_handler(scoped_sm):
    sm = scoped_sm
    processor = TaskProcessor(sm)
    dag_run_id, (root,) = await sm.submit_dag(
        *parse_mermaid_dag('flowchart TD\n A["load"] -.-> E["notify"]\n'), name="t"
    )
    await _fail(processor, root)
    assert (await _one(sm, dag_run_id, "notify")).parent_ids == [root.id]


# ── an error handler firing more than once ────────────────────────────────────

JOIN_ON_ERROR_PATH = """
flowchart TD
    A["load"] --> B["finish"]
    A -.-> E["notify"]
    E --> E1["side"]
    E --> E2["side_step"]
    E1 --> K["rejoin"]
    E2 --> K
"""


@pytest.mark.asyncio
async def test_a_join_on_an_error_path_fires_each_time_the_path_does(scoped_sm):
    """
    The join is initialised when the error path fires, so a second failure fires it again.

    Before, nothing initialised a join inside an error path at all: `submit_dag` does not
    walk error subtrees, so the join's closes were no-ops and it never ran. And on SQL a
    re-initialised set kept the first firing's completed rows.
    """
    sm = scoped_sm
    processor = TaskProcessor(sm)
    dag_run_id, (root,) = await sm.submit_dag(*parse_mermaid_dag(JOIN_ON_ERROR_PATH), name="t")

    for attempt in (1, 2):
        if attempt == 2:
            await sm.resume_dag_run(dag_run_id)
            root = await _one(sm, dag_run_id, "load")
        await _fail(processor, root)
        await _complete(processor, await _one(sm, dag_run_id, "notify"))
        await _complete(processor, await _one(sm, dag_run_id, "side"))
        waiting = (await _by_name(sm, dag_run_id)).get("rejoin", [])
        assert all(t.status != TaskStatus.SUBMITTED for t in waiting), "fired before both branches"
        await _complete(processor, await _one(sm, dag_run_id, "side_step"))
        rejoin = await _one(sm, dag_run_id, "rejoin")
        assert rejoin.status == TaskStatus.SUBMITTED, f"attempt {attempt}: the join fires"
        await _complete(processor, rejoin)


# ── what the run views rely on ────────────────────────────────────────────────
#
# frontend/src/utils/dagViews.js places an arm instance's tasks by walking the arm template
# and the instance root's stored `dag_callbacks` side by side. That holds only if the stored
# copy has the template's shape under new ids, and the tasks that run carry the copy's ids.


def _spec_shape(spec: dict[str, Any], *, with_params: bool = True) -> tuple[Any, ...]:
    """Reduce a spec to what it runs and the shape of everything it can lead to, without ids."""
    params = repr(sorted(spec.get("parameters", {}).items())) if with_params else None
    return (spec["name"], spec["version"], spec["queue"], params, _callbacks_shape(spec["dag_callbacks"]))


def _callbacks_shape(callbacks: list[dict[str, Any]]) -> tuple[Any, ...]:
    """Reduce callbacks to their shape, without ids or order (the runtime need not keep the order)."""

    def one(cb: dict[str, Any]) -> tuple[Any, ...]:
        specs = [cb.get(k) for k in ("task", "error_callback", "degraded_callback", "arm_root", "collector")]
        routers = [cb.get(k) for k in ("router", "arm_router") if cb.get(k)]
        return (
            cb["type"],
            tuple(_spec_shape(x) if x else None for x in specs),
            tuple(
                (r["router"], r["version"], tuple(sorted(map(repr, map(_spec_shape, r["candidates"])))))
                for r in routers
            ),
        )

    return tuple(sorted(map(repr, map(one, callbacks))))


def _ids(obj: Any) -> set[str]:
    """Collect every id in a dumped spec tree."""
    found: set[str] = set()
    if isinstance(obj, dict):
        if "id" in obj:
            found.add(str(obj["id"]))
        for value in obj.values():
            found |= _ids(value)
    elif isinstance(obj, list):
        for value in obj:
            found |= _ids(value)
    return found


def _dumped(task: Task) -> list[dict[str, Any]]:
    return [cb.model_dump(mode="json") for cb in task.dag_callbacks]


def _arm_template(dispatcher: Task) -> dict[str, Any]:
    (fanout,) = (cb for cb in _dumped(dispatcher) if cb["type"] == "dynamic_fanout")
    return fanout


@pytest.mark.asyncio
async def test_an_arm_instance_stores_its_template_under_new_ids(scoped_sm):
    """Each instance root's callbacks are the template's, and the routed choice takes a copy id."""

    @register_router(name="route_by_size", version=0)
    def route_by_size(results):
        return "fast" if results["small"] else "slow"

    sm = scoped_sm
    processor = TaskProcessor(sm)
    diagram = ROUTER_IN_ARM + '    X -.->|ops| N["notify"]\n'
    dag_run_id, (root,) = await sm.submit_dag(*parse_mermaid_dag(diagram), name="t")
    template = _arm_template(root)["arm_root"]
    await _complete(processor, root, {"items": [{"i": 0}, {"i": 1}]})

    classified = sorted((await _by_name(sm, dag_run_id))["classify"], key=lambda t: t.parameters["i"])
    for instance in classified:
        assert _callbacks_shape(_dumped(instance)) == _callbacks_shape(template["dag_callbacks"])
        assert not _ids(_dumped(instance)) & _ids(template), "an instance reuses a template id"

    await _complete(processor, classified[0], {"small": True})
    fast = await _one(sm, dag_run_id, "fast")
    assert str(fast.id) in _ids(_dumped(classified[0]))
    assert fast.scope_id == classified[0].scope_id


@pytest.mark.asyncio
async def test_a_nested_instance_stores_its_inner_template_and_collector(scoped_sm):
    """An inner instance copies the outer instance's inner arm, and the inner collector runs under the outer copy's id."""
    sm = scoped_sm
    processor = TaskProcessor(sm)
    dag_run_id, (root,) = await sm.submit_dag(*parse_mermaid_dag(NESTED_FANOUT), name="t")
    await _complete(processor, root, {"items": [{"i": 0}]})

    fan_again = await _one(sm, dag_run_id, "fan_again")
    outer_copy = _arm_template(fan_again)
    inner_template = _arm_template(root)["arm_root"]
    assert _callbacks_shape(_dumped(fan_again)) == _callbacks_shape(inner_template["dag_callbacks"])

    await _complete(processor, fan_again, {"items": [{"j": 0}, {"j": 1}]})
    for leaf in (await _by_name(sm, dag_run_id))["leaf"]:
        assert leaf.parent_ids == [fan_again.id]
        assert leaf.scope_id != fan_again.scope_id
        assert _spec_shape({**outer_copy["arm_root"], "parameters": {}}, with_params=False) == _spec_shape(
            {"name": leaf.name, "version": leaf.version, "queue": leaf.queue, "dag_callbacks": _dumped(leaf)},
            with_params=False,
        )
        await _complete(processor, leaf)

    inner = await _one(sm, dag_run_id, "inner_collect")
    assert str(inner.id) == outer_copy["collector"]["id"]
    assert inner.scope_id == fan_again.scope_id
