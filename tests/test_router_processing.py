"""
Runtime tests for router nodes.

``TaskProcessor._handle_router`` drives simple-mode selection; the per-item
variant runs inside ``_handle_declarative_fanout``. Fan-in sizing and dispatch
are involved on both paths, so the converging-branch and per-item cases are
exercised against a real backend (``state_manager_real_ta`` -- RedisTaskState /
RedisTaskSubmit over FakeRedis, real Lua scripts) rather than only a stub.
"""

from __future__ import annotations

import pytest
from ulid import ULID

from jobbers import db
from jobbers.constants import RERUN_ROUTER_TASK
from jobbers.context import _current_task
from jobbers.models.dag import (
    DAGNode,
    DynamicFanOutCallback,
    FanInCallback,
    RouterCallback,
    SimpleCallback,
)
from jobbers.models.router import RouterMode, RouteTo
from jobbers.models.task import Task, TaskStatus
from jobbers.registry import register_router, register_task, reset_registry
from jobbers.system_tasks import rerun_router
from jobbers.task_processor import RouterError, TaskProcessor, _spec_to_dag_node
from jobbers.utils.mermaid_dag import MermaidParseError, parse_mermaid_dag

SIMPLE_ROUTER = """
flowchart TD
    A["measure_payload"]
    R{"route_by_size(threshold=100)"}
    B["fast_path"]
    C["slow_path"]

    A --> R
    R --> B
    R -->|heavy| C
"""

TIERED_ROUTER = """
flowchart TD
    A["classify_order"]
    R{"route_by_tier"}
    P["fulfil_order"]
    S["fulfil_order"]

    A --> R
    R -->|priority| P
    R -->|standard| S
"""

CONVERGING = """
flowchart TD
    A["measure_payload"]
    R{"route_by_size"}
    B["fast_path"]
    C["slow_path"]
    D["report"]

    A --> R
    R --> B
    R --> C
    B --> D
    C --> D
"""

PER_ITEM = """
flowchart TD
    A["fetch_records"]
    R{"route_by_region"}
    US["process_record"]
    EU["process_record"]
    C["aggregate"]

    A ==> R
    R -->|us| US
    R -->|eu| EU
    US --o C
    EU --o C
"""


@pytest.fixture(autouse=True)
def _clean_registry():
    reset_registry()
    yield
    reset_registry()


def _register_tasks(*names: str) -> None:
    for name in names:

        @register_task(name=name, version=0)
        async def _task(**kwargs):  # pragma: no cover - never executed here
            return {}


def _root_task(diagram: str, *, dag_run_id: ULID | None = None, results: dict | None = None) -> Task:
    """Parse *diagram* and return its root as a COMPLETED task ready for post_process."""
    root = parse_mermaid_dag(diagram)[0]
    task = root.to_task(dag_run_id=dag_run_id or ULID(), dag_run_name="test-run")
    task.results = results or {}
    task.status = TaskStatus.COMPLETED
    return task


async def _submitted_root(
    sm, diagram: str, *, dag_run_id: ULID | None = None, results: dict | None = None
) -> Task:
    """
    Like ``_root_task``, but submitted first, the way every root is in production.

    Submitting is what registers the run, with its tracking version. Anything that
    dispatches a fan-out needs that: arm-scope operations check the run's version first.
    """
    task = _root_task(diagram, dag_run_id=dag_run_id, results=results)
    await sm.submit_tasks_batch([task])
    task.status = TaskStatus.COMPLETED
    return task


async def _run_tasks_by_name(sm, dag_run_id: ULID) -> dict[str, list[Task]]:
    """Group every task registered to *dag_run_id* by task name."""
    detail = await sm.task_state.get_dag_run(dag_run_id)
    assert detail is not None
    grouped: dict[str, list[Task]] = {}
    for tid in detail.task_ids:
        task = await sm.task_state.get_task(tid)
        if task is not None:
            grouped.setdefault(task.name, []).append(task)
    return grouped


async def _collector_of(sm, dispatcher: Task) -> Task:
    """
    Fetch the collector of *dispatcher*'s fan-out.

    The collector keeps its spec id (it is also the fan-out's id), and is pre-saved at
    dispatch rather than submitted, so it is absent from the run's task index until
    every arm instance has finished.
    """
    (cb,) = [c for c in dispatcher.dag_callbacks if isinstance(c, DynamicFanOutCallback)]
    collector = await sm.task_state.get_task(cb.collector.id)
    assert collector is not None
    return collector


async def _complete(processor: TaskProcessor, task: Task, results: dict | None = None) -> None:
    """Complete *task* the way the worker does: post-process, then close it out of its run."""
    task.status = TaskStatus.COMPLETED
    task.results = results or {}
    await processor.post_process(task)
    await processor.state_manager.finalize_dag_run_task(task)


@pytest.fixture(autouse=True)
def _running_as_rerun_task():
    """
    ``rerun_router`` reads its own task id (``get_current_task``) to register what it submits.

    These tests call it directly rather than through a worker, so give it a task to be.
    """
    token = _current_task.set(Task(id=ULID(), name=RERUN_ROUTER_TASK))
    yield
    _current_task.reset(token)


# ── simple-mode selection ─────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_router_submits_the_selected_candidate(state_manager_real_ta):
    _register_tasks("measure_payload", "fast_path", "slow_path")

    @register_router(name="route_by_size", version=0)
    def route_by_size(results, *, threshold):
        return "fast_path" if results["bytes"] < threshold else "slow_path"

    task = _root_task(SIMPLE_ROUTER, results={"bytes": 10})
    await TaskProcessor(state_manager_real_ta).post_process(task)

    cb = next(c for c in task.dag_callbacks if isinstance(c, RouterCallback))
    chosen = next(c for c in cb.router.candidates if c.name == "fast_path")
    unchosen = next(c for c in cb.router.candidates if c.name == "slow_path")

    submitted = await state_manager_real_ta.task_state.get_task(chosen.id)
    assert submitted is not None
    assert submitted.name == "fast_path"
    assert submitted.status == TaskStatus.SUBMITTED
    assert submitted.parent_ids == [task.id]
    # The branch that was not selected is never created.
    assert await state_manager_real_ta.task_state.get_task(unchosen.id) is None


@pytest.mark.asyncio
async def test_router_selects_by_queue_when_candidates_share_a_task_name(state_manager_real_ta):
    _register_tasks("classify_order", "fulfil_order")

    @register_router(name="route_by_tier", version=0)
    def route_by_tier(results):
        return RouteTo("fulfil_order", queue="priority" if results["vip"] else "standard")

    task = _root_task(TIERED_ROUTER, results={"vip": True})
    await TaskProcessor(state_manager_real_ta).post_process(task)

    cb = next(c for c in task.dag_callbacks if isinstance(c, RouterCallback))
    priority = next(c for c in cb.router.candidates if c.queue == "priority")
    standard = next(c for c in cb.router.candidates if c.queue == "standard")

    submitted = await state_manager_real_ta.task_state.get_task(priority.id)
    assert submitted is not None
    assert submitted.queue == "priority"
    # With no routing rule, the identity default puts it on the same-named queue.
    assert submitted.queue == "priority"
    assert await state_manager_real_ta.task_state.get_task(standard.id) is None


@pytest.mark.asyncio
async def test_router_returning_none_submits_nothing(state_manager_real_ta):
    _register_tasks("measure_payload", "fast_path", "slow_path")

    @register_router(name="route_by_size", version=0)
    def route_by_size(results, *, threshold):
        return None

    task = _root_task(SIMPLE_ROUTER, results={"bytes": 10})
    await TaskProcessor(state_manager_real_ta).post_process(task)

    cb = next(c for c in task.dag_callbacks if isinstance(c, RouterCallback))
    for candidate in cb.router.candidates:
        assert await state_manager_real_ta.task_state.get_task(candidate.id) is None


@pytest.mark.asyncio
async def test_router_receives_node_parameters(state_manager_real_ta):
    _register_tasks("measure_payload", "fast_path", "slow_path")
    seen: dict = {}

    @register_router(name="route_by_size", version=0)
    def route_by_size(results, *, threshold):
        seen["threshold"] = threshold
        seen["results"] = results
        return "fast_path"

    task = _root_task(SIMPLE_ROUTER, results={"bytes": 7})
    await TaskProcessor(state_manager_real_ta).post_process(task)

    assert seen == {"threshold": 100, "results": {"bytes": 7}}


# ── failure modes ─────────────────────────────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("router_body", "match", "reason"),
    [
        pytest.param(lambda results, threshold: 1 / 0, "raised", "raised", id="router-raises"),
        pytest.param(
            lambda results, threshold: "no_such_task",
            "matches none",
            "no_candidate",
            id="unknown-name",
        ),
        pytest.param(
            lambda results, threshold: 42,
            "expected a task name",
            "invalid_return",
            id="bad-return-type",
        ),
    ],
)
async def test_router_failures_produce_a_placeholder(state_manager_real_ta, router_body, match, reason):
    """
    Every router failure mode lands as a FAILED placeholder carrying the router's own id.

    The exception does not escape: a router failure is the router's business, not the
    parent's, so ``_handle_router`` contains it.
    """
    _register_tasks("measure_payload", "fast_path", "slow_path")
    register_router(name="route_by_size", version=0)(
        lambda results, *, threshold: router_body(results, threshold)
    )

    task = _root_task(SIMPLE_ROUTER, results={"bytes": 10})
    cb = next(c for c in task.dag_callbacks if isinstance(c, RouterCallback))
    await TaskProcessor(state_manager_real_ta)._handle_router(task, cb)

    placeholder = await state_manager_real_ta.task_state.get_task(cb.router.id)
    assert placeholder is not None, "the router node's id must now hold a placeholder task"
    assert placeholder.name == RERUN_ROUTER_TASK
    assert placeholder.status == TaskStatus.FAILED
    assert any(match in e for e in placeholder.errors)
    assert placeholder.parameters["reason"] == reason
    assert placeholder.queue == task.queue, "the placeholder runs where the parent ran"
    # No candidate was submitted — the branch is held, not guessed at.
    for candidate in cb.router.candidates:
        assert await state_manager_real_ta.task_state.get_task(candidate.id) is None


@pytest.mark.asyncio
async def test_unregistered_router_placeholder_is_marked_retryable(state_manager_real_ta):
    """An unregistered router is the one transient failure: a mid-deploy worker may have it."""
    _register_tasks("measure_payload", "fast_path", "slow_path")
    task = _root_task(SIMPLE_ROUTER, results={"bytes": 10})
    cb = next(c for c in task.dag_callbacks if isinstance(c, RouterCallback))
    await TaskProcessor(state_manager_real_ta)._handle_router(task, cb)

    placeholder = await state_manager_real_ta.task_state.get_task(cb.router.id)
    assert placeholder is not None
    assert placeholder.parameters["reason"] == "unregistered"
    assert placeholder.parameters["retryable"] is True


@pytest.mark.asyncio
async def test_ambiguous_bare_name_selection_names_the_queues(state_manager_real_ta):
    """A bare task name is ambiguous when candidates differ only by queue."""
    _register_tasks("classify_order", "fulfil_order")

    @register_router(name="route_by_tier", version=0)
    def route_by_tier(results):
        return "fulfil_order"

    task = _root_task(TIERED_ROUTER, results={})
    cb = next(c for c in task.dag_callbacks if isinstance(c, RouterCallback))
    await TaskProcessor(state_manager_real_ta)._handle_router(task, cb)

    placeholder = await state_manager_real_ta.task_state.get_task(cb.router.id)
    assert placeholder is not None
    assert any("ambiguous across queues" in e for e in placeholder.errors)


@pytest.mark.asyncio
async def test_router_failure_leaves_the_parent_completed(state_manager_real_ta):
    """The parent did its own work correctly, so its status and errors are untouched."""
    _register_tasks("measure_payload", "fast_path", "slow_path")

    @register_router(name="route_by_size", version=0)
    def route_by_size(results, *, threshold):
        raise RuntimeError("boom")

    task = _root_task(SIMPLE_ROUTER, results={"bytes": 10})
    task.set_status(TaskStatus.COMPLETED)
    await TaskProcessor(state_manager_real_ta).post_process(task)

    assert task.status == TaskStatus.COMPLETED
    assert task.errors == [], "the failure belongs to the router's placeholder, not the parent"
    cb = next(c for c in task.dag_callbacks if isinstance(c, RouterCallback))
    placeholder = await state_manager_real_ta.task_state.get_task(cb.router.id)
    assert placeholder is not None
    assert any("boom" in e for e in placeholder.errors)


@pytest.mark.asyncio
async def test_router_failure_does_not_drop_the_parents_other_callbacks(state_manager_real_ta):
    """
    A broken router must not take the parent's unrelated continuations down with it.

    Real-backend test: the regression is that the RouterError escaped post_process before
    the has_callbacks() block ran, so the sibling was silently never submitted.
    """
    _register_tasks("measure_payload", "fast_path", "slow_path", "unrelated")

    @register_router(name="route_by_size", version=0)
    def route_by_size(results, *, threshold):
        raise RuntimeError("boom")

    task = _root_task(SIMPLE_ROUTER, results={"bytes": 10})
    sibling = DAGNode("unrelated").to_spec()
    task.dag_callbacks = list(task.dag_callbacks) + [SimpleCallback(task=sibling)]

    await TaskProcessor(state_manager_real_ta).post_process(task)

    submitted = await state_manager_real_ta.task_state.get_task(sibling.id)
    assert submitted is not None, "the parent's unrelated callback must still fire"
    assert submitted.name == "unrelated"


# ── converging branches ───────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_converging_branches_submit_the_collector_exactly_once(state_manager_real_ta):
    """
    Only one branch runs, so `report` must fire on that branch alone.

    Real-backend test: a fan-in set would leave `report` waiting on a branch that
    never executes, and only real fan-in semantics can demonstrate it does not.
    """
    _register_tasks("measure_payload", "fast_path", "slow_path", "report")

    @register_router(name="route_by_size", version=0)
    def route_by_size(results):
        return "fast_path"

    dag_run_id = ULID()
    task = _root_task(CONVERGING, dag_run_id=dag_run_id, results={})
    processor = TaskProcessor(state_manager_real_ta)
    await processor.post_process(task)

    cb = next(c for c in task.dag_callbacks if isinstance(c, RouterCallback))
    fast = next(c for c in cb.router.candidates if c.name == "fast_path")
    report_spec = fast.dag_callbacks[0].task

    # Now complete the chosen branch; `report` should be submitted immediately,
    # with no fan-in set holding it back.
    branch_task = await state_manager_real_ta.task_state.get_task(fast.id)
    assert branch_task is not None
    branch_task.status = TaskStatus.COMPLETED
    await processor.post_process(branch_task)

    report = await state_manager_real_ta.task_state.get_task(report_spec.id)
    assert report is not None
    assert report.name == "report"
    assert report.status == TaskStatus.SUBMITTED
    assert report.parent_ids == [fast.id]


# ── per-item routing ──────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_per_item_routing_spreads_arms_across_queues(state_manager_real_ta):
    """
    Each item routes independently, so one fan-out can span several queues.

    Real-backend test: the collector's fan-in set is sized at routing time from
    the arms actually spawned, which only real fan-in semantics can verify.
    """
    _register_tasks("fetch_records", "process_record", "aggregate")

    @register_router(name="route_by_region", version=0)
    def route_by_region(item):
        return RouteTo("process_record", queue=item["region"])

    dag_run_id = ULID()
    task = await _submitted_root(
        state_manager_real_ta,
        PER_ITEM,
        dag_run_id=dag_run_id,
        results={"items": [{"region": "us", "n": 1}, {"region": "eu", "n": 2}, {"region": "us", "n": 3}]},
    )
    processor = TaskProcessor(state_manager_real_ta)
    await processor.post_process(task)

    grouped = await _run_tasks_by_name(state_manager_real_ta, dag_run_id)
    arms = grouped["process_record"]
    assert len(arms) == 3
    assert sorted(a.queue for a in arms) == ["eu", "us", "us"]
    assert sorted(a.parameters["n"] for a in arms) == [1, 2, 3]

    collector = await _collector_of(state_manager_real_ta, task)
    assert collector.name == "aggregate"

    # Completing every arm submits the collector exactly once, on the last arm.
    submitted_collectors = 0
    for arm in arms:
        before = await state_manager_real_ta.task_state.get_task(collector.id)
        await _complete(processor, arm)
        after = await state_manager_real_ta.task_state.get_task(collector.id)
        if before.status != TaskStatus.SUBMITTED and after.status == TaskStatus.SUBMITTED:
            submitted_collectors += 1
    assert submitted_collectors == 1
    collector = await state_manager_real_ta.task_state.get_task(collector.id)
    assert sorted(str(i) for i in collector.parent_ids) == sorted(str(a.id) for a in arms)


@pytest.mark.asyncio
async def test_per_item_router_declining_an_item_drops_that_arm(state_manager_real_ta):
    _register_tasks("fetch_records", "process_record", "aggregate")

    @register_router(name="route_by_region", version=0)
    def route_by_region(item):
        return None if item["region"] == "skip" else RouteTo("process_record", queue=item["region"])

    dag_run_id = ULID()
    task = await _submitted_root(
        state_manager_real_ta,
        PER_ITEM,
        dag_run_id=dag_run_id,
        results={"items": [{"region": "us"}, {"region": "skip"}, {"region": "eu"}]},
    )
    processor = TaskProcessor(state_manager_real_ta)
    await processor.post_process(task)

    grouped = await _run_tasks_by_name(state_manager_real_ta, dag_run_id)
    arms = grouped["process_record"]
    assert len(arms) == 2
    assert sorted(a.queue for a in arms) == ["eu", "us"]

    # The declined item contributes no arm instance, so two arms finish the fan-out.
    for arm in arms:
        await _complete(processor, arm)
    collector = await state_manager_real_ta.task_state.get_task(
        (await _collector_of(state_manager_real_ta, task)).id
    )
    assert collector.status == TaskStatus.SUBMITTED
    assert len(collector.parent_ids) == 2


@pytest.mark.asyncio
async def test_per_item_router_gets_the_item_not_the_whole_result(state_manager_real_ta):
    _register_tasks("fetch_records", "process_record", "aggregate")
    seen: list[dict] = []

    @register_router(name="route_by_region", version=0)
    def route_by_region(item):
        seen.append(item)
        return RouteTo("process_record", queue=item["region"])

    task = await _submitted_root(
        state_manager_real_ta, PER_ITEM, results={"items": [{"region": "us"}, {"region": "eu"}]}
    )
    await TaskProcessor(state_manager_real_ta).post_process(task)

    assert seen == [{"region": "us"}, {"region": "eu"}]


# ── placeholder: fan-in handover, fallback, resume ────────────────────────────

FAN_IN_AROUND_ROUTER = """
flowchart TD
    A["measure_payload"]
    R{"route_by_size"}
    B["fast_path"]
    C["slow_path"]
    X["sibling"]
    Z["collect"]

    A --> R
    R --> B
    R --> C
    A --> Z
    X --> Z
"""

FALLBACK_ROUTER = """
flowchart TD
    A["measure_payload"]
    R{"route_by_size"}
    B["fast_path"]
    C["slow_path"]
    E["degraded_path"]

    A --> R
    R --> B
    R --> C
    R -.-> E
"""

FALLBACK_WITH_FAN_IN = """
flowchart TD
    A["measure_payload"]
    R{"route_by_size"}
    B["fast_path"]
    C["slow_path"]
    E["degraded_path"]
    X["sibling"]
    Z["collect"]

    A --> R
    R --> B
    R --> C
    R -.-> E
    A --> Z
    X --> Z
"""


def _boom_router(name: str = "route_by_size") -> None:
    @register_router(name=name, version=0)
    def router(results, **_kwargs):
        raise RuntimeError("boom")


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["routes", "declines", "halts", "falls_back"])
async def test_a_routers_outcome_never_changes_what_its_parents_join_waits_on(state_manager_real_ta, outcome):
    """
    `A --> R; A --> Z; X --> Z`: Z waits on A and X, whatever R does.

    A discharges its own join obligation when it completes, like any task. The router's
    choice, placeholder or degraded node is separate work in A's scope and takes nothing
    over. Before scopes, a failing router moved A's obligation onto the placeholder or the
    degraded node, so what Z waited on depended on whether the router failed (code review
    finding 6).
    """
    _register_tasks("measure_payload", "fast_path", "slow_path", "degraded_path", "sibling", "collect")
    if outcome in ("halts", "falls_back"):
        _boom_router()
    else:

        @register_router(name="route_by_size", version=0)
        def route_by_size(results, **_kwargs):
            return "fast_path" if outcome == "routes" else None

    task = _root_task(FALLBACK_WITH_FAN_IN if outcome == "falls_back" else FAN_IN_AROUND_ROUTER, results={})
    fan_in_cb = next(c for c in task.dag_callbacks if isinstance(c, FanInCallback))
    sibling = ULID()
    await state_manager_real_ta.init_fan_in(task.dag_run_id, fan_in_cb.fan_in_key, {task.id, sibling})

    await TaskProcessor(state_manager_real_ta).post_process(task)

    ta = state_manager_real_ta.task_state
    assert await ta.fan_in_complete(task.dag_run_id, fan_in_cb.fan_in_key, task.id) == -1, (
        "A already closed it"
    )
    assert await ta.fan_in_complete(task.dag_run_id, fan_in_cb.fan_in_key, sibling) == 0


@pytest.mark.asyncio
async def test_fallback_submits_the_degraded_path_and_completes_the_placeholder(
    state_manager_real_ta,
):
    """A declared dotted edge means continue degraded rather than halt."""
    _register_tasks("measure_payload", "fast_path", "slow_path", "degraded_path")
    _boom_router()

    task = _root_task(FALLBACK_ROUTER, results={})
    cb = next(c for c in task.dag_callbacks if isinstance(c, RouterCallback))
    assert cb.degraded_callback is not None

    await TaskProcessor(state_manager_real_ta).post_process(task)

    fallback = await state_manager_real_ta.task_state.get_task(cb.degraded_callback.id)
    assert fallback is not None, "the degraded path must be submitted"
    assert fallback.name == "degraded_path"

    placeholder = await state_manager_real_ta.task_state.get_task(cb.router.id)
    assert placeholder is not None
    # COMPLETED, not FAILED: every non-COMPLETED terminal status is in stuck_statuses()
    # and would claim the run needs operator intervention when it does not.
    assert placeholder.status == TaskStatus.COMPLETED
    assert any("boom" in e for e in placeholder.errors)


@pytest.mark.asyncio
async def test_resuming_the_placeholder_routes_with_the_fixed_router(state_manager_real_ta, monkeypatch):
    """
    The point of the placeholder: deploy a fix, resume, and the routing happens.

    The parent is never re-run and the candidate keeps its pre-assigned id, so the live
    diagram still lines up with what was submitted.
    """
    _register_tasks("measure_payload", "fast_path", "slow_path")
    calls: list[str] = []

    @register_router(name="route_by_size", version=0)
    def broken(results, **_kwargs):
        calls.append("broken")
        raise RuntimeError("boom")

    task = _root_task(SIMPLE_ROUTER, results={"bytes": 10})
    await state_manager_real_ta.task_state.save_task(task)
    cb = next(c for c in task.dag_callbacks if isinstance(c, RouterCallback))
    await TaskProcessor(state_manager_real_ta)._handle_router(task, cb)
    placeholder = await state_manager_real_ta.task_state.get_task(cb.router.id)
    assert placeholder is not None
    assert placeholder.status == TaskStatus.FAILED

    # "Deploy the fix", then run what a resume would run.
    reset_registry()
    _register_tasks("measure_payload", "fast_path", "slow_path")

    @register_router(name="route_by_size", version=0)
    def fixed(results, **_kwargs):
        calls.append("fixed")
        return "fast_path"

    monkeypatch.setattr(db, "get_state_manager", lambda: state_manager_real_ta)
    result = await rerun_router(**placeholder.parameters)

    chosen = next(c for c in cb.router.candidates if c.name == "fast_path")
    assert result["routed"] == str(chosen.id)
    submitted = await state_manager_real_ta.task_state.get_task(chosen.id)
    assert submitted is not None, "the candidate keeps its pre-assigned id"
    assert submitted.name == "fast_path"
    assert calls == ["broken", "fixed"], "the parent task itself was never re-run"


@pytest.mark.asyncio
async def test_placeholder_joins_the_dag_run_so_it_is_resumable(state_manager_real_ta):
    """
    The placeholder must be in the run task index, or can_resume_dag_run cannot see it.

    Real-backend test: run membership comes from the enqueue path, which a task created
    directly in a terminal status never takes.
    """
    _register_tasks("measure_payload", "fast_path", "slow_path")
    _boom_router()

    task = _root_task(SIMPLE_ROUTER, results={})
    await state_manager_real_ta.submit_tasks_batch([task])
    task.set_status(TaskStatus.COMPLETED)
    await TaskProcessor(state_manager_real_ta).post_process(task)

    cb = next(c for c in task.dag_callbacks if isinstance(c, RouterCallback))
    detail = await state_manager_real_ta.task_state.get_dag_run(task.dag_run_id)
    assert detail is not None
    assert cb.router.id in detail.task_ids, "a run that cannot see the placeholder cannot resume it"

    precheck = await state_manager_real_ta.can_resume_dag_run(task.dag_run_id)
    assert precheck.resumable, precheck.reason
    assert cb.router.id in precheck.stuck_task_ids


@pytest.mark.asyncio
async def test_rerun_router_declining_submits_nothing(state_manager_real_ta, monkeypatch):
    """A fixed router may legitimately decide the right answer is to route nowhere."""
    _register_tasks("measure_payload", "fast_path", "slow_path")
    _boom_router()

    task = _root_task(SIMPLE_ROUTER, results={"bytes": 10})
    await state_manager_real_ta.task_state.save_task(task)
    cb = next(c for c in task.dag_callbacks if isinstance(c, RouterCallback))
    await TaskProcessor(state_manager_real_ta)._handle_router(task, cb)
    placeholder = await state_manager_real_ta.task_state.get_task(cb.router.id)
    assert placeholder is not None

    reset_registry()
    _register_tasks("measure_payload", "fast_path", "slow_path")

    @register_router(name="route_by_size", version=0)
    def declines(results, **_kwargs):
        return None

    monkeypatch.setattr(db, "get_state_manager", lambda: state_manager_real_ta)
    assert await rerun_router(**placeholder.parameters) == {"routed": None}
    for candidate in cb.router.candidates:
        assert await state_manager_real_ta.task_state.get_task(candidate.id) is None


@pytest.mark.asyncio
async def test_rerun_router_fails_clearly_when_the_parent_has_aged_out(state_manager_real_ta, monkeypatch):
    """
    Resuming after the parent blob is swept cannot work, and says so.

    The router needs the parent results to route on, and the Cleaner prunes terminal tasks
    on ``completed_task_age``. No router fix recovers this; the run has to be re-submitted.
    """
    _register_tasks("measure_payload", "fast_path", "slow_path")
    _boom_router()

    task = _root_task(SIMPLE_ROUTER, results={"bytes": 10})
    cb = next(c for c in task.dag_callbacks if isinstance(c, RouterCallback))
    await TaskProcessor(state_manager_real_ta)._handle_router(task, cb)
    placeholder = await state_manager_real_ta.task_state.get_task(cb.router.id)
    assert placeholder is not None

    # The parent was never saved here, which is what an aged-out blob looks like.
    monkeypatch.setattr(db, "get_state_manager", lambda: state_manager_real_ta)
    with pytest.raises(RouterError, match="no longer exists"):
        await rerun_router(**placeholder.parameters)


# ── per-item router failure (all-or-nothing + placeholder) ────────────────────


def _boom_region_router() -> None:
    @register_router(name="route_by_region", version=0)
    def router(item, **_kwargs):
        if item.get("region") == "bad":
            raise RuntimeError("no such region")
        return RouteTo("process_record", queue=item["region"])


@pytest.mark.asyncio
async def test_per_item_router_failure_abandons_the_whole_fanout(state_manager_real_ta):
    """
    One unroutable item abandons every arm, not just its own.

    All-or-nothing is the point: a half-submitted fan-out would leave the collector's
    fan-in set sized for arms that exist alongside arms that never will.

    Real-backend test: proving nothing was submitted means reading the run's actual task
    index and the collector's actual fan-in state, neither of which a stub models.
    """
    _register_tasks("fetch_records", "process_record", "aggregate")
    _boom_region_router()

    dag_run_id = ULID()
    task = _root_task(
        PER_ITEM,
        dag_run_id=dag_run_id,
        # The first item routes fine; the second does not. Both must be abandoned.
        results={"items": [{"region": "us", "n": 1}, {"region": "bad", "n": 2}]},
    )
    await state_manager_real_ta.submit_tasks_batch([task])
    task.set_status(TaskStatus.COMPLETED)
    await TaskProcessor(state_manager_real_ta).post_process(task)

    grouped = await _run_tasks_by_name(state_manager_real_ta, dag_run_id)
    assert "process_record" not in grouped, "no arm may survive a failed routing"
    assert "aggregate" not in grouped, "the collector must not be submitted either"


@pytest.mark.asyncio
async def test_per_item_router_failure_leaves_a_resumable_placeholder(state_manager_real_ta):
    """
    The abandoned fan-out leaves a FAILED placeholder carrying the router node's own id.

    Real-backend test: run membership comes from the enqueue path, which a task written
    directly in a terminal status never takes -- record_terminal_task has to register it
    explicitly or can_resume_dag_run cannot see it.
    """
    _register_tasks("fetch_records", "process_record", "aggregate")
    _boom_region_router()

    task = _root_task(PER_ITEM, results={"items": [{"region": "bad"}]})
    await state_manager_real_ta.submit_tasks_batch([task])
    task.set_status(TaskStatus.COMPLETED)
    await TaskProcessor(state_manager_real_ta).post_process(task)

    cb = next(c for c in task.dag_callbacks if isinstance(c, DynamicFanOutCallback))
    assert cb.arm_router is not None
    placeholder = await state_manager_real_ta.task_state.get_task(cb.arm_router.id)
    assert placeholder is not None, "the failure must leave a task record"
    assert placeholder.name == RERUN_ROUTER_TASK
    # Always FAILED: a per-item router has no degraded shape, so there is nothing that
    # could make this COMPLETED the way a simple-mode fallback does.
    assert placeholder.status == TaskStatus.FAILED
    assert placeholder.parameters["mode"] == RouterMode.PER_ITEM
    assert placeholder.parameters["fanout_callback"]["items_key"] == "items"
    assert any("no such region" in e for e in placeholder.errors)

    detail = await state_manager_real_ta.task_state.get_dag_run(task.dag_run_id)
    assert detail is not None
    assert cb.arm_router.id in detail.task_ids
    precheck = await state_manager_real_ta.can_resume_dag_run(task.dag_run_id)
    assert precheck.resumable, precheck.reason
    assert cb.arm_router.id in precheck.stuck_task_ids


@pytest.mark.asyncio
async def test_resuming_a_per_item_placeholder_redrives_the_whole_fanout(state_manager_real_ta, monkeypatch):
    """
    A resume re-drives the entire fan-out, which is sound precisely because nothing ran.

    Arm ids are freshly minted on the re-run; the collector keeps its spec id, which the
    abandoned attempt never used, because it submitted nothing.
    """
    _register_tasks("fetch_records", "process_record", "aggregate")
    _boom_region_router()

    dag_run_id = ULID()
    task = _root_task(
        PER_ITEM,
        dag_run_id=dag_run_id,
        results={"items": [{"region": "us", "n": 1}, {"region": "bad", "n": 2}]},
    )
    await state_manager_real_ta.submit_tasks_batch([task])
    task.set_status(TaskStatus.COMPLETED)
    await state_manager_real_ta.task_state.save_task(task)
    await TaskProcessor(state_manager_real_ta).post_process(task)

    cb = next(c for c in task.dag_callbacks if isinstance(c, DynamicFanOutCallback))
    assert cb.arm_router is not None
    placeholder = await state_manager_real_ta.task_state.get_task(cb.arm_router.id)
    assert placeholder is not None

    # "Deploy the fix": every region now routes.
    reset_registry()
    _register_tasks("fetch_records", "process_record", "aggregate")

    @register_router(name="route_by_region", version=0)
    def fixed(item, **_kwargs):
        return RouteTo("process_record", queue="us" if item["region"] == "bad" else item["region"])

    monkeypatch.setattr(db, "get_state_manager", lambda: state_manager_real_ta)
    result = await rerun_router(**placeholder.parameters)
    # `routed` is a task id in simple mode and there is no single task here, so the
    # per-item path reports the mode and leaves `routed` None rather than overloading it.
    assert result["routed"] is None
    assert result["mode"] == RouterMode.PER_ITEM

    grouped = await _run_tasks_by_name(state_manager_real_ta, dag_run_id)
    arms = grouped["process_record"]
    assert len(arms) == 2, "both items must be routed on the re-run"
    assert sorted(a.parameters["n"] for a in arms) == [1, 2]
    processor = TaskProcessor(state_manager_real_ta)
    for arm in arms:
        await _complete(processor, arm)
    collector = await state_manager_real_ta.task_state.get_task(
        (await _collector_of(state_manager_real_ta, task)).id
    )
    assert collector.name == "aggregate"
    assert collector.status == TaskStatus.SUBMITTED
    assert sorted(str(i) for i in collector.parent_ids) == sorted(str(a.id) for a in arms)


@pytest.mark.asyncio
async def test_per_item_router_failure_does_not_escape_post_process(state_manager_real_ta):
    """
    A per-item RouterError must not propagate: it would drop the parent's other callbacks.

    Before the placeholder existed this raised straight out of post_process, leaving the
    parent COMPLETED, the run marked complete, and no stuck task to resume.
    """
    _register_tasks("fetch_records", "process_record", "aggregate", "sibling", "collect")
    _boom_region_router()

    task = _root_task(PER_ITEM, results={"items": [{"region": "bad"}]})
    await TaskProcessor(state_manager_real_ta).post_process(task)  # must not raise


# ── parent error edge vs router degraded edge ─────────────────────────────────

PARENT_ERROR_AND_ROUTER = """
flowchart TD
    A["measure_payload"]
    R{"route_by_size"}
    B["fast_path"]
    C["slow_path"]
    E["notify_parent_failed"]
    D["degraded_path"]

    A --> R
    R --> B
    R --> C
    A -.-> E
    R -.-> D
"""

PARENT_ERROR_ONLY = """
flowchart TD
    A["measure_payload"]
    R{"route_by_size"}
    B["fast_path"]
    C["slow_path"]
    E["notify_parent_failed"]

    A --> R
    R --> B
    R --> C
    A -.-> E
"""


def test_parent_and_router_error_edges_are_kept_apart() -> None:
    """One diagram can declare both; they are different obligations."""
    _register_tasks("measure_payload", "fast_path", "slow_path", "notify_parent_failed", "degraded_path")
    root = parse_mermaid_dag(PARENT_ERROR_AND_ROUTER)[0]
    cb = next(c for c in root.to_spec().dag_callbacks if isinstance(c, RouterCallback))

    assert cb.error_callback is not None
    assert cb.error_callback.name == "notify_parent_failed"
    assert cb.degraded_callback is not None
    assert cb.degraded_callback.name == "degraded_path"


@pytest.mark.asyncio
async def test_parent_failure_runs_the_parents_error_node_not_the_degraded_one(state_manager_real_ta):
    """
    `A -.-> E` fires when A fails, even though A's only success edge goes to a router.

    Previously the router callback consumed the `error_callback` slot for its own degraded
    path, so A's edge was dropped at parse time and E was unreachable -- while the router's
    node was submitted on a *parent* failure, without the fan-in delegation or degraded
    accounting the real fallback path performs.
    """
    _register_tasks("measure_payload", "fast_path", "slow_path", "notify_parent_failed", "degraded_path")
    _boom_router()

    task = _root_task(PARENT_ERROR_AND_ROUTER, results={})
    task.set_status(TaskStatus.FAILED)
    cb = next(c for c in task.dag_callbacks if isinstance(c, RouterCallback))

    await TaskProcessor(state_manager_real_ta).post_process_error(task)

    assert cb.error_callback is not None
    submitted = await state_manager_real_ta.task_state.get_task(cb.error_callback.id)
    assert submitted is not None, "the parent's own error node must run"
    assert submitted.name == "notify_parent_failed"
    assert submitted.parent_ids == [task.id]

    assert cb.degraded_callback is not None
    assert await state_manager_real_ta.task_state.get_task(cb.degraded_callback.id) is None, (
        "the routing never ran, so its degraded path must not be submitted"
    )
    # No placeholder either: nothing routed, so there is no router node to stand in for.
    assert await state_manager_real_ta.task_state.get_task(cb.router.id) is None


@pytest.mark.asyncio
async def test_router_failure_does_not_run_the_parents_error_node(state_manager_real_ta):
    """The mirror case: the parent completed, so its error node stays unsubmitted."""
    _register_tasks("measure_payload", "fast_path", "slow_path", "notify_parent_failed")
    _boom_router()

    task = _root_task(PARENT_ERROR_ONLY, results={})
    cb = next(c for c in task.dag_callbacks if isinstance(c, RouterCallback))
    await TaskProcessor(state_manager_real_ta).post_process(task)

    assert cb.error_callback is not None
    assert await state_manager_real_ta.task_state.get_task(cb.error_callback.id) is None
    # With no `R -.->` the routing halts, so the placeholder is FAILED and resumable.
    placeholder = await state_manager_real_ta.task_state.get_task(cb.router.id)
    assert placeholder is not None
    assert placeholder.status == TaskStatus.FAILED


@pytest.mark.asyncio
async def test_one_error_edge_shared_by_several_callbacks_submits_one_task(state_manager_real_ta):
    """
    A single `-.->` is attached to every callback the node has; it must still fire once.

    The error spec's ULID is pre-assigned, so submitting it per callback would enqueue one
    task id twice and run the handler twice.
    """
    _register_tasks(
        "measure_payload", "fast_path", "slow_path", "notify_parent_failed", "step_one", "step_two"
    )
    _boom_router()

    # Two plain successors *and* a router: the one `-.->` is attached to all three
    # callbacks, so the pre-dedupe code produced the error task once per callback.
    diagram = """
    flowchart TD
        A["measure_payload"]
        R{"route_by_size"}
        B["fast_path"]
        C["slow_path"]
        S1["step_one"]
        S2["step_two"]
        E["notify_parent_failed"]

        A --> R
        R --> B
        R --> C
        A --> S1
        A --> S2
        A -.-> E
    """
    task = _root_task(diagram, results={})
    task.set_status(TaskStatus.FAILED)

    assert len([c for c in task.dag_callbacks if c.error_callback is not None]) == 3, (
        "all three callbacks carry the same error spec"
    )
    errors = task.generate_error_callbacks()
    assert len(errors) == 1, "one declared edge, one task"
    assert errors[0].name == "notify_parent_failed"


def test_per_item_router_may_not_declare_a_degraded_edge() -> None:
    """A `==>` fan-out is all-or-nothing, so a per-item degraded node has no meaning."""
    diagram = """
    flowchart TD
        A["fetch_records"]
        R{"route_by_region"}
        US["process_record"]
        C["aggregate"]
        D["degraded_path"]

        A ==> R
        R -->|us| US
        US --o C
        R -.-> D
    """
    with pytest.raises(MermaidParseError, match="all-or-nothing"):
        parse_mermaid_dag(diagram)


# ── two routers on one parent ─────────────────────────────────────────────────

TWO_ROUTERS_ONE_FAN_IN = """
flowchart TD
    A["measure_payload"]
    R1{"route_by_size"}
    R2{"route_by_tier"}
    B["fast_path"]
    C["slow_path"]
    P["fulfil_order"]
    S["fulfil_order"]
    X["sibling"]
    Z["collect"]

    A --> R1
    R1 --> B
    R1 --> C
    A --> R2
    R2 -->|priority| P
    R2 -->|standard| S
    A --> Z
    X --> Z
"""


@pytest.mark.asyncio
async def test_two_failing_routers_each_leave_a_placeholder_and_the_join_is_discharged_once(
    state_manager_real_ta,
):
    """
    Two routers on one parent both fail: two placeholders, and the parent's join is A's alone.

    There is no obligation to hand over, so there is nothing for two successors to fight
    over -- the case that used to need "exactly one claimant" bookkeeping.
    """
    _register_tasks("measure_payload", "fast_path", "slow_path", "fulfil_order", "sibling", "collect")
    _boom_router("route_by_size")
    _boom_router("route_by_tier")

    task = _root_task(TWO_ROUTERS_ONE_FAN_IN, results={})
    fan_in_cb = next(c for c in task.dag_callbacks if isinstance(c, FanInCallback))
    router_cbs = [c for c in task.dag_callbacks if isinstance(c, RouterCallback)]
    assert len(router_cbs) == 2
    sibling = ULID()
    await state_manager_real_ta.init_fan_in(task.dag_run_id, fan_in_cb.fan_in_key, {task.id, sibling})

    await TaskProcessor(state_manager_real_ta).post_process(task)

    for cb in router_cbs:
        placeholder = await state_manager_real_ta.task_state.get_task(cb.router.id)
        assert placeholder is not None
        assert placeholder.status == TaskStatus.FAILED
        assert not [c for c in placeholder.dag_callbacks if isinstance(c, FanInCallback)]
    ta = state_manager_real_ta.task_state
    assert await ta.fan_in_complete(task.dag_run_id, fan_in_cb.fan_in_key, sibling) == 0


# ── a router after a fan-out's collector ──────────────────────────────────────

ROUTER_AFTER_COLLECTOR = """
flowchart TD
    A["fetch_records"]
    X["process_record"]
    C["aggregate"]
    R{"route_by_total"}
    D["publish"]

    A ==> X
    X --o C
    C --> R
    R --> D
"""


def test_rebuilding_a_collector_keeps_its_router() -> None:
    """
    `_spec_to_dag_node` rebuilds a fan-out's arm and collector from their specs.

    It reattached fan-out callbacks but not router callbacks, so a router on a
    collector parsed correctly and was then dropped when the fan-out ran.
    """
    root = parse_mermaid_dag(ROUTER_AFTER_COLLECTOR)[0].to_spec()
    fanout = next(c for c in root.dag_callbacks if isinstance(c, DynamicFanOutCallback))
    rebuilt = _spec_to_dag_node(fanout.collector).to_spec()
    routers = [c for c in rebuilt.dag_callbacks if isinstance(c, RouterCallback)]
    assert [r.router.router for r in routers] == ["route_by_total"]


@pytest.mark.asyncio
async def test_a_router_after_a_collector_routes_once_the_collector_completes(state_manager_real_ta):
    _register_tasks("fetch_records", "process_record", "aggregate", "publish")

    @register_router(name="route_by_total", version=0)
    def route_by_total(results):
        return "publish"

    dag_run_id = ULID()
    task = await _submitted_root(
        state_manager_real_ta,
        ROUTER_AFTER_COLLECTOR,
        dag_run_id=dag_run_id,
        results={"items": [{"n": 1}, {"n": 2}]},
    )
    processor = TaskProcessor(state_manager_real_ta)
    await processor.post_process(task)

    arms = (await _run_tasks_by_name(state_manager_real_ta, dag_run_id))["process_record"]
    collector = await _collector_of(state_manager_real_ta, task)
    assert any(isinstance(c, RouterCallback) for c in collector.dag_callbacks)

    for arm in arms:
        await _complete(processor, arm)
    collector = await state_manager_real_ta.task_state.get_task(collector.id)
    assert collector.status == TaskStatus.SUBMITTED

    collector.status = TaskStatus.COMPLETED
    collector.results = {"total": 3}
    await processor.post_process(collector)
    published = (await _run_tasks_by_name(state_manager_real_ta, dag_run_id)).get("publish", [])
    assert len(published) == 1
