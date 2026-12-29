"""
Post-processing spawns each thing once, whoever else is doing the same work; the heartbeat is a lease.

See ``.claude/plans/idempotent-spawn-and-heartbeat-lease.md``. A first attempt the Cleaner
marked a frozen continuation can still be running beside the resume's redo, so two
post-processings of one task can overlap. Run against real backends, because what is
under test is the atomicity of each write.
"""

from __future__ import annotations

import datetime as dt
from typing import TYPE_CHECKING, Any

import pytest
from ulid import ULID

from jobbers.models.dag import DAGNode, DynamicFanOut, RouterCallback, collect_fan_in_keys
from jobbers.models.task import Task, TaskStatus
from jobbers.registry import register_router, register_task, reset_registry
from jobbers.task_processor import TaskProcessor
from jobbers.utils.mermaid_dag import parse_mermaid_dag

if TYPE_CHECKING:
    from jobbers.state_manager import StateManager

ROOT = 'flowchart TD\n    A["first"]\n'
# The router picks B, whose branch joins C and D at J.
ROUTED = (
    "flowchart TD\n"
    '    A["first"] --> R{"pick"}\n'
    '    R --> B["second"]\n'
    '    B --> C["leaf"]\n'
    '    B --> D["leaf"]\n'
    '    C --> J["collect"]\n'
    "    D --> J\n"
)


@pytest.fixture(autouse=True)
def _registry():
    reset_registry()

    async def _noop(**kwargs: Any) -> dict[str, Any]:
        return {}

    for name in ("first", "second", "leaf", "collect"):
        register_task(name=name, version=0)(_noop)

    @register_router(name="pick", version=0)
    def pick(results: dict[str, Any]) -> str:
        return "second"

    yield
    reset_registry()


@pytest.fixture(params=["redis", "sql"])
def sm(request):
    return request.getfixturevalue(
        "state_manager_real_ta" if request.param == "redis" else "state_manager_sql"
    )


async def _get(sm: StateManager, task_id: ULID) -> Task:
    task = await sm.task_state.get_task(task_id)
    assert task is not None
    return task


async def _run_tasks(sm: StateManager, dag_run_id: ULID) -> list[Task]:
    detail = await sm.task_state.get_dag_run(dag_run_id)
    assert detail is not None
    return [t for t in await sm.task_state.get_tasks_bulk(detail.task_ids) if t is not None]


async def _pop(sm: StateManager) -> Task:
    task = await sm.task_submit.get_next_task(["default"], pop_timeout=1)
    assert task is not None
    return task


# ── 1. one idempotent spawn ─────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_two_post_processings_of_one_task_dispatch_its_fan_out_once(sm):
    """The second dispatch (a late first attempt beside a redo) writes nothing."""
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ROOT), name="t")
    parent = await _get(sm, a.id)
    fanout = DynamicFanOut(
        arms=[DAGNode("leaf", parameters={"i": i}) for i in range(2)], collector=DAGNode("collect")
    )

    await TaskProcessor(sm).post_process(parent, fanout)
    collector = await _get(sm, fanout.collector.id)
    assert collector.status == TaskStatus.UNSUBMITTED
    scopes = {t.id: t.scope_id for t in await _run_tasks(sm, dag_run_id) if t.name == "leaf"}

    await TaskProcessor(sm).post_process(parent, fanout)

    leaves = [t for t in await _run_tasks(sm, dag_run_id) if t.name == "leaf"]
    assert len(leaves) == 2
    # A returned fan-out keeps its arms' ids, so a second dispatch overwrote them with
    # new scopes, leaving the first dispatch's scopes with no members.
    assert {t.id: t.scope_id for t in leaves} == scopes
    assert leaves[0].scope_id is not None
    found = await sm.get_scope_fanout(dag_run_id, leaves[0].scope_id)
    assert found is not None
    assert found == (fanout.collector.id, 2)


@pytest.mark.asyncio
async def test_a_dispatched_fan_out_is_not_reset_under_a_running_collector(sm):
    """A late dispatch must not put a collector that already started back to UNSUBMITTED."""
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ROOT), name="t")
    parent = await _get(sm, a.id)
    fanout = DynamicFanOut(arms=[DAGNode("leaf")], collector=DAGNode("collect"))
    await TaskProcessor(sm).post_process(parent, fanout)
    await _pop(sm)  # the root's own queue entry
    await TaskProcessor(sm).process(await _pop(sm))  # the arm; its close submits the collector
    started = (await _pop(sm)).model_copy(deep=True)
    assert started.id == fanout.collector.id
    started.set_status(TaskStatus.STARTED)
    started.heartbeat_at = dt.datetime.now(dt.UTC)
    assert await sm.claim_task(started)

    await TaskProcessor(sm).post_process(parent, fanout)

    assert (await _get(sm, fanout.collector.id)).status == TaskStatus.STARTED


DECLARATIVE = 'flowchart TD\n    A["first"] ==> B["leaf"]\n    B --o C["collect"]\n'


@pytest.mark.asyncio
async def test_two_post_processings_of_a_declarative_fan_out_dispatch_it_once(sm):
    """
    A mermaid fan-out mints fresh arm ids on every dispatch, so create-only is no guard.

    The collector's record is: the second post-processing finds it and dispatches nothing,
    in the same transaction that would have written the arms.
    """
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(DECLARATIVE), name="t")
    parent = await _get(sm, a.id)
    parent.results = {"items": [{}, {}]}
    parent.set_status(TaskStatus.COMPLETED)

    await TaskProcessor(sm).post_process(parent.model_copy(deep=True))
    await TaskProcessor(sm).post_process(parent.model_copy(deep=True))

    assert [t.name for t in await _run_tasks(sm, dag_run_id)].count("leaf") == 2


@pytest.mark.asyncio
async def test_a_router_choice_does_not_reset_its_branchs_joins(state_manager_real_ta, monkeypatch):
    """
    A competing post-processing submits the choice, and its branch reports to the join, meanwhile.

    The other post-processing read the choice as absent just before. It must not then
    initialise the branch's join again, resetting the count under a branch that is
    running. The competing write lands during that read; with the read and the write in
    one guarded transaction, the transaction retries and finds the choice. Redis only:
    SQL serialises the two on the run's anchor row, so there is no read to interleave.
    """
    sm = state_manager_real_ta
    dag_run_id, (a,) = await sm.submit_dag(*parse_mermaid_dag(ROUTED), name="t")
    parent = await _get(sm, a.id)
    (router_cb,) = [cb for cb in parent.dag_callbacks if isinstance(cb, RouterCallback)]
    (b_spec,) = router_cb.router.candidates
    ((join_key, members),) = collect_fan_in_keys(b_spec).items()
    reporter = sorted(members)[0]

    real_bulk, real_watched = sm.task_state.get_tasks_bulk, sm._atomic_state.read_many_for_watch
    fired = False

    async def _compete() -> None:
        nonlocal fired
        if fired:
            return
        fired = True
        monkeypatch.setattr(sm.task_state, "get_tasks_bulk", real_bulk)
        monkeypatch.setattr(sm._atomic_state, "read_many_for_watch", real_watched)
        await TaskProcessor(sm).post_process(parent)  # submits B, initialising the join
        assert await sm.task_state.fan_in_complete(dag_run_id, join_key, reporter) == 1

    async def _bulk(ids: list[ULID]) -> list[Task | None]:
        found = await real_bulk(ids)
        if b_spec.id in ids:
            await _compete()
        return found

    async def _watched(pipe: Any, task_ids: list[ULID]) -> list[Task | None]:
        found = await real_watched(pipe, task_ids)
        if b_spec.id in task_ids:
            await _compete()
        return found

    monkeypatch.setattr(sm.task_state, "get_tasks_bulk", _bulk)
    monkeypatch.setattr(sm._atomic_state, "read_many_for_watch", _watched)

    await TaskProcessor(sm).post_process(parent)

    assert fired
    assert await sm.task_state.get_fan_in_remaining(dag_run_id, join_key) == 1
    assert [t.name for t in await _run_tasks(sm, dag_run_id)].count("second") == 1


# ── 2. the heartbeat is a lease ──────────────────────────────────────────────


@pytest.mark.asyncio
async def test_a_claim_whose_commit_fails_leaves_no_heartbeat(sm, monkeypatch):
    """The heartbeat is written in the claim's transaction, never before it."""
    task = Task(id=ULID(), name="first", version=0, queue="default")
    await sm.submit_task(task)
    started = (await _pop(sm)).model_copy(deep=True)
    started.set_status(TaskStatus.STARTED)
    started.heartbeat_at = dt.datetime.now(dt.UTC)

    async def _killed(*args: Any, **kwargs: Any) -> bool:
        raise RuntimeError("the worker died before its claim committed")

    monkeypatch.setattr(sm._atomic_state, "atomic_save_if_status", _killed)
    with pytest.raises(RuntimeError):
        await sm.claim_task(started)
    monkeypatch.undo()

    assert (await _get(sm, task.id)).heartbeat_at is None
    assert await sm.task_state.get_active_tasks({"default"}) == []


@pytest.mark.asyncio
async def test_a_heartbeat_after_the_task_left_started_leaves_no_heartbeat(sm):
    """A beat in flight when the task finished must not recreate the lease."""
    task = Task(id=ULID(), name="first", version=0, queue="default")
    await sm.submit_task(task)
    await TaskProcessor(sm).process(await _pop(sm))
    done = await _get(sm, task.id)
    assert done.status == TaskStatus.COMPLETED

    done.heartbeat_at = dt.datetime.now(dt.UTC)
    await sm.task_state.refresh_task_heartbeat(done)  # the worker's beat (Task.heartbeat, _keeping_alive)

    assert (await _get(sm, task.id)).heartbeat_at is None
    assert await sm.task_state.get_active_tasks({"default"}) == []
