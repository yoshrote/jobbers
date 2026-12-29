"""
State changes that belonged in one transaction and were split across several.

Each test fails against the split version and passes with the writes in one transaction,
on Redis and SQL:

- a worker's outcome write took the task out of ``STARTED`` and the heartbeat was removed
  afterwards, so a worker killed in between left a finished task holding a heartbeat;
- ``submit_dag`` wrote a multi-root DAG's fan-in sets, then each root in its own
  transaction, so a failure after the first root left a run that had partly started;
- DLQ resubmit of a standalone task whose record is gone wrote the DLQ's copy back
  unconditionally, so a second resubmit reset a task a worker had already started.
"""

from __future__ import annotations

import datetime as dt
from typing import Any

import pytest
from ulid import ULID

from jobbers.models.dag import DAGNode
from jobbers.models.task import Task, TaskStatus


@pytest.fixture(params=["redis", "sql"])
def sm(request, state_manager_real_ta, state_manager_sql):
    return state_manager_real_ta if request.param == "redis" else state_manager_sql


async def _claimed(sm) -> Task:
    task = Task(id=ULID(), name="probe", version=0, queue="default")
    await sm.submit_task(task)
    popped = await sm.get_next_task(["default"], pop_timeout=1)
    assert popped is not None
    popped.set_status(TaskStatus.STARTED)
    assert await sm.claim_task(popped)
    return popped


async def _complete(sm, task: Task) -> None:
    task.set_status(TaskStatus.COMPLETED)
    assert await sm.transition(task, expected=TaskStatus.STARTED)


async def _fail(sm, task: Task) -> None:
    task.set_status(TaskStatus.FAILED)
    assert await sm.fail_task(task)


async def _retry_now(sm, task: Task) -> None:
    task.set_status(TaskStatus.UNSUBMITTED)
    assert await sm.queue_retry_task(task)


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", [_complete, _fail, _retry_now], ids=["completed", "failed", "retried"])
async def test_an_outcome_write_ends_the_heartbeat_in_its_own_transaction(sm, outcome):
    """The worker dies right after its outcome write: nothing is left listing the task as running."""
    task = await _claimed(sm)

    await outcome(sm, task)  # ... and the worker is killed here, before anything else runs

    stored = await sm.task_state.get_task(task.id)
    assert stored is not None
    assert stored.heartbeat_at is None
    assert await sm.task_state.get_active_tasks({"default"}) == []
    assert "running" not in await sm.queue_work_remaining("default")


@pytest.mark.asyncio
async def test_a_multi_root_dag_that_fails_partway_leaves_nothing_behind(sm, monkeypatch):
    """A store error writing the second root: the run is not left with one root and its joins."""
    first, second = DAGNode("probe"), DAGNode("probe")
    DAGNode.merge(first, second, into=DAGNode("probe"))
    dag_run_id = ULID()
    writes = 0

    def _second_write_fails(real: Any) -> Any:
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            nonlocal writes
            writes += 1
            if writes == 2:
                raise ConnectionError("store down")
            return real(*args, **kwargs)

        return wrapper

    # Either way of writing a root: the staged write in one transaction, or a submit per root.
    monkeypatch.setattr(
        sm._atomic_state, "stage_submit_task", _second_write_fails(sm._atomic_state.stage_submit_task)
    )
    real_submit = sm.task_submit.submit_task

    async def _submit(*args: Any, **kwargs: Any) -> Any:
        nonlocal writes
        writes += 1
        if writes == 2:
            raise ConnectionError("store down")
        return await real_submit(*args, **kwargs)

    monkeypatch.setattr(sm.task_submit, "submit_task", _submit)

    with pytest.raises(ConnectionError):
        await sm.submit_dag(first, second, name="t", dag_run_id=dag_run_id)
    monkeypatch.undo()

    assert await sm.task_state.get_task(first.id) is None
    assert await sm.task_state.get_task(second.id) is None
    assert await sm.get_next_task(["default"], pop_timeout=0) is None
    assert await sm.get_dag_run(dag_run_id) is None


@pytest.mark.asyncio
async def test_a_multi_root_dag_is_submitted_whole(sm):
    """The fan-in sets and both roots are written together."""
    first, second = DAGNode("probe"), DAGNode("probe")
    join = DAGNode("probe")
    DAGNode.merge(first, second, into=join)

    dag_run_id, roots = await sm.submit_dag(first, second, name="t")

    assert [t.id for t in roots] == [first.id, second.id]
    for root in roots:
        stored = await sm.task_state.get_task(root.id)
        assert stored is not None
        assert stored.status == TaskStatus.SUBMITTED
    assert await sm.task_state.get_fan_in_remaining(dag_run_id, f"dag:fan-in:{join.id}") == 2
    detail = await sm.get_dag_run(dag_run_id)
    assert detail is not None
    assert set(detail.task_ids) == {first.id, second.id}


@pytest.mark.asyncio
async def test_resubmitting_a_dlq_entry_twice_does_not_reset_a_started_task(sm, monkeypatch):
    """
    The entry's task record is gone, so the DLQ's copy is all that is left of it.

    Two resubmits of the same entry (a double-click, a retried request) both read the
    record as absent. The first creates it and a worker starts it; the second, acting on
    its stale read, must leave the running task alone rather than reset it to SUBMITTED.
    """
    entry = Task(id=ULID(), name="probe", version=0, queue="default")
    entry.set_status(TaskStatus.FAILED)
    await sm.dead_queue.add_to_dlq(entry, dt.datetime.now(dt.UTC))

    assert [t.id for t in await sm.resubmit_dead_tasks([entry.model_copy(deep=True)])] == [entry.id]
    popped = await sm.get_next_task(["default"], pop_timeout=1)
    assert popped is not None
    popped.set_status(TaskStatus.STARTED)
    assert await sm.claim_task(popped)

    async def _read_before_the_first_resubmit(ids: list[ULID]) -> list[Task | None]:
        return [None for _ in ids]

    monkeypatch.setattr(sm.task_state, "get_tasks_bulk", _read_before_the_first_resubmit)
    assert await sm.resubmit_dead_tasks([entry.model_copy(deep=True)]) == []
    monkeypatch.undo()

    stored = await sm.task_state.get_task(entry.id)
    assert stored is not None
    assert stored.status == TaskStatus.STARTED
    assert await sm.get_next_task(["default"], pop_timeout=0) is None
