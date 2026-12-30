"""
A DAG whose root is refused by its queue's rate limit, on Redis and SQL.

A single root on a rate-limited queue is submitted after its run's fan-in sets, through
the rate limiter. A refused root never joins the run index, which is all the run sweep
walks, so the refusal deletes those sets; an admitted run keeps them.
"""

from __future__ import annotations

import datetime as dt
from typing import TYPE_CHECKING, Any

import pytest
from ulid import ULID

from jobbers.models.cron_dag import CronDAGEntry
from jobbers.models.queue_config import QueueConfig, RatePeriod
from jobbers.models.task import Task
from jobbers.state_manager import TaskRateLimitedError
from jobbers.utils.mermaid_dag import parse_mermaid_dag
from tests._dag_harness import (
    JOIN,
    registered_tasks,
    state_manager,
)

if TYPE_CHECKING:
    from jobbers.state_manager import StateManager


@pytest.fixture(autouse=True)
def _registry():
    yield from registered_tasks()


@pytest.fixture(params=["redis", "sql"])
def sm(request, monkeypatch):
    return state_manager(request, monkeypatch)


async def _fill_rate_limit(sm: StateManager) -> None:
    """Rate-limit the default queue to one task a minute, and use that one."""
    await sm.save_queue_config(
        QueueConfig(name="default", rate_numerator=1, rate_denominator=1, rate_period=RatePeriod.MINUTE)
    )
    await sm.submit_task(Task(id=ULID(), name="second", version=0, queue="default"))


@pytest.mark.asyncio
async def test_a_dag_refused_by_its_rate_limit_leaves_no_fan_in_tracking(sm):
    """The run never joins the run index, so nothing would ever sweep its joins."""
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
    """Cron: the fan-ins commit with the dispatch, then the root is refused."""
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
