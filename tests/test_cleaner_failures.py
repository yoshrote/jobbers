"""
A Cleaner pass in which something fails, on Redis and SQL.

One candidate whose repair raises, or one step that raises, is logged, and every other
candidate and step still runs; the pass then raises ``CleanerError`` so the process exits
non-zero. Before, the first exception ended the pass, and a bad record that stayed bad
stopped every later pass too.
"""

from __future__ import annotations

import datetime as dt
from typing import Any

import pytest
from ulid import ULID

from jobbers.cleaner import Cleaner, CleanerError, CleanerOptions
from jobbers.models.task import Task, TaskStatus
from tests._dag_harness import _get, registered_tasks, state_manager


@pytest.fixture(autouse=True)
def _registry():
    yield from registered_tasks()


@pytest.fixture(params=["redis", "sql"])
def sm(request, monkeypatch):
    return state_manager(request, monkeypatch)


STALE = CleanerOptions(stale_time=dt.timedelta(minutes=30))


async def _stalled_candidate(sm) -> Task:
    """Store a STARTED task whose heartbeat is two hours old, past its five-minute interval."""
    task = Task(id=ULID(), name="first", version=0, queue="default", status=TaskStatus.STARTED)
    task.max_heartbeat_interval = dt.timedelta(minutes=5)
    await sm.task_state.save_task(task)
    task.heartbeat_at = dt.datetime.now(dt.UTC) - dt.timedelta(hours=2)
    await sm.task_state.update_task_heartbeat(task)
    return task


@pytest.mark.asyncio
async def test_one_failing_repair_does_not_stop_the_others(sm, monkeypatch, caplog):
    bad, good = await _stalled_candidate(sm), await _stalled_candidate(sm)
    real = sm.transition

    async def _transition(task: Task, *args: Any, **kwargs: Any) -> bool:
        if task.id == bad.id:
            raise ValueError("a record this Cleaner cannot handle")
        return await real(task, *args, **kwargs)

    monkeypatch.setattr(sm, "transition", _transition)
    with pytest.raises(CleanerError):
        await Cleaner(sm).run(STALE)

    assert (await _get(sm, good.id)).status == TaskStatus.STALLED
    assert (await _get(sm, bad.id)).status == TaskStatus.STARTED
    assert str(bad.id) in caplog.text
    assert "a record this Cleaner cannot handle" in caplog.text


@pytest.mark.asyncio
async def test_one_failing_step_does_not_stop_the_others(sm, monkeypatch, caplog):
    stalled = await _stalled_candidate(sm)

    async def _broken(*args: Any, **kwargs: Any) -> Any:
        raise ConnectionError("store down")

    monkeypatch.setattr(sm.task_state, "get_frozen_continuations", _broken)
    with pytest.raises(CleanerError, match="_mark_frozen_continuations"):
        await Cleaner(sm).run(
            CleanerOptions(
                stale_time=dt.timedelta(minutes=30), frozen_continuation_age=dt.timedelta(minutes=1)
            )
        )

    assert (await _get(sm, stalled.id)).status == TaskStatus.STALLED
    assert "store down" in caplog.text


@pytest.mark.asyncio
async def test_a_failing_reset_does_not_stop_the_repairs(sm, monkeypatch):
    stalled = await _stalled_candidate(sm)

    async def _broken(*args: Any, **kwargs: Any) -> Any:
        raise ConnectionError("store down")

    cleaner = Cleaner(sm)
    monkeypatch.setattr(cleaner, "cancel_queued_tasks", _broken)
    with pytest.raises(CleanerError, match="cancel_queued_tasks"):
        await cleaner.run(CleanerOptions(stale_time=dt.timedelta(minutes=30), cancel_queued_tasks=True))

    assert (await _get(sm, stalled.id)).status == TaskStatus.STALLED


@pytest.mark.asyncio
async def test_a_clean_pass_raises_nothing(sm):
    stalled = await _stalled_candidate(sm)
    await Cleaner(sm).run(STALE)
    assert (await _get(sm, stalled.id)).status == TaskStatus.STALLED
