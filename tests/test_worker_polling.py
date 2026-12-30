"""
A worker's fetch waits at most its poll interval, on Redis and SQL.

So an idle worker re-reads its queues within one interval, and a queue paused while it
waits is not popped from.
"""

from __future__ import annotations

import asyncio

import pytest
from ulid import ULID

from jobbers.models.queue_config import QueueConfig
from jobbers.models.task import Task
from jobbers.task_generator import TaskGenerator
from tests._dag_harness import (
    registered_tasks,
    state_manager,
)


@pytest.fixture(autouse=True)
def _registry():
    yield from registered_tasks()


@pytest.fixture(params=["redis", "sql"])
def sm(request, monkeypatch):
    return state_manager(request, monkeypatch)


@pytest.mark.asyncio
async def test_an_idle_worker_sees_a_pause_before_it_pops_from_the_queue(state_manager_real_ta):
    """A queue paused while a worker waits for work is not popped from."""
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
    """On both backends a fetch with nothing queued returns None after about one interval."""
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
