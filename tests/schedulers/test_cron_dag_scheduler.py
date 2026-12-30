"""RedisCronDAGScheduler cases beyond the contract; the contract is in test_cron_dag_scheduler_common.py."""

import datetime as dt

import pytest
import pytest_asyncio
from ulid import ULID

from jobbers.adapters.redis import RedisCronDAGScheduler
from jobbers.models.cron_dag import ConcurrencyPolicy, CronDAGEntry
from jobbers.models.dag import DAGTaskSpec

PAST = dt.datetime(2020, 1, 1, tzinfo=dt.UTC)
FUTURE = dt.datetime(2099, 1, 1, tzinfo=dt.UTC)


def make_entry(name: str = "test_cron", cron_expr: str = "0 * * * *", **kwargs) -> CronDAGEntry:
    return CronDAGEntry(
        name=name,
        cron_expr=cron_expr,
        dag_spec=DAGTaskSpec(name="root_task"),
        **kwargs,
    )


@pytest_asyncio.fixture
async def scheduler(redis):
    yield RedisCronDAGScheduler(redis)


async def add_entry(s: RedisCronDAGScheduler, entry: CronDAGEntry, next_run_at: dt.datetime) -> None:
    await s.add(entry, next_run_at)


# ── stage_add / get ────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_get_returns_none_for_missing_entry(scheduler):
    assert await scheduler.get(ULID()) is None


@pytest.mark.asyncio
async def test_add_and_get_preserves_concurrency_policy(scheduler):
    entry = make_entry(concurrency_policy=ConcurrencyPolicy.SKIP_IF_RUNNING)
    await add_entry(scheduler, entry, FUTURE)
    fetched = await scheduler.get(entry.id)
    assert fetched is not None
    assert fetched.concurrency_policy == ConcurrencyPolicy.SKIP_IF_RUNNING


@pytest.mark.asyncio
async def test_add_and_get_preserves_disabled(scheduler):
    entry = make_entry(enabled=False)
    await add_entry(scheduler, entry, FUTURE)
    fetched = await scheduler.get(entry.id)
    assert fetched is not None
    assert fetched.enabled is False


@pytest.mark.asyncio
async def test_add_and_get_preserves_dag_spec(scheduler):
    spec = DAGTaskSpec(name="special_task", queue="myqueue", version=2)
    entry = make_entry()
    entry = CronDAGEntry(**{**entry.model_dump(), "dag_spec": spec})
    await add_entry(scheduler, entry, FUTURE)
    fetched = await scheduler.get(entry.id)
    assert fetched is not None
    assert fetched.dag_spec.name == "special_task"
    assert fetched.dag_spec.queue == "myqueue"
    assert fetched.dag_spec.version == 2


# ── stage_remove ───────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_remove_clears_hash_and_sorted_set(scheduler):
    entry = make_entry()
    await add_entry(scheduler, entry, PAST)
    pipe = scheduler.data_store.pipeline(transaction=True)
    scheduler.stage_remove(pipe, entry.id)
    await pipe.execute()
    assert await scheduler.get(entry.id) is None
    assert await scheduler.next_due_bulk(10) == []


# ── next_due_bulk ──────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_next_due_bulk_mixed_past_and_future(scheduler):
    past_entry = make_entry(name="past")
    future_entry = make_entry(name="future")
    await add_entry(scheduler, past_entry, PAST)
    await add_entry(scheduler, future_entry, FUTURE)
    results = await scheduler.next_due_bulk(10)
    assert len(results) == 1
    assert results[0][0].id == past_entry.id


# ── get_next_run_at ────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_get_next_run_at_returns_none_when_not_scheduled(scheduler):
    """Returns None for a cron_id not present in the schedule."""
    assert await scheduler.get_next_run_at(ULID()) is None


# ── list ───────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_list_empty(scheduler):
    """list() returns empty results and total=0 when no entries exist."""
    entries, total = await scheduler.list()
    assert entries == []
    assert total == 0


@pytest.mark.asyncio
async def test_list_returns_entry_with_next_run_at(scheduler):
    """list() returns (entry, next_run_at) pairs for scheduled entries."""
    entry = make_entry()
    await add_entry(scheduler, entry, FUTURE)
    entries, total = await scheduler.list()
    assert total == 1
    assert len(entries) == 1
    fetched, next_run_at = entries[0]
    assert fetched.id == entry.id
    assert abs((next_run_at - FUTURE).total_seconds()) < 0.001


@pytest.mark.asyncio
async def test_list_skips_entry_with_missing_hash(scheduler):
    """list() silently skips schedule entries whose hash has been deleted."""
    cron_id = ULID()
    await scheduler.data_store.zadd(scheduler.CRON_SCHEDULE, {bytes(cron_id): FUTURE.timestamp()})
    # Hash deliberately not written — simulates a race with concurrent deletion.
    entries, total = await scheduler.list()
    assert total == 1
    assert entries == []


# ── next_due_bulk: missing hash ────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_next_due_bulk_missing_hash_is_skipped_and_rescheduled(scheduler):
    """Entry acquired from schedule but with no hash is skipped and re-added with retry delay."""
    cron_id = ULID()
    await scheduler.data_store.zadd(scheduler.CRON_SCHEDULE, {bytes(cron_id): PAST.timestamp()})
    # Hash deliberately not written.

    results = await scheduler.next_due_bulk(10)
    assert results == []

    # Entry should have been re-added to the schedule with a ~60s retry delay.
    score = await scheduler.data_store.zscore(scheduler.CRON_SCHEDULE, bytes(cron_id))
    assert score is not None
