import datetime as dt

import pytest
import pytest_asyncio

from jobbers.adapters.redis import RedisCronDAGScheduler, RedisTaskScheduler
from jobbers.adapters.sql import SQLCronDAGScheduler, SQLQueueConfigAdapter, SQLTaskScheduler
from jobbers.adapters.static import StaticCronDAGScheduler
from jobbers.models.cron_dag import CronDAGEntry
from jobbers.models.dag import DAGTaskSpec

PAST = dt.datetime(2020, 1, 1, tzinfo=dt.UTC)


def _make_static_entry() -> CronDAGEntry:
    return CronDAGEntry(
        name="static_test",
        cron_expr="0 * * * *",
        dag_spec=DAGTaskSpec(name="root_task"),
    )


@pytest_asyncio.fixture
async def qca(session_factory):
    yield SQLQueueConfigAdapter(session_factory)


async def _no_queues() -> list[str]:
    return []


def _queue_lister(request):
    """
    Return the queue lister for a Redis scheduler: the SQL queue config when the test builds one.

    A test that saves queues asks for ``qca``, which brings in ``session_factory``; any
    other test would read an empty, freshly built database, so it gets an empty list
    without paying for the schema.
    """
    if "session_factory" in request.fixturenames:
        return SQLQueueConfigAdapter(request.getfixturevalue("session_factory")).get_all_queues
    return _no_queues


@pytest.fixture
def redis_scheduler(request, redis, dummy_task_adapter):
    """RedisTaskScheduler backed by the shared real Redis connection + DummyTaskAdapter."""
    return RedisTaskScheduler(redis, dummy_task_adapter, _queue_lister(request))


@pytest.fixture(params=["redis", "sql"], ids=["redis", "sql"])
def scheduler(request, redis, dummy_task_adapter):
    """
    Parametrized fixture yielding a scheduler implementation for each backend.

    - ``"redis"``: RedisTaskScheduler backed by the shared real Redis connection + DummyTaskAdapter
    - ``"sql"``: SQLTaskScheduler backed by ``session_factory``, which only this parameter builds

    Both implementations expose ``pipeline()`` / ``stage_add()`` / ``stage_remove()`` /
    ``next_due()`` / ``next_due_bulk()`` / ``get_by_filter()`` / ``get_run_at()``.
    SQLTaskScheduler embeds full task data in the schedule table, so tests that call
    ``dummy_task_adapter.save_task()`` before scheduling are fine — those writes go to
    the dummy in-memory store and are ignored by the SQL scheduler.
    """
    if request.param == "redis":
        return RedisTaskScheduler(redis, dummy_task_adapter, _queue_lister(request))
    session_factory = request.getfixturevalue("session_factory")
    return SQLTaskScheduler(session_factory, SQLQueueConfigAdapter(session_factory).get_all_queues)


@pytest.fixture(params=["redis", "sql", "static"], ids=["redis", "sql", "static"])
def cron_dag_scheduler(request, redis):
    """
    Parametrized fixture yielding a CronDAGSchedulerProtocol implementation.

    - ``"redis"``: RedisCronDAGScheduler backed by the shared real Redis connection.
    - ``"sql"``: SQLCronDAGScheduler backed by ``session_factory``, which only this parameter builds.
    - ``"static"``: StaticCronDAGScheduler pre-seeded with one past-due entry
      (for tests that only need to read or list; add/remove raise ReadOnly).
    """
    if request.param == "redis":
        return RedisCronDAGScheduler(redis)
    if request.param == "sql":
        return SQLCronDAGScheduler(request.getfixturevalue("session_factory"))
    entry = _make_static_entry()
    return StaticCronDAGScheduler(entries=[entry], initial_next_run_at={entry.id: PAST})


@pytest.fixture(params=["redis", "sql"], ids=["redis", "sql"])
def mutable_cron_dag_scheduler(request, redis):
    """
    Parametrized fixture yielding a mutable CronDAGSchedulerProtocol implementation.

    Use this fixture for tests that call ``add()`` or ``remove()`` — the static backend
    raises ``RoutingBackendReadOnlyError`` on write operations and is excluded here.
    """
    if request.param == "redis":
        return RedisCronDAGScheduler(redis)
    return SQLCronDAGScheduler(request.getfixturevalue("session_factory"))
