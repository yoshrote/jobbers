"""
Protocol contract tests for QueueConfigProtocol.

Parametrized over SQLQueueConfigAdapter (file-backed SQLite) and RedisQueueConfigAdapter
(the shared real Redis connection). Any new implementation added to the queue_config_adapter
fixture in conftest.py will automatically inherit all tests here.
"""

from __future__ import annotations

import pytest

from jobbers.models.queue_config import QueueConfig, RatePeriod

# ── get_queues / save_role ────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_get_queues(queue_config_adapter):
    await queue_config_adapter.save_queue_config(QueueConfig(name="queue1"))
    await queue_config_adapter.save_queue_config(QueueConfig(name="queue2"))
    await queue_config_adapter.save_role("role1", {"queue1", "queue2"})
    queues = await queue_config_adapter.get_queues("role1")
    assert queues == {"queue1", "queue2"}


@pytest.mark.asyncio
async def test_get_queues_empty(queue_config_adapter):
    queues = await queue_config_adapter.get_queues("role1")
    assert queues == set()


@pytest.mark.asyncio
async def test_save_role(queue_config_adapter):
    await queue_config_adapter.save_queue_config(QueueConfig(name="queue1"))
    await queue_config_adapter.save_queue_config(QueueConfig(name="queue2"))
    await queue_config_adapter.save_role("role1", {"queue1", "queue2"})
    queues = await queue_config_adapter.get_queues("role1")
    assert queues == {"queue1", "queue2"}


@pytest.mark.asyncio
async def test_save_role_replaces_existing(queue_config_adapter):
    await queue_config_adapter.save_queue_config(QueueConfig(name="queue1"))
    await queue_config_adapter.save_queue_config(QueueConfig(name="queue2"))
    await queue_config_adapter.save_queue_config(QueueConfig(name="queue3"))
    await queue_config_adapter.save_role("role1", {"queue1", "queue2"})
    await queue_config_adapter.save_role("role1", {"queue3"})
    queues = await queue_config_adapter.get_queues("role1")
    assert queues == {"queue3"}


# ── get_all_queues ────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_get_all_queues(queue_config_adapter):
    await queue_config_adapter.save_queue_config(QueueConfig(name="queue1"))
    await queue_config_adapter.save_queue_config(QueueConfig(name="queue2"))
    await queue_config_adapter.save_queue_config(QueueConfig(name="queue3"))
    queues = await queue_config_adapter.get_all_queues()
    assert set(queues) == {"queue1", "queue2", "queue3"}


@pytest.mark.asyncio
async def test_get_all_queues_empty(queue_config_adapter):
    queues = await queue_config_adapter.get_all_queues()
    assert queues == []


# ── get_all_roles ─────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_get_all_roles(queue_config_adapter):
    await queue_config_adapter.save_queue_config(QueueConfig(name="queue1"))
    await queue_config_adapter.save_queue_config(QueueConfig(name="queue2"))
    await queue_config_adapter.save_role("role1", {"queue1"})
    await queue_config_adapter.save_role("role2", {"queue2"})
    roles = await queue_config_adapter.get_all_roles()
    assert set(roles) == {"role1", "role2"}


@pytest.mark.asyncio
async def test_get_all_roles_empty(queue_config_adapter):
    roles = await queue_config_adapter.get_all_roles()
    assert roles == []


# ── get_queue_limits ──────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_get_queue_limits_empty_set(queue_config_adapter):
    result = await queue_config_adapter.get_queue_limits(set())
    assert result == {}


@pytest.mark.asyncio
async def test_get_queue_limits_single_queue_with_limit(queue_config_adapter):
    await queue_config_adapter.save_queue_config(QueueConfig(name="test_queue", max_concurrent=5))
    result = await queue_config_adapter.get_queue_limits({"test_queue"})
    assert result == {"test_queue": 5}


@pytest.mark.asyncio
async def test_get_queue_limits_single_queue_no_limit(queue_config_adapter):
    await queue_config_adapter.save_queue_config(QueueConfig(name="unlimited_queue", max_concurrent=None))
    result = await queue_config_adapter.get_queue_limits({"unlimited_queue"})
    assert result == {"unlimited_queue": None}


@pytest.mark.asyncio
async def test_get_queue_limits_single_queue_zero_limit(queue_config_adapter):
    await queue_config_adapter.save_queue_config(QueueConfig(name="zero_limit_queue", max_concurrent=0))
    result = await queue_config_adapter.get_queue_limits({"zero_limit_queue"})
    assert result == {"zero_limit_queue": 0}


@pytest.mark.asyncio
async def test_get_queue_limits_multiple_queues(queue_config_adapter):
    await queue_config_adapter.save_queue_config(QueueConfig(name="queue1", max_concurrent=3))
    await queue_config_adapter.save_queue_config(QueueConfig(name="queue2", max_concurrent=10))
    await queue_config_adapter.save_queue_config(QueueConfig(name="queue3", max_concurrent=1))
    result = await queue_config_adapter.get_queue_limits({"queue1", "queue2", "queue3"})
    assert result == {"queue1": 3, "queue2": 10, "queue3": 1}


@pytest.mark.asyncio
async def test_get_queue_limits_with_nonexistent_queue(queue_config_adapter):
    result = await queue_config_adapter.get_queue_limits({"nonexistent_queue"})
    assert result == {"nonexistent_queue": None}


@pytest.mark.asyncio
async def test_get_queue_limits_mixed_existing_and_nonexistent(queue_config_adapter):
    await queue_config_adapter.save_queue_config(QueueConfig(name="existing_queue", max_concurrent=7))
    result = await queue_config_adapter.get_queue_limits({"existing_queue", "nonexistent_queue"})
    assert result == {"existing_queue": 7, "nonexistent_queue": None}


@pytest.mark.asyncio
async def test_get_queue_limits_with_rate_limiting_config(queue_config_adapter):
    await queue_config_adapter.save_queue_config(
        QueueConfig(
            name="rate_limited_queue",
            max_concurrent=15,
            rate_numerator=5,
            rate_denominator=2,
            rate_period=RatePeriod.MINUTE,
        )
    )
    result = await queue_config_adapter.get_queue_limits({"rate_limited_queue"})
    assert result == {"rate_limited_queue": 15}


@pytest.mark.asyncio
async def test_get_queue_limits_large_number_of_queues(queue_config_adapter):
    queue_names = [f"queue_{i}" for i in range(20)]
    for i, name in enumerate(queue_names):
        await queue_config_adapter.save_queue_config(QueueConfig(name=name, max_concurrent=i + 1))
    result = await queue_config_adapter.get_queue_limits(set(queue_names))
    assert len(result) == 20
    for i, name in enumerate(queue_names):
        assert result[name] == i + 1


# ── delete_queue ──────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_delete_queue_removes_queue(queue_config_adapter):
    await queue_config_adapter.save_queue_config(QueueConfig(name="q1"))
    await queue_config_adapter.delete_queue("q1")
    assert await queue_config_adapter.get_queue_config("q1") is None


@pytest.mark.asyncio
async def test_delete_queue_removes_role_queue_association(queue_config_adapter):
    await queue_config_adapter.save_queue_config(QueueConfig(name="q1"))
    await queue_config_adapter.save_role("role1", {"q1"})
    await queue_config_adapter.delete_queue("q1")
    assert await queue_config_adapter.get_queues("role1") == set()


@pytest.mark.asyncio
async def test_delete_queue_returns_affected_roles(queue_config_adapter):
    await queue_config_adapter.save_queue_config(QueueConfig(name="q1"))
    await queue_config_adapter.save_queue_config(QueueConfig(name="q2"))
    await queue_config_adapter.save_role("role1", {"q1"})
    await queue_config_adapter.save_role("role2", {"q2"})
    affected = await queue_config_adapter.delete_queue("q1")
    assert set(affected) == {"role1"}


@pytest.mark.asyncio
async def test_delete_queue_returns_empty_for_unassigned_queue(queue_config_adapter):
    await queue_config_adapter.save_queue_config(QueueConfig(name="q1"))
    affected = await queue_config_adapter.delete_queue("q1")
    assert affected == []


@pytest.mark.asyncio
async def test_delete_queue_leaves_other_queues_intact(queue_config_adapter):
    await queue_config_adapter.save_queue_config(QueueConfig(name="q1"))
    await queue_config_adapter.save_queue_config(QueueConfig(name="q2"))
    await queue_config_adapter.delete_queue("q1")
    assert await queue_config_adapter.get_queue_config("q2") is not None


@pytest.mark.asyncio
async def test_delete_queue_nonexistent_is_silent(queue_config_adapter):
    await queue_config_adapter.delete_queue("does_not_exist")


# ── delete_role ───────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_delete_role_removes_role(queue_config_adapter):
    await queue_config_adapter.save_queue_config(QueueConfig(name="q1"))
    await queue_config_adapter.save_role("role1", {"q1"})
    await queue_config_adapter.delete_role("role1")
    assert "role1" not in await queue_config_adapter.get_all_roles()


@pytest.mark.asyncio
async def test_delete_role_removes_role_queue_associations(queue_config_adapter):
    await queue_config_adapter.save_queue_config(QueueConfig(name="q1"))
    await queue_config_adapter.save_role("role1", {"q1"})
    await queue_config_adapter.delete_role("role1")
    assert await queue_config_adapter.get_queues("role1") == set()


@pytest.mark.asyncio
async def test_delete_role_preserves_queue_configs(queue_config_adapter):
    await queue_config_adapter.save_queue_config(QueueConfig(name="q1"))
    await queue_config_adapter.save_role("role1", {"q1"})
    await queue_config_adapter.delete_role("role1")
    assert await queue_config_adapter.get_queue_config("q1") is not None


@pytest.mark.asyncio
async def test_delete_role_leaves_other_roles_intact(queue_config_adapter):
    await queue_config_adapter.save_queue_config(QueueConfig(name="q1"))
    await queue_config_adapter.save_queue_config(QueueConfig(name="q2"))
    await queue_config_adapter.save_role("role1", {"q1"})
    await queue_config_adapter.save_role("role2", {"q2"})
    await queue_config_adapter.delete_role("role1")
    assert "role2" in await queue_config_adapter.get_all_roles()
    assert await queue_config_adapter.get_queues("role2") == {"q2"}


@pytest.mark.asyncio
async def test_delete_role_nonexistent_is_silent(queue_config_adapter):
    await queue_config_adapter.delete_role("does_not_exist")


# ── get_queue_config / save_queue_config ──────────────────────────────────────


@pytest.mark.asyncio
async def test_save_and_get_queue_config(queue_config_adapter):
    cfg = QueueConfig(name="myqueue", max_concurrent=3)
    await queue_config_adapter.save_queue_config(cfg)
    result = await queue_config_adapter.get_queue_config("myqueue")
    assert result is not None
    assert result.name == "myqueue"
    assert result.max_concurrent == 3


@pytest.mark.asyncio
async def test_get_queue_config_returns_none_for_missing(queue_config_adapter):
    result = await queue_config_adapter.get_queue_config("nonexistent")
    assert result is None


@pytest.mark.asyncio
async def test_save_queue_config_with_rate_limiting(queue_config_adapter):
    cfg = QueueConfig(
        name="limited",
        max_concurrent=5,
        rate_numerator=10,
        rate_denominator=2,
        rate_period=RatePeriod.MINUTE,
    )
    await queue_config_adapter.save_queue_config(cfg)
    result = await queue_config_adapter.get_queue_config("limited")
    assert result is not None
    assert result.rate_numerator == 10
    assert result.rate_denominator == 2
    assert result.rate_period == RatePeriod.MINUTE


@pytest.mark.asyncio
async def test_save_queue_config_overwrites_existing(queue_config_adapter):
    await queue_config_adapter.save_queue_config(QueueConfig(name="q", max_concurrent=1))
    await queue_config_adapter.save_queue_config(QueueConfig(name="q", max_concurrent=9))
    result = await queue_config_adapter.get_queue_config("q")
    assert result is not None
    assert result.max_concurrent == 9


# ── save_role return type ──────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_save_role_returns_none(queue_config_adapter):
    await queue_config_adapter.save_queue_config(QueueConfig(name="q1"))
    result = await queue_config_adapter.save_role("role1", {"q1"})
    assert result is None


# ── get_roles_for_queue ────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_get_roles_for_queue_returns_containing_roles(queue_config_adapter):
    for q in ("shared_q", "other_q", "unrelated_q"):
        await queue_config_adapter.save_queue_config(QueueConfig(name=q))
    await queue_config_adapter.save_role("role_x", {"shared_q", "other_q"})
    await queue_config_adapter.save_role("role_y", {"shared_q"})
    await queue_config_adapter.save_role("role_z", {"unrelated_q"})

    roles = await queue_config_adapter.get_roles_for_queue("shared_q")
    assert set(roles) == {"role_x", "role_y"}


@pytest.mark.asyncio
async def test_get_roles_for_queue_returns_empty_when_no_roles(queue_config_adapter):
    roles = await queue_config_adapter.get_roles_for_queue("any_queue")
    assert roles == []


@pytest.mark.asyncio
async def test_get_roles_for_queue_returns_empty_when_no_matching_role(queue_config_adapter):
    await queue_config_adapter.save_queue_config(QueueConfig(name="other_q"))
    await queue_config_adapter.save_role("r", {"other_q"})
    roles = await queue_config_adapter.get_roles_for_queue("missing_q")
    assert roles == []


# ── create_queue_config / create_role (atomic, name-uniqueness-based) ─────────


@pytest.mark.asyncio
async def test_create_queue_config_succeeds_when_absent(queue_config_adapter):
    created = await queue_config_adapter.create_queue_config(QueueConfig(name="new_q", max_concurrent=3))
    assert created is True
    result = await queue_config_adapter.get_queue_config("new_q")
    assert result is not None
    assert result.max_concurrent == 3


@pytest.mark.asyncio
async def test_create_queue_config_fails_when_already_exists(queue_config_adapter):
    await queue_config_adapter.save_queue_config(QueueConfig(name="dup_q", max_concurrent=1))
    created = await queue_config_adapter.create_queue_config(QueueConfig(name="dup_q", max_concurrent=99))
    assert created is False
    # The existing config must be untouched by the failed create.
    result = await queue_config_adapter.get_queue_config("dup_q")
    assert result is not None
    assert result.max_concurrent == 1


@pytest.mark.asyncio
async def test_create_role_succeeds_when_absent(queue_config_adapter):
    await queue_config_adapter.save_queue_config(QueueConfig(name="q1"))
    created = await queue_config_adapter.create_role("new_role", {"q1"})
    assert created is True
    assert await queue_config_adapter.get_queues("new_role") == {"q1"}


@pytest.mark.asyncio
async def test_create_role_fails_when_already_exists(queue_config_adapter):
    await queue_config_adapter.save_queue_config(QueueConfig(name="q1"))
    await queue_config_adapter.save_queue_config(QueueConfig(name="q2"))
    await queue_config_adapter.save_role("dup_role", {"q1"})
    created = await queue_config_adapter.create_role("dup_role", {"q2"})
    assert created is False
    # The existing role's queues must be untouched by the failed create.
    assert await queue_config_adapter.get_queues("dup_role") == {"q1"}


@pytest.mark.asyncio
async def test_create_role_fails_when_already_exists_with_zero_queues(queue_config_adapter):
    """A role that exists with no queues assigned must not look like 'doesn't exist'."""
    created_first = await queue_config_adapter.create_role("empty_role", set())
    assert created_first is True
    created_second = await queue_config_adapter.create_role("empty_role", set())
    assert created_second is False


@pytest.mark.asyncio
async def test_paused_round_trips(queue_config_adapter):
    """QueueConfig.paused is stored, defaults to False, and can be set back."""
    await queue_config_adapter.save_queue_config(QueueConfig(name="held"))
    loaded = await queue_config_adapter.get_queue_config("held")
    assert loaded is not None
    assert loaded.paused is False

    await queue_config_adapter.save_queue_config(QueueConfig(name="held", paused=True))
    loaded = await queue_config_adapter.get_queue_config("held")
    assert loaded is not None
    assert loaded.paused is True

    assert await queue_config_adapter.create_queue_config(QueueConfig(name="born_paused", paused=True))
    created = await queue_config_adapter.get_queue_config("born_paused")
    assert created is not None
    assert created.paused is True


# ── configs stored before the stricter rules still load ─────────────────────────────


@pytest.mark.asyncio
async def test_a_config_stored_before_the_stricter_rules_still_loads(queue_config_adapter):
    """
    A queue saved before the name rule and the all-or-none rate rule existed is still readable.

    Refusing to read it would break every worker whose role holds it and every submission
    to it. A hyphenated name is kept; a zero or partial rate limit reads as none.
    """
    legacy = QueueConfig.model_construct(
        name="email-out",
        max_concurrent=5,
        rate_numerator=0,
        rate_denominator=1,
        rate_period=RatePeriod.MINUTE,
        paused=False,
        priority=0,
    )
    await queue_config_adapter.save_queue_config(legacy)

    loaded = await queue_config_adapter.get_queue_config("email-out")

    assert loaded is not None
    assert loaded.name == "email-out"
    assert loaded.max_concurrent == 5
    assert not loaded.is_rate_limited()
    assert (loaded.rate_numerator, loaded.rate_denominator, loaded.rate_period) == (None, None, None)
    assert "email-out" in await queue_config_adapter.get_all_queues()


def test_from_stored_reads_a_partial_rate_limit_as_none():
    loaded = QueueConfig.from_stored(
        {"name": "q", "rate_numerator": 5, "rate_denominator": None, "rate_period": None}
    )
    assert not loaded.is_rate_limited()


def test_from_stored_keeps_a_valid_rate_limit():
    loaded = QueueConfig.from_stored(
        {"name": "q", "rate_numerator": 5, "rate_denominator": 2, "rate_period": "minute"}
    )
    assert (loaded.rate_numerator, loaded.rate_denominator, loaded.rate_period) == (5, 2, RatePeriod.MINUTE)


def test_from_stored_reads_a_negative_max_concurrent_as_unlimited():
    assert QueueConfig.from_stored({"name": "q", "max_concurrent": -1}).max_concurrent == 0


def test_writes_stay_strict():
    with pytest.raises(ValueError, match="Hyphens"):
        QueueConfig(name="email-out")
