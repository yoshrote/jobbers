"""
Redis Stack (RedisJSON + RediSearch) task submit adapter.

- `RedisJSONTaskSubmit` — TaskSubmitProtocol over Redis Stack (JSON encoding).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from jobbers.adapters._shared import _SharedRedisTaskSubmitBase

if TYPE_CHECKING:
    from redis.asyncio.client import Redis

    from jobbers.adapters.redis_json.task_state import RedisJSONTaskState


class RedisJSONTaskSubmit(_SharedRedisTaskSubmitBase):
    """
    TaskSubmitProtocol backed by Redis Stack (JSON encoding).

    Lua scripts atomically enqueue the task blob and queue membership in one round trip
    (``_SUBMIT_TEMPLATE`` in ``_shared.py``, with the paired state's blob encoding).
    Requires the same Redis client as the paired ``RedisJSONTaskState``.
    """

    def __init__(self, data_store: Redis, state: RedisJSONTaskState) -> None:
        super().__init__(data_store, state)
