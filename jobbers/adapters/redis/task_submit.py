"""
Plain Redis task submit adapter.

- `RedisTaskSubmit` — TaskSubmitProtocol over plain Redis (msgpack encoding).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from jobbers.adapters._shared import _SharedRedisTaskSubmitBase

if TYPE_CHECKING:
    from redis.asyncio.client import Redis

    from jobbers.adapters.redis.task_state import RedisTaskState


class RedisTaskSubmit(_SharedRedisTaskSubmitBase):
    """
    TaskSubmitProtocol backed by plain Redis (msgpack encoding).

    Lua scripts atomically enqueue the task blob and queue membership in one round trip
    (``_SUBMIT_TEMPLATE`` in ``_shared.py``, with the paired state's blob encoding).
    Requires the same Redis client as the paired ``RedisTaskState``.
    """

    def __init__(self, data_store: Redis, state: RedisTaskState) -> None:
        super().__init__(data_store, state)
