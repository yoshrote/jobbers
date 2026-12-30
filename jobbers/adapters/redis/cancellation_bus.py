"""
Plain Redis cancellation bus adapter.

- `RedisCancellationBus` — CancellationBusProtocol backed by Redis pub/sub.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from ulid import ULID

from jobbers.adapters.redis._helpers import _raise_if_cancel_pending
from jobbers.protocols import CancellationKind, CancellationMessage

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from redis.asyncio.client import Redis

logger = logging.getLogger(__name__)

# How long one listener read waits for a message before checking for a
# swallowed cancel; it bounds how long a lost cancel can go unnoticed.
_READ_WAIT_SECONDS = 1.0


class RedisCancellationBus:
    """CancellationBusProtocol backed by a Redis pub/sub channel."""

    CHANNEL = "task_cancellations"

    def __init__(self, client: Redis) -> None:
        self._client = client

    async def publish_cancellation(self, task_id: ULID) -> None:
        await self._client.publish(self.CHANNEL, f"task:{task_id}")

    async def publish_dag_cancellation(self, dag_run_id: ULID) -> None:
        await self._client.publish(self.CHANNEL, f"dag:{dag_run_id}")

    async def publish_stale_cancellation(self, task_id: ULID) -> None:
        await self._client.publish(self.CHANNEL, f"stale:{task_id}")

    def listen_cancellations(self) -> AsyncGenerator[CancellationMessage, None]:
        return self._listen_gen()

    async def _listen_gen(self) -> AsyncGenerator[CancellationMessage, None]:
        async with self._client.pubsub() as pubsub:
            await pubsub.subscribe(self.CHANNEL)
            # Every redis-py call here can swallow a cancel on Python 3.11
            # (see _raise_if_cancel_pending); unchecked, a cancelled listener
            # read on forever and a worker's shutdown, which cancels it, hung.
            # Reads wait up to a second each rather than polling every 10 ms.
            _raise_if_cancel_pending()
            while True:
                message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=_READ_WAIT_SECONDS)
                _raise_if_cancel_pending()
                if message is None:
                    continue
                raw = message["data"]
                payload = raw.decode() if isinstance(raw, bytes) else raw
                kind, sep, raw_id = payload.partition(":")
                if sep:
                    try:
                        yield CancellationMessage(CancellationKind(kind), ULID.from_str(raw_id))
                    except ValueError:
                        logger.warning("Invalid id in cancellations channel: %r", payload)
                else:
                    logger.warning("Malformed cancellations channel message: %r", payload)
