"""Shared helpers for the redis adapter package."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any

from jobbers.utils.serialization import serialize

if TYPE_CHECKING:
    from pydantic import BaseModel


def _raise_if_cancel_pending() -> None:
    """
    Raise a cancel still pending on the current task.

    redis-py's pub/sub calls can swallow a cancel on Python 3.11: one that
    lands inside a call wrapped in a timeout can come back as that timeout,
    which a read reports as "no message", leaving the cancel requested
    (``Task.cancelling()``) but never raised. A pub/sub loop calls this after
    each such call, so a cancel always stops it.
    """
    task = asyncio.current_task()
    if task is not None and task.cancelling():
        raise asyncio.CancelledError


def _pack(obj: BaseModel, exclude: set[str] | None = None) -> bytes:
    """Serialize any Pydantic model to msgpack bytes."""
    kw: dict[str, Any] = {"context": {"mode": "msgpack"}}
    if exclude:
        kw["exclude"] = exclude
    return serialize(obj.model_dump(**kw))
