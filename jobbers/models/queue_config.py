from __future__ import annotations

import logging
import re
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Self

from pydantic import BaseModel, Field, ValidationError, field_validator, model_validator

if TYPE_CHECKING:
    from collections.abc import Mapping

logger = logging.getLogger(__name__)

# A queue name must be addressable from a mermaid edge label, so it shares the
# identifier rule used for task and router names in jobbers/utils/mermaid_dag.py.
# Notably this excludes hyphens: use `priority_shard_a`, not `priority-shard-a`.
# The pattern is also applied to the `queue_name` path parameter of PUT /queues/{queue_name},
# which assigns to `QueueConfig.name` directly and so bypasses this field validator.
QUEUE_NAME_PATTERN = r"^[a-zA-Z_][a-zA-Z0-9_]*$"
QUEUE_NAME_RE = re.compile(QUEUE_NAME_PATTERN)


class RatePeriod(StrEnum):
    """Enumeration of rate limiting periods."""

    SECOND = "second"
    MINUTE = "minute"
    HOUR = "hour"
    DAY = "day"


class QueueConfig(BaseModel):
    """Configuration for a task queue."""

    # json_schema_extra rather than Field(pattern=...): the pattern belongs in openapi.json
    # for the frontend, but a real pattern constraint would run first and shadow
    # _validate_name's message, which is the part that teaches the hyphen fix.
    name: str = Field(json_schema_extra={"pattern": QUEUE_NAME_PATTERN})  # Name of the queue
    # Maximum number of concurrent tasks that can be processed from this queue.
    # 0 and None both mean unlimited (no concurrency cap) -- this is intentional,
    # not a bug: don't "fix" the falsy checks at the two call sites (state_manager.py's
    # SubmissionRateLimiter.concurrency_limits and task_generator.py's
    # filter_by_worker_queue_capacity) into an is-not-None check.
    max_concurrent: int | None = Field(default=10, ge=0)
    # Rate limiting is {rate_numerator} tasks every {rate_denominator} {rate_period}s,
    # e.g. 5 tasks every 2 minutes. All three are set, or none is (_check_rate_fields);
    # ask is_rate_limited() rather than testing the fields.
    rate_numerator: int | None = Field(default=None, ge=1)  # Tasks admitted per window
    rate_denominator: int | None = Field(default=None, ge=1)  # Window length, in rate_periods
    rate_period: RatePeriod | None = None  # Unit of the window
    # A paused queue holds its work: workers stop taking tasks from it, while submissions,
    # retries and scheduler dispatch keep adding to it, so nothing is rejected and a fan-out
    # mid-dispatch is not broken. Tasks already running finish normally. Unpausing lets
    # workers drain the backlog. Checked pop-side in SubmissionRateLimiter.concurrency_limits.
    paused: bool = False
    # Pop order across a worker's queues: a worker takes from its highest-priority queue
    # that has work and room, and only from a lower one when every higher one is empty,
    # paused or at capacity. Strict, so a saturated high-priority queue with a fast
    # producer starves lower ones on the workers it shares with them. Queues of equal
    # priority take turns, one pop each (SubmissionRateLimiter.concurrency_limits).
    priority: int = 0

    @field_validator("name")
    @classmethod
    def _validate_name(cls, v: str) -> str:
        if not QUEUE_NAME_RE.match(v):
            raise ValueError(
                f"Invalid queue name {v!r}: must match [a-zA-Z_][a-zA-Z0-9_]* so the queue "
                "can be named by a mermaid edge label. Hyphens are not allowed -- use underscores."
            )
        return v

    @model_validator(mode="after")
    def _check_rate_fields(self) -> Self:
        rate_fields = (self.rate_numerator, self.rate_denominator, self.rate_period)
        if any(f is None for f in rate_fields) and any(f is not None for f in rate_fields):
            raise ValueError(
                "A rate limit needs all of rate_numerator, rate_denominator and rate_period "
                "(e.g. 5 tasks every 2 minutes), or none of them for no limit."
            )
        return self

    def is_rate_limited(self) -> bool:
        """Whether a first submit to this queue goes through its rate limiter."""
        return self.rate_numerator is not None

    def period_in_seconds(self) -> int | None:
        """Convert the rate period to seconds."""
        if self.rate_period is None or self.rate_denominator is None:
            return None
        match self.rate_period:
            case RatePeriod.SECOND:
                return 1 * self.rate_denominator
            case RatePeriod.MINUTE:
                return 60 * self.rate_denominator
            case RatePeriod.HOUR:
                return 3600 * self.rate_denominator
            case RatePeriod.DAY:
                return 86400 * self.rate_denominator

    @classmethod
    def from_stored(cls, data: Mapping[str, Any]) -> Self:
        """
        Load a stored queue config, accepting what was valid when it was written.

        Validation is strict where a config is written (the API, ``save_queue_config``),
        but stored configs may predate a rule, and refusing to read one would break every
        worker whose role holds the queue and every submission to it. So a stored config
        that fails the current rules is read as follows, with a warning naming the queue:

        - a name the identifier rule rejects (a hyphen) is kept as it is: tasks can still
          be submitted to the queue by name, but no DAG edge can name it, so rename it;
        - an incomplete or unusable rate limit (only some of the three fields, or a zero
          numerator or denominator, which used to mean "no limit") is read as no limit;
        - a negative ``max_concurrent`` is read as unlimited, as 0 is.
        """
        try:
            return cls.model_validate(data)
        except ValidationError:
            pass
        fixed = dict(data)
        name = str(fixed.get("name"))
        rate = (fixed.get("rate_numerator"), fixed.get("rate_denominator"), fixed.get("rate_period"))
        usable = all(v is not None for v in rate) and all(isinstance(v, int) and v >= 1 for v in rate[:2])
        if not usable:
            if any(v is not None for v in rate):
                logger.warning(
                    "Queue %r has an incomplete or zero rate limit %r stored; reading it as no limit. "
                    "Save the queue again to fix it.",
                    name,
                    rate,
                )
            fixed.update(rate_numerator=None, rate_denominator=None, rate_period=None)
        max_concurrent = fixed.get("max_concurrent")
        if isinstance(max_concurrent, int) and max_concurrent < 0:
            fixed["max_concurrent"] = 0
        if not QUEUE_NAME_RE.match(name):
            logger.warning(
                "Queue %r has a name DAG edges cannot address (hyphens are not allowed); "
                "it still takes tasks submitted by name. Rename it with underscores.",
                name,
            )
        # Validate everything but the name, then put the stored name back.
        return cls.model_validate({**fixed, "name": "_"}).model_copy(update={"name": name})

    @classmethod
    def from_row(cls, row: Any) -> Self:
        """Construct from a row (name, max_concurrent, rate_numerator, rate_denominator, rate_period, paused, priority)."""
        name, max_concurrent, rate_numerator, rate_denominator, rate_period, paused, priority = row
        return cls.from_stored(
            {
                "name": name,
                "max_concurrent": max_concurrent,
                "rate_numerator": rate_numerator,
                "rate_denominator": rate_denominator,
                "rate_period": RatePeriod(rate_period) if rate_period else None,
                "paused": bool(paused),
                "priority": priority or 0,
            }
        )
