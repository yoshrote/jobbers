import pytest
from pydantic import ValidationError

from jobbers.models.queue_config import QueueConfig, RatePeriod

# ---------------------------------------------------------------------------
# RatePeriod
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("rate_period", "rate_denominator", "expected_seconds"),
    [
        (RatePeriod.SECOND, 1, 1),
        (RatePeriod.MINUTE, 1, 60),
        (RatePeriod.MINUTE, 2, 120),
        (RatePeriod.HOUR, 1, 3600),
        (RatePeriod.DAY, 1, 86400),
    ],
)
def test_period_in_seconds(rate_period, rate_denominator, expected_seconds):
    config = QueueConfig(
        name="test_queue", rate_numerator=5, rate_denominator=rate_denominator, rate_period=rate_period
    )
    assert config.period_in_seconds() == expected_seconds


def test_no_rate_fields_means_not_rate_limited():
    config = QueueConfig(name="test_queue")
    assert not config.is_rate_limited()
    assert config.period_in_seconds() is None


def test_all_three_rate_fields_mean_rate_limited():
    config = QueueConfig(name="q", rate_numerator=5, rate_denominator=2, rate_period=RatePeriod.MINUTE)
    assert config.is_rate_limited()


@pytest.mark.parametrize(
    "fields",
    [
        {"rate_numerator": 5},
        {"rate_denominator": 1},
        {"rate_period": RatePeriod.MINUTE},
        {"rate_numerator": 5, "rate_denominator": 1},
        {"rate_numerator": 5, "rate_period": RatePeriod.MINUTE},
        {"rate_denominator": 1, "rate_period": RatePeriod.MINUTE},
    ],
)
def test_a_partial_rate_limit_is_rejected(fields):
    """Some fields set and others not was once silently 'no limit'; now it is an error."""
    with pytest.raises(ValidationError, match="all of rate_numerator, rate_denominator and rate_period"):
        QueueConfig(name="q", **fields)


@pytest.mark.parametrize("field", ["rate_numerator", "rate_denominator"])
def test_a_zero_rate_field_is_rejected(field):
    fields = {"rate_numerator": 5, "rate_denominator": 1, "rate_period": RatePeriod.MINUTE, field: 0}
    with pytest.raises(ValidationError):
        QueueConfig(name="q", **fields)


# ---------------------------------------------------------------------------
# max_concurrent
# ---------------------------------------------------------------------------


def test_max_concurrent_zero_is_accepted():
    """0 is a valid value -- it means unlimited, same as None (not "blocked")."""
    config = QueueConfig(name="test_queue", max_concurrent=0)
    assert config.max_concurrent == 0


def test_max_concurrent_negative_is_rejected():
    with pytest.raises(ValidationError):
        QueueConfig(name="test_queue", max_concurrent=-1)


# ---------------------------------------------------------------------------
# name
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("name", ["default", "heavy_jobs", "_internal", "shard_1", "A"])
def test_valid_queue_names_are_accepted(name):
    assert QueueConfig(name=name).name == name


@pytest.mark.parametrize(
    "name",
    [
        "priority-shard-a",  # hyphens: the common mistake, since queue names once allowed them
        "1_shard",  # leading digit
        "my.queue",  # dot
        "queue 1",  # space
        "",  # empty
        "qüeue",  # non-ascii
    ],
)
def test_invalid_queue_names_are_rejected(name):
    """A queue name must be nameable from a mermaid edge label -- see QUEUE_NAME_PATTERN."""
    with pytest.raises(ValidationError):
        QueueConfig(name=name)


def test_queue_name_error_names_the_hyphen_fix():
    """The message has to teach the fix: hyphens used to be legal in queue names."""
    with pytest.raises(ValidationError, match="underscores"):
        QueueConfig(name="priority-shard-a")
