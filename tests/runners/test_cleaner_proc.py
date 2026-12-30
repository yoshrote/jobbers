"""Unit tests for jobbers/runners/cleaner_proc.py."""

import dataclasses
import datetime as dt
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from jobbers.cleaner import CleanerOptions
from jobbers.runners.cleaner_proc import cleaner, parser, run

# ── cleaner ───────────────────────────────────────────────────────────────────


async def _options_for(*argv: str) -> CleanerOptions:
    """Run cleaner() on a parsed command line; return the options it ran the Cleaner with."""
    instance = MagicMock()
    instance.run = AsyncMock()
    with (
        patch("jobbers.db.init_state_manager", AsyncMock(return_value=MagicMock())),
        patch("jobbers.runners.cleaner_proc.Cleaner", return_value=instance) as cleaner_cls,
    ):
        await cleaner(parser.parse_args(list(argv)))
    cleaner_cls.assert_called_once()
    instance.run.assert_awaited_once()
    (options,) = instance.run.call_args.args
    return options


@pytest.mark.asyncio
async def test_no_flags_runs_a_pass_that_does_nothing():
    assert await _options_for() == CleanerOptions()


def test_every_option_has_a_flag():
    """CleanerOptions.from_args reads each option from the flag of the same name."""
    defaults = parser.parse_args([])
    for field in dataclasses.fields(CleanerOptions):
        assert hasattr(defaults, field.name), field.name


SECONDS = dt.timedelta(seconds=300)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("argv", "option", "value"),
    [
        (["--rate-limit-age", "300"], "rate_limit_age", SECONDS),
        (["--stale-time", "300"], "stale_time", SECONDS),
        (["--dlq-age", "300"], "dlq_age", SECONDS),
        (["--completed-task-age", "300"], "completed_task_age", SECONDS),
        (["--frozen-continuation-age", "300"], "frozen_continuation_age", SECONDS),
        (["--unclaimed-task-age", "300"], "unclaimed_task_age", SECONDS),
        (["--saga-write-age", "300"], "saga_write_age", SECONDS),
        (["--recover-orphaned-scheduled"], "recover_orphaned_scheduled", True),
        (["--drop-stale-indexes"], "drop_stale_indexes", True),
        (["--clean-orphaned-dlq"], "clean_orphaned_dlq", True),
        (["--sweep-in-progress-dag-runs"], "sweep_in_progress_dag_runs", True),
        (["--cancel-queued-tasks"], "cancel_queued_tasks", True),
        (["--clear-scheduled-and-dlq"], "clear_scheduled_and_dlq", True),
        (["--report-stranded-scheduled"], "report_stranded_scheduled", True),
    ],
)
async def test_each_flag_reaches_its_option(argv, option, value):
    options = await _options_for(*argv)
    assert options == dataclasses.replace(CleanerOptions(), **{option: value})


def test_cleaner_rejects_removed_queue_age_flags():
    """--min-queue-age / --max-queue-age are gone: they stranded queued tasks (see --cancel-queued-tasks)."""
    from jobbers.runners.cleaner_proc import parser

    for flag in ("--min-queue-age", "--max-queue-age"):
        with pytest.raises(SystemExit):
            parser.parse_args([flag, "0"])


# ── run() otel shutdown ───────────────────────────────────────────────────────


def test_run_calls_shutdown_otel_even_on_failure():
    """run() must flush/shut down otel providers even if run_until_complete() raises."""
    mock_loop = MagicMock()
    mock_loop.run_until_complete.side_effect = RuntimeError("boom")

    with (
        patch("sys.argv", ["jobbers_cleaner"]),
        patch("jobbers.runners.cleaner_proc.enable_otel"),
        patch("jobbers.runners.cleaner_proc.asyncio.get_event_loop", return_value=mock_loop),
        patch("jobbers.runners.cleaner_proc.shutdown_otel") as mock_shutdown,
        pytest.raises(RuntimeError, match="boom"),
    ):
        run()

    mock_shutdown.assert_called_once()
