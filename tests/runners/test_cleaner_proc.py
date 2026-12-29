"""Unit tests for jobbers/runners/cleaner_proc.py."""

import argparse
import datetime as dt
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from jobbers.runners.cleaner_proc import cleaner, run

# ── cleaner ───────────────────────────────────────────────────────────────────


def _make_args(**kwargs: object) -> argparse.Namespace:
    defaults = {
        "static_config": None,
        "rate_limit_age": None,
        "stale_time": None,
        "dlq_age": None,
        "completed_task_age": None,
        "recover_orphaned_scheduled": False,
        "drop_stale_indexes": False,
        "clean_orphaned_dlq": False,
        "sweep_in_progress_dag_runs": False,
        "cancel_queued_tasks": False,
        "clear_scheduled_and_dlq": False,
        "report_stranded_scheduled": False,
        "frozen_continuation_age": None,
        "unclaimed_task_age": None,
        "saga_write_age": None,
    }
    defaults.update(kwargs)
    return argparse.Namespace(**defaults)


@pytest.mark.asyncio
async def test_cleaner_calls_state_manager_clean():
    """cleaner() initializes state manager and calls clean() with the parsed args."""
    state_manager = MagicMock()
    state_manager.clean = AsyncMock()

    args = _make_args()

    with patch("jobbers.db.init_state_manager", return_value=state_manager):
        await cleaner(args)

    state_manager.clean.assert_called_once_with(
        rate_limit_age=None,
        stale_time=None,
        dlq_age=None,
        completed_task_age=None,
        recover_orphaned_scheduled=False,
        drop_stale_indexes=False,
        clean_orphaned_dlq=False,
        sweep_in_progress_dag_runs=False,
        cancel_queued_tasks=False,
        clear_scheduled_and_dlq=False,
        report_stranded_scheduled=False,
        frozen_continuation_age=None,
        unclaimed_task_age=None,
        saga_write_age=None,
    )


@pytest.mark.asyncio
async def test_cleaner_passes_rate_limit_age():
    state_manager = MagicMock()
    state_manager.clean = AsyncMock()
    age = dt.timedelta(seconds=3600)

    args = _make_args(rate_limit_age=age)

    with patch("jobbers.db.init_state_manager", return_value=state_manager):
        await cleaner(args)

    state_manager.clean.assert_called_once()
    _, kwargs = state_manager.clean.call_args
    assert kwargs["rate_limit_age"] == age


@pytest.mark.asyncio
async def test_cleaner_passes_stale_time():
    state_manager = MagicMock()
    state_manager.clean = AsyncMock()
    stale = dt.timedelta(seconds=120)

    args = _make_args(stale_time=stale)

    with patch("jobbers.db.init_state_manager", return_value=state_manager):
        await cleaner(args)

    _, kwargs = state_manager.clean.call_args
    assert kwargs["stale_time"] == stale


@pytest.mark.asyncio
async def test_cleaner_passes_dlq_age():
    state_manager = MagicMock()
    state_manager.clean = AsyncMock()
    age = dt.timedelta(days=7)

    args = _make_args(dlq_age=age)

    with patch("jobbers.db.init_state_manager", return_value=state_manager):
        await cleaner(args)

    _, kwargs = state_manager.clean.call_args
    assert kwargs["dlq_age"] == age


@pytest.mark.asyncio
async def test_cleaner_passes_completed_task_age():
    state_manager = MagicMock()
    state_manager.clean = AsyncMock()
    age = dt.timedelta(days=30)

    args = _make_args(completed_task_age=age)

    with patch("jobbers.db.init_state_manager", return_value=state_manager):
        await cleaner(args)

    _, kwargs = state_manager.clean.call_args
    assert kwargs["completed_task_age"] == age


@pytest.mark.asyncio
async def test_cleaner_passes_recover_orphaned_scheduled():
    state_manager = MagicMock()
    state_manager.clean = AsyncMock()

    args = _make_args(recover_orphaned_scheduled=True)

    with patch("jobbers.db.init_state_manager", return_value=state_manager):
        await cleaner(args)

    _, kwargs = state_manager.clean.call_args
    assert kwargs["recover_orphaned_scheduled"] is True


@pytest.mark.asyncio
async def test_cleaner_passes_drop_stale_indexes():
    state_manager = MagicMock()
    state_manager.clean = AsyncMock()

    args = _make_args(drop_stale_indexes=True)

    with patch("jobbers.db.init_state_manager", return_value=state_manager):
        await cleaner(args)

    _, kwargs = state_manager.clean.call_args
    assert kwargs["drop_stale_indexes"] is True


@pytest.mark.asyncio
async def test_cleaner_passes_clean_orphaned_dlq():
    state_manager = MagicMock()
    state_manager.clean = AsyncMock()

    args = _make_args(clean_orphaned_dlq=True)

    with patch("jobbers.db.init_state_manager", return_value=state_manager):
        await cleaner(args)

    _, kwargs = state_manager.clean.call_args
    assert kwargs["clean_orphaned_dlq"] is True


@pytest.mark.asyncio
async def test_cleaner_passes_sweep_in_progress_dag_runs():
    state_manager = MagicMock()
    state_manager.clean = AsyncMock()

    args = _make_args(sweep_in_progress_dag_runs=True)

    with patch("jobbers.db.init_state_manager", return_value=state_manager):
        await cleaner(args)

    _, kwargs = state_manager.clean.call_args
    assert kwargs["sweep_in_progress_dag_runs"] is True


@pytest.mark.asyncio
async def test_cleaner_passes_cancel_queued_tasks():
    state_manager = MagicMock()
    state_manager.clean = AsyncMock()

    args = _make_args(cancel_queued_tasks=True)

    with patch("jobbers.db.init_state_manager", return_value=state_manager):
        await cleaner(args)

    _, kwargs = state_manager.clean.call_args
    assert kwargs["cancel_queued_tasks"] is True


@pytest.mark.asyncio
async def test_cleaner_passes_clear_scheduled_and_dlq():
    state_manager = MagicMock()
    state_manager.clean = AsyncMock()

    args = _make_args(clear_scheduled_and_dlq=True)

    with patch("jobbers.db.init_state_manager", return_value=state_manager):
        await cleaner(args)

    _, kwargs = state_manager.clean.call_args
    assert kwargs["clear_scheduled_and_dlq"] is True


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


@pytest.mark.asyncio
async def test_cleaner_passes_report_stranded_scheduled():
    state_manager = MagicMock()
    state_manager.clean = AsyncMock()

    args = _make_args(report_stranded_scheduled=True)

    with patch("jobbers.db.init_state_manager", return_value=state_manager):
        await cleaner(args)

    _, kwargs = state_manager.clean.call_args
    assert kwargs["report_stranded_scheduled"] is True


@pytest.mark.asyncio
async def test_cleaner_passes_frozen_continuation_age():
    state_manager = MagicMock()
    state_manager.clean = AsyncMock()
    age = dt.timedelta(seconds=600)

    args = _make_args(frozen_continuation_age=age)

    with patch("jobbers.db.init_state_manager", return_value=state_manager):
        await cleaner(args)

    _, kwargs = state_manager.clean.call_args
    assert kwargs["frozen_continuation_age"] == age


def test_frozen_continuation_age_parses_seconds():
    from jobbers.runners.cleaner_proc import parser

    assert parser.parse_args(["--frozen-continuation-age", "600"]).frozen_continuation_age == dt.timedelta(
        seconds=600
    )


@pytest.mark.asyncio
async def test_cleaner_passes_unclaimed_task_age():
    state_manager = MagicMock()
    state_manager.clean = AsyncMock()
    age = dt.timedelta(seconds=300)

    with patch("jobbers.db.init_state_manager", return_value=state_manager):
        await cleaner(_make_args(unclaimed_task_age=age))

    _, kwargs = state_manager.clean.call_args
    assert kwargs["unclaimed_task_age"] == age


@pytest.mark.asyncio
async def test_cleaner_passes_saga_write_age():
    state_manager = MagicMock()
    state_manager.clean = AsyncMock()
    age = dt.timedelta(seconds=300)

    with patch("jobbers.db.init_state_manager", return_value=state_manager):
        await cleaner(_make_args(saga_write_age=age))

    _, kwargs = state_manager.clean.call_args
    assert kwargs["saga_write_age"] == age


def test_saga_write_age_parses_seconds():
    from jobbers.runners.cleaner_proc import parser

    assert parser.parse_args(["--saga-write-age", "300"]).saga_write_age == dt.timedelta(seconds=300)


def test_unclaimed_task_age_parses_seconds():
    from jobbers.runners.cleaner_proc import parser

    assert parser.parse_args(["--unclaimed-task-age", "300"]).unclaimed_task_age == dt.timedelta(seconds=300)
