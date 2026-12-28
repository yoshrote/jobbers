import asyncio
import contextlib
import datetime as dt
from typing import Annotated
from unittest.mock import ANY, AsyncMock, MagicMock, patch

import pytest
from ulid import ULID

from jobbers.adapters.redis import RedisTaskScheduler
from jobbers.models.dag import (
    DAGNode,
    DAGTaskSpec,
    DynamicFanOut,
    DynamicFanOutCallback,
    FanInCallback,
    FromParent,
    SimpleCallback,
    TaskResult,
)
from jobbers.models.task import Task, TaskStatus
from jobbers.models.task_config import BackoffStrategy, DeadLetterPolicy
from jobbers.models.task_shutdown_policy import TaskShutdownPolicy
from jobbers.registry import TaskConfig, register_task, reset_registry
from jobbers.state_manager import (
    CancelReason,
    StaleTaskCancelledError,
    StateManager,
    UserCancellationError,
)
from jobbers.task_processor import TaskProcessor, _spec_to_dag_node
from jobbers.utils.mermaid_dag import parse_mermaid_dag


@pytest.fixture(autouse=True)
def register_test_task():
    @register_task(name="test_task", version=1)
    def test_function():  # pragma: no cover
        pass

    yield

    reset_registry()


@pytest.mark.asyncio
async def test_task_processor_success():
    """Test that TaskProcessor successfully processes a task."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        parameters={"param1": "value1"},
        status=TaskStatus.SUBMITTED,
        queue="test_queue",
    )

    state_manager = _make_state_manager()
    task_function = AsyncMock(return_value=TaskResult(results={"result": "success"}))

    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        timeout=10,
        max_retries=3,
    )

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result_task = await processor.process(task)

    assert result_task.status == TaskStatus.COMPLETED
    assert result_task.results == {"result": "success"}
    # claimed (CAS from SUBMITTED) when starting; the CAS-guarded save_task_if_status when done
    state_manager.claim_task.assert_awaited_once_with(task)
    state_manager.task_state.save_task_if_status.assert_awaited_once_with(task, TaskStatus.STARTED)


@pytest.mark.asyncio
async def test_execution_time_metric_excludes_retry_backoff_wait():
    """
    Uses retried_at (start of the final attempt), not started_at (start of the very first attempt).

    Regression test: a retried task's recorded execution_time previously spanned every retry's
    backoff wait (completed_at - started_at), not just the attempt that actually finished.
    """
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        parameters={},
        status=TaskStatus.UNSUBMITTED,
        retry_attempt=0,
    )
    state_manager = _make_state_manager()
    failing_function = AsyncMock(side_effect=ValueError("boom"))
    failing_config = TaskConfig(
        name="test_task",
        version=1,
        function=failing_function,
        timeout=10,
        max_retries=3,
        expected_exceptions=(ValueError,),
    )

    with patch("jobbers.task_processor.get_task_config", return_value=failing_config):
        retried_task = await TaskProcessor(state_manager).process(task)

    assert retried_task.status == TaskStatus.SUBMITTED
    # Simulate a long backoff wait between the first (failed) attempt and the retry: a bug
    # using started_at instead of retried_at would show up as a huge (wrong) execution_time.
    retried_task.started_at = dt.datetime.now(dt.UTC) - dt.timedelta(hours=1)

    succeeding_function = AsyncMock(return_value=TaskResult(results={"ok": True}))
    succeeding_config = TaskConfig(
        name="test_task", version=1, function=succeeding_function, timeout=10, max_retries=3
    )
    with (
        patch("jobbers.task_processor.get_task_config", return_value=succeeding_config),
        patch("jobbers.task_processor.execution_time") as mock_execution_time,
    ):
        completed_task = await TaskProcessor(state_manager).process(retried_task)

    assert completed_task.status == TaskStatus.COMPLETED
    mock_execution_time.record.assert_called_once()
    recorded_ms = mock_execution_time.record.call_args[0][0]
    assert recorded_ms < 5000  # well under the ~1 hour backoff gap; only the 2nd attempt counted


@pytest.mark.asyncio
async def test_task_processor_dropped_task():
    """Test that TaskProcessor handles a dropped task."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="unknown_task",
        version=1,
        status=TaskStatus.UNSUBMITTED,
    )
    state_manager = _make_state_manager()

    with patch("jobbers.task_processor.get_task_config", return_value=None):
        processor = TaskProcessor(state_manager)
        result_task = await processor.process(task)

    assert result_task.status == TaskStatus.DROPPED
    assert result_task.completed_at is not None
    state_manager.claim_task.assert_awaited_once_with(task)


@pytest.mark.asyncio
async def test_task_processor_expected_exception_with_retry():
    """Test that TaskProcessor handles an expected exception."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        parameters={"param1": "value1"},
        status=TaskStatus.UNSUBMITTED,
        retry_attempt=0,
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(side_effect=ValueError("Expected error"))
    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        timeout=10,
        max_retries=3,
        expected_exceptions=(ValueError,),  # Specify expected exceptions for retry logic
    )

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result_task = await processor.process(task)

    assert result_task.status == TaskStatus.SUBMITTED
    assert result_task.retry_attempt == 1
    assert any("Expected error" in e for e in result_task.errors)
    # save_task called when starting; queue_retry_task called for immediate retry (no retry_delay)
    state_manager.claim_task.assert_awaited_once_with(task)
    state_manager.queue_retry_task.assert_called_once_with(task)


@pytest.mark.asyncio
async def test_task_processor_expected_exception_without_retry():
    """Test that TaskProcessor handles an expected exception."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        parameters={"param1": "value1"},
        status=TaskStatus.UNSUBMITTED,
        retry_attempt=0,
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(side_effect=ValueError("Expected error"))
    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        timeout=10,
        max_retries=0,
        expected_exceptions=(ValueError,),  # Specify expected exceptions for retry logic
    )

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result_task = await processor.process(task)

    assert result_task.status == TaskStatus.FAILED
    assert result_task.retry_attempt == 0
    assert any("Expected error" in e for e in result_task.errors)
    # save_task called when starting; fail_task called when failing
    state_manager.claim_task.assert_awaited_once_with(task)
    state_manager.fail_task.assert_called_once_with(task)


@pytest.mark.asyncio
async def test_task_processor_unexpected_exception():
    """Test that TaskProcessor handles an unexpected exception."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        parameters={"param1": "value1"},
        status=TaskStatus.UNSUBMITTED,
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(side_effect=RuntimeError("Unexpected error"))
    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        timeout=10,
        max_retries=3,
        expected_exceptions=(ValueError,),  # Specify expected exceptions for retry logic
    )

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result_task = await processor.process(task)

    assert result_task.status == TaskStatus.FAILED
    assert any("Unexpected error" in e for e in result_task.errors)
    # save_task called when starting; fail_task called when failing
    state_manager.claim_task.assert_awaited_once_with(task)
    state_manager.fail_task.assert_called_once_with(task)


@pytest.mark.asyncio
async def test_task_processor_timeout_with_retry():
    """Test that TaskProcessor handles a timeout exception."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        parameters={"param1": "value1"},
        status=TaskStatus.SUBMITTED,
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(side_effect=asyncio.TimeoutError)
    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        timeout=1,
        max_retries=3,
    )

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result_task = await processor.process(task)

    assert result_task.status == TaskStatus.SUBMITTED
    assert any("timed out" in e for e in result_task.errors)
    # save_task called when starting; queue_retry_task called for immediate retry (no retry_delay)
    state_manager.claim_task.assert_awaited_once_with(task)
    state_manager.queue_retry_task.assert_called_once_with(task)


@pytest.mark.asyncio
async def test_task_processor_timeout_without_retry():
    """Test that TaskProcessor handles a timeout exception."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        parameters={"param1": "value1"},
        status=TaskStatus.SUBMITTED,
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(side_effect=asyncio.TimeoutError)
    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        timeout=1,
        max_retries=0,  # No retries for this task
    )

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result_task = await processor.process(task)

    assert result_task.status == TaskStatus.FAILED
    assert result_task.completed_at is not None, "Failed tasks should have a completed_at timestamp"
    assert any("timed out" in e for e in result_task.errors)
    # save_task called when starting; fail_task called when failing
    state_manager.claim_task.assert_awaited_once_with(task)
    state_manager.fail_task.assert_called_once_with(task)


@pytest.mark.asyncio
async def test_task_processor_stalled():
    """Test that TaskProcessor handles a timeout exception."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        parameters={"param1": "value1"},
        status=TaskStatus.SUBMITTED,
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(side_effect=asyncio.CancelledError)
    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        timeout=1,
        max_retries=0,  # No retries for this task
    )

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        with pytest.raises(asyncio.CancelledError):
            await processor.process(task)

    # the task should have been updated via side effects
    assert task.status == TaskStatus.STALLED
    assert task.completed_at is not None, "Cancelled tasks should have a completed_at timestamp"
    # claimed when starting; saved again when handling cancellation
    state_manager.claim_task.assert_awaited_once_with(task)
    state_manager.save_task.assert_called_once_with(task)


@pytest.mark.asyncio
async def test_task_processor_stalled_with_stop_policy():
    """Test that TaskProcessor handles CancelledError with TaskShutdownPolicy.STOP."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        parameters={"param1": "value1"},
        status=TaskStatus.SUBMITTED,
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(side_effect=asyncio.CancelledError())

    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        timeout=10,
        max_retries=0,
        on_shutdown=TaskShutdownPolicy.STOP,
    )

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        with pytest.raises(asyncio.CancelledError):
            await processor.process(task)

    # Task should be marked as stalled due to STOP policy
    assert task.status == TaskStatus.STALLED
    assert task.completed_at is not None
    # claimed when starting; saved again when handling cancellation
    state_manager.claim_task.assert_awaited_once_with(task)
    state_manager.save_task.assert_called_once_with(task)


@pytest.mark.asyncio
async def test_task_processor_cancelled_with_resubmit_policy():
    """Test that TaskProcessor handles CancelledError with TaskShutdownPolicy.RESUBMIT."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        parameters={"param1": "value1"},
        status=TaskStatus.SUBMITTED,
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(side_effect=asyncio.CancelledError())

    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        timeout=10,
        max_retries=0,
        on_shutdown=TaskShutdownPolicy.RESUBMIT,
    )

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        with pytest.raises(asyncio.CancelledError):
            await processor.process(task)

    # Task should be marked SUBMITTED and re-enqueued due to RESUBMIT policy
    assert task.status == TaskStatus.SUBMITTED
    assert task.completed_at is None  # Should not be completed when resubmitted
    assert task.retry_attempt == 0  # resubmit-on-shutdown is not a retry
    # save_task called once when starting; requeue_task called when handling cancellation
    state_manager.claim_task.assert_awaited_once_with(task)
    state_manager.requeue_task.assert_called_once_with(task)


@pytest.mark.asyncio
async def test_task_processor_cancelled_with_continue_policy():
    """Test that TaskProcessor handles CancelledError with TaskShutdownPolicy.CONTINUE."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        parameters={"param1": "value1"},
        status=TaskStatus.SUBMITTED,
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(side_effect=asyncio.CancelledError())

    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        timeout=10,
        max_retries=0,
        on_shutdown=TaskShutdownPolicy.CONTINUE,
    )

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        with pytest.raises(asyncio.CancelledError):
            await processor.process(task)

    # With CONTINUE policy, shutdown() is a NOOP so task remains in STARTED state
    assert task.status == TaskStatus.STARTED  # Should remain as started (set before cancellation happened)
    assert task.completed_at is None  # Should not be completed for CONTINUE policy
    # claimed when starting; saved again when handling cancellation
    state_manager.claim_task.assert_awaited_once_with(task)
    state_manager.save_task.assert_called_once_with(task)


@pytest.mark.asyncio
async def test_task_processor_cancelled_with_continue_policy_uses_shield():
    """Test that TaskProcessor uses asyncio.shield() when TaskShutdownPolicy.CONTINUE is set."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        parameters={"param1": "value1"},
        status=TaskStatus.SUBMITTED,
    )
    state_manager = _make_state_manager()

    # Mock the task function to succeed
    task_function = AsyncMock(return_value=None)

    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        timeout=10,
        max_retries=0,
        on_shutdown=TaskShutdownPolicy.CONTINUE,
    )

    with (
        patch("jobbers.task_processor.get_task_config", return_value=task_config),
        patch("asyncio.shield", wraps=asyncio.shield) as mock_shield,
    ):
        processor = TaskProcessor(state_manager)
        result_task = await processor.process(task)

    # Verify that asyncio.shield was called when CONTINUE policy is used
    mock_shield.assert_called_once()

    # Task should complete successfully
    assert result_task.status == TaskStatus.COMPLETED

    # save_task called when starting; the CAS-guarded save_task_if_status when done
    state_manager.claim_task.assert_awaited_once_with(task)
    state_manager.task_state.save_task_if_status.assert_awaited_once_with(task, TaskStatus.STARTED)


@pytest.mark.asyncio
async def test_task_processor_cancelled_with_stop_policy_no_shield():
    """Test that TaskProcessor does NOT use asyncio.shield() when TaskShutdownPolicy.STOP is set."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        parameters={"param1": "value1"},
        status=TaskStatus.SUBMITTED,
    )
    state_manager = _make_state_manager()

    # Mock the task function to succeed
    task_function = AsyncMock(return_value=None)

    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        timeout=10,
        max_retries=0,
        on_shutdown=TaskShutdownPolicy.STOP,
    )

    with (
        patch("jobbers.task_processor.get_task_config", return_value=task_config),
        patch("asyncio.shield") as mock_shield,
    ):
        processor = TaskProcessor(state_manager)
        result_task = await processor.process(task)

    # Verify that asyncio.shield was NOT called when STOP policy is used
    mock_shield.assert_not_called()

    # Task should complete successfully
    assert result_task.status == TaskStatus.COMPLETED

    # save_task called when starting; the CAS-guarded save_task_if_status when done
    state_manager.claim_task.assert_awaited_once_with(task)
    state_manager.task_state.save_task_if_status.assert_awaited_once_with(task, TaskStatus.STARTED)


@pytest.mark.asyncio
async def test_task_processor_cancelled_with_resubmit_policy_no_shield():
    """Test that TaskProcessor does NOT use asyncio.shield() when TaskShutdownPolicy.RESUBMIT is set."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        parameters={"param1": "value1"},
        status=TaskStatus.SUBMITTED,
    )
    state_manager = _make_state_manager()

    # Mock the task function to succeed
    task_function = AsyncMock(return_value=None)

    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        timeout=10,
        max_retries=0,
        on_shutdown=TaskShutdownPolicy.RESUBMIT,
    )

    with (
        patch("jobbers.task_processor.get_task_config", return_value=task_config),
        patch("asyncio.shield") as mock_shield,
    ):
        processor = TaskProcessor(state_manager)
        result_task = await processor.process(task)

    # Verify that asyncio.shield was NOT called when RESUBMIT policy is used
    mock_shield.assert_not_called()

    # Task should complete successfully
    assert result_task.status == TaskStatus.COMPLETED

    # save_task called when starting; the CAS-guarded save_task_if_status when done
    state_manager.claim_task.assert_awaited_once_with(task)
    state_manager.task_state.save_task_if_status.assert_awaited_once_with(task, TaskStatus.STARTED)


# ── scheduled-retry tests (TaskScheduler present + retry_delay configured) ───


def _make_state_manager():
    """Return a mock StateManager whose retry_task mirrors the real SM behaviour."""
    state_manager = AsyncMock(spec=StateManager)
    state_manager.task_scheduler = AsyncMock(spec=RedisTaskScheduler)
    state_manager.task_state = AsyncMock()
    # Default to "not cancelling" so the post_process/_handle_retry DAG-cancellation
    # gates don't short-circuit tests that aren't exercising that feature.
    state_manager.is_dag_run_cancelling = AsyncMock(return_value=False)

    async def _schedule_retry_task(task: Task, run_at: dt.datetime) -> Task:
        return task

    async def _queue_retry_task(task: Task) -> Task:
        """Mimic StateManager.queue_retry_task: set SUBMITTED and requeue."""
        task.set_status(TaskStatus.SUBMITTED)
        return task

    state_manager.schedule_retry_task.side_effect = _schedule_retry_task
    state_manager.queue_retry_task.side_effect = _queue_retry_task
    return state_manager


def _retryable_config(backoff_strategy=BackoffStrategy.CONSTANT, max_retries=3):
    """Build a TaskConfig with retry_delay=5 for scheduled-retry tests."""

    async def task_function(**_):  # pragma: no cover
        pass

    return TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        timeout=10,
        max_retries=max_retries,
        retry_delay=5,
        backoff_strategy=backoff_strategy,
        expected_exceptions=(ValueError,),
    )


@pytest.mark.asyncio
async def test_expected_exception_scheduled_with_backoff():
    """With a scheduler + retry_delay, a retryable exception → SCHEDULED, not UNSUBMITTED."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.UNSUBMITTED,
        retry_attempt=0,
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(side_effect=ValueError("boom"))
    task_config = _retryable_config()
    task_config = task_config.model_copy(update={"function": task_function})
    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result = await processor.process(task)

    assert result.status == TaskStatus.SCHEDULED
    assert result.retry_attempt == 1
    state_manager.schedule_retry_task.assert_called_once_with(task, ANY)


@pytest.mark.asyncio
async def test_timeout_scheduled_with_backoff():
    """With a scheduler + retry_delay, a retryable timeout → SCHEDULED, not UNSUBMITTED."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        retry_attempt=0,
    )
    state_manager = _make_state_manager()

    task_function = AsyncMock(side_effect=asyncio.TimeoutError)
    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        timeout=1,
        max_retries=3,
        retry_delay=5,
        backoff_strategy=BackoffStrategy.CONSTANT,
    )
    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result = await processor.process(task)

    assert result.status == TaskStatus.SCHEDULED
    assert result.retry_attempt == 1
    state_manager.schedule_retry_task.assert_called_once_with(task, ANY)


@pytest.mark.asyncio
async def test_expected_exception_max_retries_fails_even_with_scheduler():
    """At max_retries, the task is FAILED regardless of whether a scheduler is present."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.UNSUBMITTED,
        retry_attempt=3,
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(side_effect=ValueError("boom"))
    task_config = _retryable_config(max_retries=3)
    task_config = task_config.model_copy(update={"function": task_function})
    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result = await processor.process(task)

    assert result.status == TaskStatus.FAILED
    assert result.retry_attempt == 3
    state_manager.fail_task.assert_called_once_with(task)
    state_manager.schedule_retry_task.assert_not_called()


# ── _handle_retry: DAG-cancellation gate ──────────────────────────────────────


@pytest.mark.asyncio
async def test_expected_exception_cancelled_instead_of_scheduled_when_dag_run_cancelling():
    """
    A retryable failure that would normally be SCHEDULED is CANCELLED instead when the DAG is cancelling.

    Cancellation wins over "retries remaining" -- see "Cancelling DAG runs" in docs/interacting-with-dags.md.
    """
    dag_run_id = ULID()
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        retry_attempt=0,
        dag_run_id=dag_run_id,
    )
    state_manager = _make_state_manager()
    state_manager.is_dag_run_cancelling = AsyncMock(return_value=True)
    task_function = AsyncMock(side_effect=ValueError("boom"))
    task_config = _retryable_config()  # has retry_delay=5 -> would normally schedule
    task_config = task_config.model_copy(update={"function": task_function})

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result = await processor.process(task)

    assert result.status == TaskStatus.CANCELLED
    state_manager.schedule_retry_task.assert_not_called()
    state_manager.queue_retry_task.assert_not_called()
    state_manager.fail_task.assert_not_called()
    state_manager.finalize_dag_run_task.assert_awaited_once_with(task)


@pytest.mark.asyncio
async def test_expected_exception_cancelled_instead_of_queued_when_dag_run_cancelling():
    """A retryable failure that would normally be re-queued immediately is CANCELLED instead when cancelling."""
    dag_run_id = ULID()
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        retry_attempt=0,
        dag_run_id=dag_run_id,
    )
    state_manager = _make_state_manager()
    state_manager.is_dag_run_cancelling = AsyncMock(return_value=True)
    task_function = AsyncMock(side_effect=ValueError("boom"))
    # No retry_delay -> would normally be an immediate requeue (queue_retry_task).
    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        timeout=10,
        max_retries=3,
        expected_exceptions=(ValueError,),
    )

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result = await processor.process(task)

    assert result.status == TaskStatus.CANCELLED
    state_manager.queue_retry_task.assert_not_called()
    state_manager.schedule_retry_task.assert_not_called()


@pytest.mark.asyncio
async def test_expected_exception_retries_normally_when_dag_run_not_cancelling():
    """Sanity check: an explicit is_dag_run_cancelling=False still retries normally (gate is a no-op)."""
    dag_run_id = ULID()
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        retry_attempt=0,
        dag_run_id=dag_run_id,
    )
    state_manager = _make_state_manager()
    state_manager.is_dag_run_cancelling = AsyncMock(return_value=False)
    task_function = AsyncMock(side_effect=ValueError("boom"))
    task_config = _retryable_config()
    task_config = task_config.model_copy(update={"function": task_function})

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result = await processor.process(task)

    assert result.status == TaskStatus.SCHEDULED
    state_manager.schedule_retry_task.assert_called_once_with(task, ANY)


@pytest.mark.asyncio
async def test_expected_exception_skips_cancelling_check_for_non_dag_task():
    """A standalone (non-DAG) task's retry path never calls is_dag_run_cancelling."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        retry_attempt=0,
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(side_effect=ValueError("boom"))
    task_config = _retryable_config()
    task_config = task_config.model_copy(update={"function": task_function})

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result = await processor.process(task)

    assert result.status == TaskStatus.SCHEDULED
    state_manager.is_dag_run_cancelling.assert_not_awaited()


@pytest.mark.asyncio
async def test_timeout_max_retries_fails_even_with_scheduler():
    """At max_retries, a timed-out task is FAILED regardless of scheduler."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        retry_attempt=3,
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(side_effect=asyncio.TimeoutError)
    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        timeout=1,
        max_retries=3,
        retry_delay=5,
        backoff_strategy=BackoffStrategy.CONSTANT,
    )
    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result = await processor.process(task)

    assert result.status == TaskStatus.FAILED
    assert result.completed_at is not None
    state_manager.fail_task.assert_called_once_with(task)
    state_manager.schedule_retry_task.assert_not_called()


# ── TaskGroup cleanup (monitor cancelled when process finishes) ───────────────


@pytest.mark.asyncio
async def test_run_cancels_monitor_when_process_succeeds():
    """When process() returns normally, the monitor task is cancelled and awaited."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        queue="test_queue",
    )
    state_manager = _make_state_manager()
    monitor_cancelled = asyncio.Event()

    async def slow_monitor(_task_id: str) -> None:
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            monitor_cancelled.set()
            raise

    state_manager.monitor_task_cancellation.side_effect = slow_monitor

    task_function = AsyncMock(return_value=None)
    task_config = TaskConfig(name="test_task", version=1, function=task_function, timeout=10)

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        await processor.run(task)

    assert monitor_cancelled.is_set(), "Monitor should be cancelled when process completes successfully"
    assert task.status == TaskStatus.COMPLETED


@pytest.mark.asyncio
async def test_run_cancels_monitor_when_process_fails():
    """When the task function raises (process() returns with FAILED status), the monitor is cancelled."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        queue="test_queue",
    )
    state_manager = _make_state_manager()
    monitor_cancelled = asyncio.Event()

    async def slow_monitor(_task_id: str) -> None:
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            monitor_cancelled.set()
            raise

    state_manager.monitor_task_cancellation.side_effect = slow_monitor

    task_function = AsyncMock(side_effect=RuntimeError("boom"))
    task_config = TaskConfig(name="test_task", version=1, function=task_function, timeout=10, max_retries=0)

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        await processor.run(task)

    assert monitor_cancelled.is_set(), "Monitor should be cancelled when process completes with a failure"
    assert task.status == TaskStatus.FAILED


# ── event-based cancellation ──────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_task_processor_run_exits_early_on_cancel_signal():
    """
    TaskProcessor.run exits cleanly when a cancel signal is delivered to the monitor.

    Sequence:
    1. monitor raises UserCancellationError → handle_user_cancelled_task sets CANCELLED.
    2. TaskGroup cancels process → CancelledError caught, but status is already CANCELLED so
       handle_system_cancelled_task is skipped; process() returns cleanly.
    3. TaskGroup raises ExceptionGroup([UserCancellationError]) → run() catches and suppresses it.
    run() returns normally (no exception); the task status is CANCELLED.
    """
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        parameters={},
        status=TaskStatus.SUBMITTED,
        queue="test_queue",
    )

    task_started = asyncio.Event()

    async def slow_task():
        task_started.set()
        await asyncio.sleep(30)  # long-running; will be cancelled before this finishes
        return {}  # pragma: no cover

    task_config = TaskConfig(name="test_task", version=1, function=slow_task, timeout=60)
    state_manager = _make_state_manager()

    async def event_monitor(_task_id: ULID) -> None:
        await task_started.wait()
        raise UserCancellationError(str(_task_id))

    state_manager.monitor_task_cancellation.side_effect = event_monitor

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        # run() catches the ExceptionGroup([UserCancellationError]) raised by the
        # TaskGroup and exits cleanly — no exception should propagate here.
        await processor.run(task)

    assert task.status == TaskStatus.CANCELLED
    # Claimed once when started (claim_task), and saved via the CAS-guarded
    # save_task_if_status when the user cancellation was handled.
    state_manager.claim_task.assert_awaited_once_with(task)
    assert state_manager.task_state.save_task_if_status.await_count >= 1


@pytest.mark.asyncio
async def test_process_does_not_overwrite_cancelled_status_on_system_cancel():
    """
    process() skips handle_system_cancelled_task when status is already CANCELLED.

    This prevents the TaskGroup-injected CancelledError (a side-effect of user cancellation)
    from overwriting CANCELLED with STALLED.
    """
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        parameters={},
        status=TaskStatus.SUBMITTED,
        queue="test_queue",
    )
    state_manager = _make_state_manager()

    async def cancel_immediately() -> dict[str, object]:
        # Simulate handle_user_cancelled_task having set status before CancelledError propagates
        task.set_status(TaskStatus.CANCELLED)
        raise asyncio.CancelledError()

    task_config = TaskConfig(name="test_task", version=1, function=cancel_immediately, timeout=60)

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        with patch.object(processor, "handle_system_cancelled_task", new_callable=AsyncMock) as mock_sys:
            await processor.process(task)

    mock_sys.assert_not_called()
    assert task.status == TaskStatus.CANCELLED


@pytest.mark.asyncio
async def test_process_skips_system_cancel_when_cancel_reason_is_stale():
    """
    process() skips handle_system_cancelled_task when the cancel reason is STALE.

    The Cleaner's STALLED write is already authoritative -- nothing should be persisted
    for a task aborted locally because it was marked stale.
    """
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        parameters={},
        status=TaskStatus.SUBMITTED,
        queue="test_queue",
    )
    state_manager = _make_state_manager()
    state_manager.cancel_reason = MagicMock(return_value=CancelReason.STALE)

    async def cancel_immediately() -> dict[str, object]:
        raise asyncio.CancelledError()

    task_config = TaskConfig(name="test_task", version=1, function=cancel_immediately, timeout=60)

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        with patch.object(processor, "handle_system_cancelled_task", new_callable=AsyncMock) as mock_sys:
            await processor.process(task)

    mock_sys.assert_not_called()
    # Nothing in the stale path touches local status: it stays whatever it was locally.
    assert task.status == TaskStatus.STARTED


# ── _handle_dynamic_fanout ────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_handle_dynamic_fanout_submits_children_and_presaves_collector():
    """Normal fan-out: each arm gets its own scope, the collector is pre-saved and recorded."""
    dag_run_id = ULID()
    parent = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="dispatcher",
        version=1,
        status=TaskStatus.COMPLETED,
        queue="default",
        dag_run_id=dag_run_id,
    )
    c1 = DAGNode("worker_a")
    c2 = DAGNode("worker_b")
    collector = DAGNode("aggregator")
    fanout = DynamicFanOut(arms=[c1, c2], collector=collector)

    state_manager = _make_state_manager()
    state_manager.init_fan_in = AsyncMock()
    state_manager.save_task = AsyncMock()
    state_manager.submit_task = AsyncMock()
    state_manager.get_queue_config = AsyncMock(return_value=None)

    processor = TaskProcessor(state_manager)
    await processor._handle_dynamic_fanout(parent, fanout)

    # Everything goes in one dispatch_fanout call (one transaction on an atomic backend).
    state_manager.dispatch_fanout.assert_awaited_once()
    (run_id,) = state_manager.dispatch_fanout.call_args.args
    dispatch = state_manager.dispatch_fanout.call_args.kwargs
    assert run_id == dag_run_id
    # No fan-in set for the collector: it waits on the arm instances, not on task ids.
    assert dispatch["fan_ins"] == {}
    saved_task = dispatch["collector"]
    assert saved_task.id == collector.id
    assert saved_task.dag_run_id == dag_run_id
    assert saved_task.scope_id == parent.scope_id

    # One scope per arm, in item order, recorded against the fan-out (= the collector's id).
    fanout_init = dispatch["fanout"]
    assert fanout_init.fanout_id == collector.id
    assert fanout_init.registrant == parent.id
    assert [i.root_task_id for i in fanout_init.instances] == [c1.id, c2.id]
    assert [i.item_index for i in fanout_init.instances] == [0, 1]

    # Arms submitted in the same call, each in its own scope.
    state_manager.submit_task.assert_not_awaited()
    child_tasks = dispatch["arms"]
    assert [ct.id for ct in child_tasks] == [c1.id, c2.id]
    assert [ct.scope_id for ct in child_tasks] == [i.scope_id for i in fanout_init.instances]
    assert len({ct.scope_id for ct in child_tasks}) == 2
    for ct in child_tasks:
        assert ct.parent_ids == [parent.id]
        assert ct.dag_run_id == dag_run_id


@pytest.mark.asyncio
async def test_handle_dynamic_fanout_no_children_submits_collector_immediately():
    """Degenerate fan-out with no arms submits the collector as the dispatcher's successor."""
    dag_run_id = ULID()
    parent = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="dispatcher",
        version=1,
        status=TaskStatus.COMPLETED,
        queue="default",
        dag_run_id=dag_run_id,
    )
    collector = DAGNode("aggregator")
    fanout = DynamicFanOut(arms=[], collector=collector)

    state_manager = _make_state_manager()
    state_manager.init_fan_in = AsyncMock()

    processor = TaskProcessor(state_manager)
    await processor._handle_dynamic_fanout(parent, fanout)

    state_manager.init_fan_in.assert_not_called()
    state_manager.init_fanout.assert_not_awaited()
    state_manager.submit_in_scope.assert_awaited_once()
    (submitted,) = state_manager.submit_in_scope.call_args.args[0]
    assert submitted.id == collector.id
    assert submitted.dag_run_id == dag_run_id
    assert state_manager.submit_in_scope.call_args.kwargs == {"registrant": parent.id, "only_new": False}


@pytest.mark.asyncio
async def test_handle_dynamic_fanout_multi_step_arms_are_not_wired_to_the_collector():
    """
    A multi-step arm needs no wiring to the collector: its scope tracks it.

    The arm's last step carries no FanInCallback; whatever the arm runs, the collector
    is submitted when its scope has no pending work left.
    """
    dag_run_id = ULID()
    parent = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="dispatcher",
        version=1,
        status=TaskStatus.COMPLETED,
        queue="default",
        dag_run_id=dag_run_id,
    )
    root_a = DAGNode("root_a")
    step_a = DAGNode("step_a")
    root_a.then(step_a)
    root_b = DAGNode("root_b")
    collector = DAGNode("aggregator")
    fanout = DynamicFanOut(arms=[root_a, root_b], collector=collector)

    state_manager = _make_state_manager()
    state_manager.init_fan_in = AsyncMock()
    state_manager.save_task = AsyncMock()
    state_manager.get_queue_config = AsyncMock(return_value=None)

    processor = TaskProcessor(state_manager)
    await processor._handle_dynamic_fanout(parent, fanout)

    dispatch = state_manager.dispatch_fanout.call_args.kwargs
    assert dispatch["fan_ins"] == {}
    arm_tasks = {t.id: t for t in dispatch["arms"]}
    assert set(arm_tasks) == {root_a.id, root_b.id}
    (chain,) = arm_tasks[root_a.id].dag_callbacks
    assert isinstance(chain, SimpleCallback)
    assert chain.task.id == step_a.id
    assert chain.task.dag_callbacks == []
    assert arm_tasks[root_b.id].dag_callbacks == []


@pytest.mark.asyncio
async def test_handle_dynamic_fanout_arm_with_static_diamond_inits_its_join():
    """A static diamond inside an arm keeps its own join; the collector has none."""
    dag_run_id = ULID()
    parent = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="dispatcher",
        version=1,
        status=TaskStatus.COMPLETED,
        queue="default",
        dag_run_id=dag_run_id,
    )
    # arm_A: arm_root → (b1, b2) → merge_node   (static diamond within the arm)
    arm_root = DAGNode("arm_root")
    b1 = DAGNode("branch_1")
    b2 = DAGNode("branch_2")
    merge_node = DAGNode("merge_node")
    arm_root.then(b1, b2)
    DAGNode.merge(b1, b2, into=merge_node)
    arm_b = DAGNode("arm_b")
    collector = DAGNode("collector")
    fanout = DynamicFanOut(arms=[arm_root, arm_b], collector=collector)

    state_manager = _make_state_manager()
    state_manager.init_fan_in = AsyncMock()
    state_manager.save_task = AsyncMock()
    state_manager.get_queue_config = AsyncMock(return_value=None)

    processor = TaskProcessor(state_manager)
    await processor._handle_dynamic_fanout(parent, fanout)

    inner_key = f"dag:fan-in:{merge_node.id}"
    dispatch = state_manager.dispatch_fanout.call_args.kwargs
    assert dispatch["fan_ins"] == {inner_key: {b1.id, b2.id}}
    assert state_manager.dispatch_fanout.call_args.args == (dag_run_id,)

    arm_tasks = {t.id: t for t in dispatch["arms"]}
    assert set(arm_tasks) == {arm_root.id, arm_b.id}
    b1_spec = next(
        cb.task
        for cb in arm_tasks[arm_root.id].dag_callbacks
        if isinstance(cb, SimpleCallback) and cb.task.id == b1.id
    )
    (inner_cb,) = [cb for cb in b1_spec.dag_callbacks if isinstance(cb, FanInCallback)]
    assert inner_cb.fan_in_key == inner_key
    assert inner_cb.task.id == merge_node.id
    assert inner_cb.task.dag_callbacks == []  # the merge node is the arm's last step


@pytest.mark.asyncio
async def test_handle_declarative_fanout_arm_with_internal_fan_in_inits_its_join():
    """
    A mermaid-parsed dispatcher whose arm itself contains a diamond wires up correctly end to end.

    Round-trip regression: parse_mermaid_dag's arm-internal fan-in wiring
    (mermaid_dag.py's arm_fan_in_collectors branch) only matters once the resulting
    spec is rebuilt into a live DAGNode tree by _spec_to_dag_node when the arm
    actually dispatches -- this is the only test exercising both halves together,
    using a real parsed DynamicFanOutCallback rather than one built by hand.
    """
    text = """
    flowchart TD
        A["dispatch"]
        B["arm_root"]
        C["branch_1"]
        D["branch_2"]
        E["arm_merge"]
        G["arm_terminal"]
        F["collector"]
        A ==> B
        B --> C
        B --> D
        C --> E
        D --> E
        E --> G
        G --o F
    """
    roots = parse_mermaid_dag(text)
    fanout_cb = roots[0].to_spec().dag_callbacks[0]
    assert isinstance(fanout_cb, DynamicFanOutCallback)

    dag_run_id = ULID()
    parent = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="dispatch",
        version=1,
        status=TaskStatus.COMPLETED,
        queue="default",
        dag_run_id=dag_run_id,
        results={"items": [{}]},
    )

    state_manager = _make_state_manager()
    state_manager.init_fan_in = AsyncMock()
    state_manager.save_task = AsyncMock()
    state_manager.submit_tasks_batch = AsyncMock()
    state_manager.get_queue_config = AsyncMock(return_value=None)

    processor = TaskProcessor(state_manager)
    await processor._handle_declarative_fanout(parent, fanout_cb)

    # One fan-in set: the arm-internal diamond (arm_merge). The collector has none;
    # it waits on the arm's scope.
    dispatch = state_manager.dispatch_fanout.call_args.kwargs
    assert state_manager.dispatch_fanout.call_args.args == (dag_run_id,)
    assert len(dispatch["fan_ins"]) == 1

    submitted_arms = dispatch["arms"]
    assert len(submitted_arms) == 1
    arm_root_task = submitted_arms[0]

    # _spec_to_dag_node must have rebuilt: arm_root -> SimpleCallback(branch_1, branch_2)
    branch_cbs = {c.task.name: c for c in arm_root_task.dag_callbacks if isinstance(c, SimpleCallback)}
    assert set(branch_cbs) == {"branch_1", "branch_2"}

    # ...each branch -> FanInCallback sharing one key into arm_merge...
    b1_fan_in = next(c for c in branch_cbs["branch_1"].task.dag_callbacks if isinstance(c, FanInCallback))
    b2_fan_in = next(c for c in branch_cbs["branch_2"].task.dag_callbacks if isinstance(c, FanInCallback))
    assert b1_fan_in.fan_in_key == b2_fan_in.fan_in_key
    assert b1_fan_in.task.name == "arm_merge"
    assert b1_fan_in.fan_in_key in dispatch["fan_ins"]

    # ...and arm_merge -> arm_terminal, chaining onward to the fan-out boundary.
    merge_spec = b1_fan_in.task
    assert len(merge_spec.dag_callbacks) == 1
    assert isinstance(merge_spec.dag_callbacks[0], SimpleCallback)
    assert merge_spec.dag_callbacks[0].task.name == "arm_terminal"


# ── declarative fan-out / _spec_to_dag_node (nested fan-out) ─────────────────


def test_spec_to_dag_node_preserves_nested_dynamic_fanout_callback():
    """
    _spec_to_dag_node must reattach a DynamicFanOutCallback found on a spec node.

    Regression test: nested declarative fan-outs (a mermaid arm task that is itself
    a dispatcher) were previously lost when _handle_declarative_fanout rebuilt a
    DAGNode tree from the stored DAGTaskSpec — the rebuilt arm task's dag_callbacks
    no longer contained the inner DynamicFanOutCallback, so the nested fan-out never
    fired when that arm task actually executed.
    """
    arm_spec = DAGTaskSpec(id=ULID(), name="inner_arm", queue="default", version=1, parameters={})
    collector_spec = DAGTaskSpec(id=ULID(), name="inner_collector", queue="default", version=1, parameters={})
    inner_fanout_cb = DynamicFanOutCallback(arm_root=arm_spec, collector=collector_spec)

    dispatcher_spec = DAGTaskSpec(
        id=ULID(),
        name="dispatcher",
        queue="default",
        version=1,
        parameters={},
        dag_callbacks=[inner_fanout_cb],
    )

    node = _spec_to_dag_node(dispatcher_spec)
    task = node.to_task()

    fanout_cbs = [cb for cb in task.dag_callbacks if isinstance(cb, DynamicFanOutCallback)]
    assert len(fanout_cbs) == 1
    assert fanout_cbs[0].arm_root.name == "inner_arm"
    assert fanout_cbs[0].collector.name == "inner_collector"


@pytest.mark.asyncio
async def test_handle_declarative_fanout_preserves_nested_dispatch_on_arm_task():
    """
    An arm task that is itself a nested dispatcher keeps its own DynamicFanOutCallback.

    End-to-end regression test for the canonical nested-fanout mermaid example
    (A ==> B; B ==> R; R --o D; D --o C): when outer dispatcher A completes and
    _handle_declarative_fanout rebuilds/submits arm B, B's submitted task must still
    carry the inner DynamicFanOutCallback — otherwise B's own dispatch to R/D is
    silently dropped when B executes.
    """
    dag_run_id = ULID()
    parent = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="outer_dispatcher",
        version=1,
        status=TaskStatus.COMPLETED,
        queue="default",
        dag_run_id=dag_run_id,
        results={"items": [{}]},
    )

    inner_arm_spec = DAGTaskSpec(id=ULID(), name="inner_worker", queue="default", version=1, parameters={})
    inner_collector_spec = DAGTaskSpec(
        id=ULID(), name="inner_collector", queue="default", version=1, parameters={}
    )
    inner_fanout_cb = DynamicFanOutCallback(arm_root=inner_arm_spec, collector=inner_collector_spec)

    # The outer arm template ("process_batch") is itself a nested dispatcher.
    outer_arm_root = DAGTaskSpec(
        id=ULID(),
        name="process_batch",
        queue="default",
        version=1,
        parameters={},
        dag_callbacks=[inner_fanout_cb],
    )
    outer_collector_spec = DAGTaskSpec(
        id=ULID(), name="aggregate_all", queue="default", version=1, parameters={}
    )
    outer_cb = DynamicFanOutCallback(arm_root=outer_arm_root, collector=outer_collector_spec)

    state_manager = _make_state_manager()
    state_manager.init_fan_in = AsyncMock()
    state_manager.save_task = AsyncMock()
    state_manager.submit_tasks_batch = AsyncMock()
    state_manager.get_queue_config = AsyncMock(return_value=None)

    processor = TaskProcessor(state_manager)
    await processor._handle_declarative_fanout(parent, outer_cb)

    state_manager.dispatch_fanout.assert_awaited_once()
    submitted_arms = state_manager.dispatch_fanout.call_args.kwargs["arms"]
    assert len(submitted_arms) == 1
    arm_task = submitted_arms[0]
    nested_cbs = [cb for cb in arm_task.dag_callbacks if isinstance(cb, DynamicFanOutCallback)]
    assert len(nested_cbs) == 1, "the arm task must still carry its own nested DynamicFanOutCallback"
    assert nested_cbs[0].arm_root.name == "inner_worker"


@pytest.mark.asyncio
async def test_process_injects_resolved_dependency_into_task_kwargs():
    """
    A Depends()-annotated task parameter receives the DependencyResolver's resolved value.

    di.py's DependencyResolver is thoroughly unit-tested in isolation; this covers the
    separate step of actually mapping a resolved dependency into the running task's
    kwargs (the loop in process() that checks `isinstance(meta, _Depends)`), which no
    existing task_processor test exercises.
    """
    from jobbers.utils.di import Depends, inspect_task_dependencies

    def get_greeting() -> str:
        return "hello"

    captured: dict[str, object] = {}

    async def task_function(greeting: Annotated[str, Depends(get_greeting)]) -> None:
        captured["greeting"] = greeting

    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        dependency_graph=inspect_task_dependencies(task_function),
        timeout=10,
    )
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        queue="default",
    )
    state_manager = _make_state_manager()

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result = await processor.process(task)

    assert captured["greeting"] == "hello"
    assert result.status == TaskStatus.COMPLETED


@pytest.mark.asyncio
async def test_task_processor_stores_task_result_on_success():
    """TaskProcessor stores results from a TaskResult return value."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        queue="default",
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(return_value=TaskResult(results={"answer": 42}))
    task_config = TaskConfig(name="test_task", version=1, function=task_function, timeout=10)

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result = await processor.process(task)

    assert result.results == {"answer": 42}
    assert result.status == TaskStatus.COMPLETED


@pytest.mark.asyncio
async def test_monitor_task_cancellation_calls_handle_user_cancelled_task():
    # StateManager raises UserCancellationError directly — not inside a TaskGroup,
    # so it never arrives wrapped in an ExceptionGroup. The except clause in
    # TaskProcessor.monitor_task_cancellation must match UserCancellationError,
    # not ExceptionGroup, otherwise handle_user_cancelled_task is never called.
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        parameters={},
        status=TaskStatus.SUBMITTED,
        queue="test_queue",
    )
    state_manager = _make_state_manager()
    state_manager.monitor_task_cancellation.side_effect = UserCancellationError("cancelled")

    processor = TaskProcessor(state_manager)
    with patch.object(processor, "handle_user_cancelled_task", new_callable=AsyncMock) as mock_handle:
        with pytest.raises((UserCancellationError, ExceptionGroup)):
            await processor.monitor_task_cancellation(task)

    mock_handle.assert_called_once_with(task)


@pytest.mark.asyncio
async def test_monitor_task_cancellation_reraises_stale_error_without_handling():
    """
    monitor_task_cancellation re-raises StaleTaskCancelledError without calling any handler.

    Unlike UserCancellationError, there's nothing to persist -- the Cleaner's STALLED
    write is already authoritative.
    """
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        parameters={},
        status=TaskStatus.SUBMITTED,
        queue="test_queue",
    )
    state_manager = _make_state_manager()
    state_manager.monitor_task_cancellation.side_effect = StaleTaskCancelledError("stale")

    processor = TaskProcessor(state_manager)
    with (
        patch.object(processor, "handle_user_cancelled_task", new_callable=AsyncMock) as mock_user,
        patch.object(processor, "handle_system_cancelled_task", new_callable=AsyncMock) as mock_sys,
    ):
        with pytest.raises((StaleTaskCancelledError, ExceptionGroup)):
            await processor.monitor_task_cancellation(task)

    mock_user.assert_not_called()
    mock_sys.assert_not_called()


# ── post_process with dag_callbacks ──────────────────────────────────────────


@pytest.mark.asyncio
async def test_post_process_triggers_dag_callbacks():
    """post_process submits callbacks produced by generate_callbacks when has_callbacks() is True."""
    # Build a parent task with a SimpleCallback so has_callbacks() → True
    child_spec = DAGTaskSpec(name="child_task", queue="default")
    parent = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.COMPLETED,
        queue="default",
        dag_callbacks=[SimpleCallback(task=child_spec)],
    )

    state_manager = _make_state_manager()

    mock_ta = AsyncMock()
    mock_ta.fan_in_complete.return_value = 0
    mock_ta.get_fan_in_members.return_value = []
    state_manager.task_state = mock_ta

    processor = TaskProcessor(state_manager)
    await processor.post_process(parent)

    # Exactly one child task should have been submitted (one SimpleCallback)
    state_manager.submit_in_scope.assert_awaited_once()
    submitted = state_manager.submit_in_scope.call_args[0][0][0]
    assert submitted.name == child_spec.name
    assert state_manager.submit_in_scope.call_args.kwargs == {"registrant": parent.id, "only_new": False}


@pytest.mark.asyncio
async def test_post_process_skipped_when_dag_run_cancelling():
    """post_process spawns no descendants when the task's DAG run is marked cancelling."""
    dag_run_id = ULID()
    child_spec = DAGTaskSpec(name="child_task", queue="default")
    parent = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.COMPLETED,
        queue="default",
        dag_run_id=dag_run_id,
        dag_callbacks=[SimpleCallback(task=child_spec)],
    )
    state_manager = _make_state_manager()
    state_manager.is_dag_run_cancelling = AsyncMock(return_value=True)

    processor = TaskProcessor(state_manager)
    await processor.post_process(parent)

    state_manager.submit_in_scope.assert_not_awaited()


@pytest.mark.asyncio
async def test_post_process_skips_cancelling_check_for_non_dag_task():
    """A standalone (non-DAG) task's post_process never calls is_dag_run_cancelling."""
    child_spec = DAGTaskSpec(name="child_task", queue="default")
    parent = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.COMPLETED,
        queue="default",
        dag_callbacks=[SimpleCallback(task=child_spec)],
    )
    state_manager = _make_state_manager()

    processor = TaskProcessor(state_manager)
    await processor.post_process(parent)

    state_manager.is_dag_run_cancelling.assert_not_awaited()
    state_manager.submit_in_scope.assert_awaited_once()
    assert state_manager.submit_in_scope.call_args.kwargs == {"registrant": parent.id, "only_new": False}


@pytest.mark.asyncio
async def test_process_completed_task_records_post_process_failure_without_raising():
    """A post_process failure marks the task CONTINUATION_FAILED, keeps its results, and does not propagate."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        parameters={},
        status=TaskStatus.SUBMITTED,
        queue="test_queue",
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(return_value=TaskResult(results={"answer": 42}))
    task_config = TaskConfig(name="test_task", version=1, function=task_function, timeout=10)

    with (
        patch("jobbers.task_processor.get_task_config", return_value=task_config),
        patch("jobbers.task_processor.post_process_failures") as mock_counter,
    ):
        processor = TaskProcessor(state_manager)
        with patch.object(processor, "post_process", AsyncMock(side_effect=RuntimeError("boom"))):
            result_task = await processor.process(task)  # must not raise

    assert result_task.status == TaskStatus.CONTINUATION_FAILED
    assert result_task.continuation_pending is True
    assert result_task.results == {"answer": 42}
    assert any("post_process failed" in e and "boom" in e for e in result_task.errors)
    state_manager.fail_continuation.assert_awaited_once_with(result_task, expected=TaskStatus.COMPLETED)
    mock_counter.add.assert_called_once()


@pytest.mark.asyncio
async def test_post_process_with_dynamic_fanout_calls_handle_dynamic_fanout():
    """post_process delegates to _handle_dynamic_fanout when a DynamicFanOut is passed."""
    parent = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.COMPLETED,
        queue="default",
    )
    fanout = DynamicFanOut(arms=[DAGNode("child")], collector=DAGNode("collect"))

    state_manager = _make_state_manager()
    processor = TaskProcessor(state_manager)

    with patch.object(processor, "_handle_dynamic_fanout", new_callable=AsyncMock) as mock_fanout:
        await processor.post_process(parent, dynamic_fanout=fanout)

    mock_fanout.assert_awaited_once_with(parent, fanout, redo=False)


@pytest.mark.asyncio
async def test_task_result_parent_ids_copied_to_task():
    """When a TaskResult carries parent_ids, processor copies them onto the task."""
    parent_id = ULID()
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        queue="default",
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(return_value=TaskResult(results={}, parent_ids=[parent_id]))
    task_config = TaskConfig(name="test_task", version=1, function=task_function, timeout=10)

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result = await processor.process(task)

    assert result.parent_ids == [parent_id]


@pytest.mark.asyncio
async def test_task_processor_stores_plain_dict_result():
    """Returning a plain dict saves the result data (not discarded as empty dict)."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        queue="default",
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(return_value={"rows": 42})
    task_config = TaskConfig(name="test_task", version=1, function=task_function, timeout=10)

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result = await processor.process(task)

    assert result.results == {"rows": 42}
    assert result.status == TaskStatus.COMPLETED


@pytest.mark.asyncio
async def test_task_processor_plain_dict_deduplicates_parent_ids():
    """Returning a plain dict deduplicates any existing parent_ids on the task."""
    parent_id = ULID()
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        queue="default",
        parent_ids=[parent_id, parent_id],
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(return_value={"ok": True})
    task_config = TaskConfig(name="test_task", version=1, function=task_function, timeout=10)

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result = await processor.process(task)

    assert result.parent_ids == [parent_id]


@pytest.mark.asyncio
async def test_task_processor_none_result_stores_empty_dict():
    """Returning None is valid and stores an empty results dict."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        queue="default",
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(return_value=None)
    task_config = TaskConfig(name="test_task", version=1, function=task_function, timeout=10)

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result = await processor.process(task)

    assert result.results == {}
    assert result.status == TaskStatus.COMPLETED


@pytest.mark.asyncio
async def test_end_to_end_latency_recorded_when_submitted_at_set():
    """end_to_end_latency metric is recorded when task has submitted_at and completed_at."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        queue="default",
        submitted_at=dt.datetime(2024, 1, 1, tzinfo=dt.UTC),
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(return_value=TaskResult(results={}))
    task_config = TaskConfig(name="test_task", version=1, function=task_function, timeout=10)

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result = await processor.process(task)

    assert result.status == TaskStatus.COMPLETED
    assert result.submitted_at is not None
    assert result.completed_at is not None


# ── run() re-raises non-UserCancellationError ─────────────────────────────────


@pytest.mark.asyncio
async def test_run_reraises_non_user_cancellation_error():
    """run() re-raises exceptions from process() that are not UserCancellationError."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        queue="default",
    )
    state_manager = _make_state_manager()

    processor = TaskProcessor(state_manager)

    boom = RuntimeError("unexpected failure")

    async def failing_process(_task):
        raise boom

    with patch.object(processor, "process", side_effect=failing_process):
        with pytest.raises((RuntimeError, ExceptionGroup)):
            await processor.run(task)


@pytest.mark.asyncio
async def test_run_treats_stale_task_cancelled_error_as_clean_exit():
    """run() suppresses StaleTaskCancelledError from monitor_task_cancellation, same as UserCancellationError."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        queue="default",
    )
    state_manager = _make_state_manager()

    task_started = asyncio.Event()

    async def slow_task():
        task_started.set()
        await asyncio.sleep(30)
        return {}  # pragma: no cover

    task_config = TaskConfig(name="test_task", version=1, function=slow_task, timeout=60)

    async def stale_monitor(_task):
        await task_started.wait()
        raise StaleTaskCancelledError(str(_task.id))

    with (
        patch("jobbers.task_processor.get_task_config", return_value=task_config),
        patch.object(TaskProcessor, "monitor_task_cancellation", side_effect=stale_monitor),
    ):
        processor = TaskProcessor(state_manager)
        # No exception should propagate out of run() -- StaleTaskCancelledError is
        # treated as a normal control-flow signal, same as UserCancellationError.
        await processor.run(task)


# ── post_process_error ────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_post_process_error_submits_error_callbacks():
    """post_process_error submits tasks returned by generate_error_callbacks."""
    error_spec = DAGTaskSpec(name="error_handler")
    child_spec = DAGTaskSpec(name="child")
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        queue="default",
        status=TaskStatus.FAILED,
        dag_callbacks=[SimpleCallback(task=child_spec, error_callback=error_spec)],
    )
    state_manager = _make_state_manager()

    processor = TaskProcessor(state_manager)
    await processor.post_process_error(task)

    state_manager.submit_in_scope.assert_awaited_once()
    submitted = state_manager.submit_in_scope.call_args[0][0][0]
    assert submitted.id == error_spec.id
    assert submitted.parent_ids == [task.id]
    assert state_manager.submit_in_scope.call_args.kwargs == {"registrant": None, "fired_by": task.id}


@pytest.mark.asyncio
async def test_post_process_error_no_error_callbacks_does_nothing():
    """post_process_error does not call submit_task when no error callbacks are set."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        queue="default",
        status=TaskStatus.FAILED,
        dag_callbacks=[SimpleCallback(task=DAGTaskSpec(name="child"))],
    )
    state_manager = _make_state_manager()

    processor = TaskProcessor(state_manager)
    await processor.post_process_error(task)

    state_manager.submit_in_scope.assert_not_awaited()


@pytest.mark.asyncio
async def test_process_failed_task_records_post_process_error_failure_without_raising():
    """A post_process_error failure is logged, recorded on the task, and does not propagate."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        parameters={},
        status=TaskStatus.SUBMITTED,
        queue="test_queue",
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(side_effect=ValueError("boom"))
    task_config = TaskConfig(name="test_task", version=1, function=task_function, timeout=10, max_retries=0)

    with (
        patch("jobbers.task_processor.get_task_config", return_value=task_config),
        patch("jobbers.task_processor.post_process_failures") as mock_counter,
    ):
        processor = TaskProcessor(state_manager)
        with patch.object(processor, "post_process_error", AsyncMock(side_effect=RuntimeError("kaboom"))):
            result_task = await processor.process(task)  # must not raise

    assert result_task.status == TaskStatus.FAILED
    assert any("post_process failed" in e and "kaboom" in e for e in result_task.errors)
    mock_counter.add.assert_called_once()


@pytest.mark.asyncio
async def test_failed_task_triggers_error_callback():
    """When a task fails with an unexpected exception, error callbacks are submitted."""
    error_spec = DAGTaskSpec(name="error_handler")
    child_spec = DAGTaskSpec(name="child")
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        queue="default",
        dag_callbacks=[SimpleCallback(task=child_spec, error_callback=error_spec)],
    )
    state_manager = _make_state_manager()

    task_function = AsyncMock(side_effect=RuntimeError("boom"))
    task_config = TaskConfig(name="test_task", version=1, function=task_function, timeout=10, max_retries=0)

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result = await processor.process(task)

    assert result.status == TaskStatus.FAILED
    state_manager.submit_in_scope.assert_awaited_once()
    submitted = state_manager.submit_in_scope.call_args[0][0][0]
    assert submitted.id == error_spec.id
    assert state_manager.submit_in_scope.call_args.kwargs == {"registrant": None, "fired_by": task.id}


@pytest.mark.asyncio
@pytest.mark.parametrize("trigger_status", ["stalled", "cancelled", "dropped"])
async def test_non_failed_terminal_statuses_do_not_trigger_error_callback(trigger_status):
    """
    STALLED, CANCELLED, and DROPPED tasks must not fire error callbacks.

    Only FAILED represents a task that ran and produced an actionable error.
    The other terminal statuses are control-flow outcomes (user stopped it,
    system stopped it, or it was never registered) where firing an error
    callback would be surprising and is explicitly not supported.
    """
    error_spec = DAGTaskSpec(name="error_handler")
    child_spec = DAGTaskSpec(name="child")
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        queue="default",
        dag_callbacks=[SimpleCallback(task=child_spec, error_callback=error_spec)],
    )
    state_manager = _make_state_manager()

    if trigger_status == "stalled":
        # CancelledError from the system with STOP policy → STALLED
        task_function = AsyncMock(side_effect=asyncio.CancelledError)
        task_config = TaskConfig(
            name="test_task",
            version=1,
            function=task_function,
            timeout=10,
            on_shutdown=TaskShutdownPolicy.STOP,
        )
        with patch("jobbers.task_processor.get_task_config", return_value=task_config):
            processor = TaskProcessor(state_manager)
            with contextlib.suppress(asyncio.CancelledError):
                await processor.process(task)
        assert task.status == TaskStatus.STALLED
    elif trigger_status == "cancelled":
        # Simulate user cancellation: the cancellation monitor sets status to
        # CANCELLED before CancelledError reaches the process() handler.
        async def user_cancelled_fn(**_):
            task.set_status(TaskStatus.CANCELLED)
            raise asyncio.CancelledError

        task_config = TaskConfig(name="test_task", version=1, function=user_cancelled_fn, timeout=10)
        with patch("jobbers.task_processor.get_task_config", return_value=task_config):
            processor = TaskProcessor(state_manager)
            with contextlib.suppress(asyncio.CancelledError):
                await processor.process(task)
        assert task.status == TaskStatus.CANCELLED
    else:
        # Unknown task type → DROPPED
        with patch("jobbers.task_processor.get_task_config", return_value=None):
            processor = TaskProcessor(state_manager)
            await processor.process(task)
        assert task.status == TaskStatus.DROPPED

    state_manager.submit_tasks_batch.assert_not_awaited()


# ── handle_success cron_id branch ────────────────────────────────────────────


@pytest.mark.asyncio
async def test_handle_success_without_cron_id_calls_save_task_if_status():
    """handle_success CAS-guards the save against the task's prior STARTED status when cron_id is None."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.STARTED,
        queue="default",
        cron_id=None,
    )
    state_manager = _make_state_manager()
    processor = TaskProcessor(state_manager)
    await processor.handle_success(task)

    state_manager.task_state.save_task_if_status.assert_awaited_once_with(task, TaskStatus.STARTED)
    assert task.status == TaskStatus.COMPLETED


@pytest.mark.asyncio
async def test_handle_success_drops_write_and_counts_when_task_marked_stale():
    """When save_task_if_status's CAS fails (task marked STALLED meanwhile), the result is dropped and counted."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.STARTED,
        queue="default",
        cron_id=None,
    )
    state_manager = _make_state_manager()
    state_manager.task_state.save_task_if_status.return_value = False
    processor = TaskProcessor(state_manager)

    with patch("jobbers.task_processor.tasks_completed_after_stale") as mock_counter:
        await processor.handle_success(task)

    state_manager.task_state.save_task_if_status.assert_awaited_once_with(task, TaskStatus.STARTED)
    mock_counter.add.assert_called_once_with(1, {"queue": task.queue, "task": task.name})


@pytest.mark.asyncio
async def test_handle_success_with_cron_id_uses_complete_cron_task():
    """handle_success delegates to complete_cron_task (not save_task) when cron_id is set."""
    cron_id = ULID()
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.STARTED,
        queue="default",
        cron_id=cron_id,
    )
    state_manager = _make_state_manager()

    processor = TaskProcessor(state_manager)
    await processor.handle_success(task)

    state_manager.save_task.assert_not_awaited()
    state_manager.complete_cron_task.assert_awaited_once_with(task)
    assert task.status == TaskStatus.COMPLETED


# ── handle_user_cancelled_task ────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_handle_user_cancelled_task_calls_save_task_if_status():
    """handle_user_cancelled_task CAS-guards the save against the task's prior STARTED status."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.STARTED,
        queue="default",
    )
    state_manager = _make_state_manager()
    processor = TaskProcessor(state_manager)

    await processor.handle_user_cancelled_task(task)

    state_manager.task_state.save_task_if_status.assert_awaited_once_with(task, TaskStatus.STARTED)
    assert task.status == TaskStatus.CANCELLED


@pytest.mark.asyncio
async def test_handle_user_cancelled_task_drops_write_and_counts_when_task_marked_stale():
    """When save_task_if_status's CAS fails (task marked STALLED meanwhile), the cancellation is dropped and counted."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.STARTED,
        queue="default",
    )
    state_manager = _make_state_manager()
    state_manager.task_state.save_task_if_status.return_value = False
    processor = TaskProcessor(state_manager)

    with patch("jobbers.task_processor.tasks_completed_after_stale") as mock_counter:
        await processor.handle_user_cancelled_task(task)

    state_manager.task_state.save_task_if_status.assert_awaited_once_with(task, TaskStatus.STARTED)
    mock_counter.add.assert_called_once_with(1, {"queue": task.queue, "task": task.name})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("retry_attempt", "backoff", "base", "expected_delay_seconds"),
    [
        # EXPONENTIAL: delay = base * 2^attempt (pre-increment)
        # Bug produced base * 2^(attempt+1), doubling the intended delay.
        (0, BackoffStrategy.EXPONENTIAL, 60, 60.0),  # bug gave 120s
        (1, BackoffStrategy.EXPONENTIAL, 60, 120.0),  # bug gave 240s
        # LINEAR: delay = base * attempt (pre-increment)
        # Bug produced base * (attempt+1), adding one extra step.
        (1, BackoffStrategy.LINEAR, 30, 30.0),  # bug gave 60s
        (2, BackoffStrategy.LINEAR, 30, 60.0),  # bug gave 90s
    ],
)
async def test_scheduled_retry_delay_uses_pre_increment_attempt(
    retry_attempt: int,
    backoff: BackoffStrategy,
    base: int,
    expected_delay_seconds: float,
) -> None:
    """
    schedule_retry_task must receive a run_at derived from compute_retry_at(retry_attempt).

    Regression: set_status(SCHEDULED) used to run before compute_retry_at, so the
    first retry would use attempt=1 instead of attempt=0, making every delay one
    step higher on the backoff curve than configured.
    """
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        retry_attempt=retry_attempt,
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(side_effect=ValueError("boom"))
    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        timeout=10,
        max_retries=retry_attempt + 2,  # always has retries remaining
        retry_delay=base,
        backoff_strategy=backoff,
        expected_exceptions=(ValueError,),
    )

    before = dt.datetime.now(dt.UTC)
    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        await TaskProcessor(state_manager).process(task)

    state_manager.schedule_retry_task.assert_called_once()
    _, run_at = state_manager.schedule_retry_task.call_args[0]
    actual_delay = (run_at - before).total_seconds()
    assert abs(actual_delay - expected_delay_seconds) < 1.0, (
        f"Expected delay ≈ {expected_delay_seconds}s, got {actual_delay:.1f}s. "
        "compute_retry_at may have been called with the post-increment retry_attempt."
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("retry_attempt", "backoff", "base", "expected_delay_seconds"),
    [
        (0, BackoffStrategy.EXPONENTIAL, 60, 60.0),
        (1, BackoffStrategy.EXPONENTIAL, 60, 120.0),
    ],
)
async def test_timeout_retry_delay_uses_pre_increment_attempt(
    retry_attempt: int,
    backoff: BackoffStrategy,
    base: int,
    expected_delay_seconds: float,
) -> None:
    """Same regression check for the timeout path in handle_timeout_exception."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        retry_attempt=retry_attempt,
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(side_effect=asyncio.TimeoutError)
    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        timeout=1,
        max_retries=retry_attempt + 2,
        retry_delay=base,
        backoff_strategy=backoff,
    )

    before = dt.datetime.now(dt.UTC)
    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        await TaskProcessor(state_manager).process(task)

    state_manager.schedule_retry_task.assert_called_once()
    _, run_at = state_manager.schedule_retry_task.call_args[0]
    actual_delay = (run_at - before).total_seconds()
    assert abs(actual_delay - expected_delay_seconds) < 1.0, (
        f"Expected delay ≈ {expected_delay_seconds}s, got {actual_delay:.1f}s. "
        "compute_retry_at may have been called with the post-increment retry_attempt."
    )


@pytest.mark.asyncio
async def test_retried_task_does_not_trigger_error_callback():
    """A task being retried (SCHEDULED) does not fire error callbacks."""
    error_spec = DAGTaskSpec(name="error_handler")
    child_spec = DAGTaskSpec(name="child")
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        queue="default",
        dag_callbacks=[SimpleCallback(task=child_spec, error_callback=error_spec)],
    )
    state_manager = _make_state_manager()
    state_manager.submit_task = AsyncMock()

    task_config = _retryable_config(max_retries=3)
    task_config.function = AsyncMock(
        side_effect=task_config.expected_exceptions[0]("retrying")
        if task_config.expected_exceptions
        else ValueError("retrying")
    )

    # Use an expected exception so retry logic kicks in
    async def failing_fn(**_):
        raise ValueError("retry me")

    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=failing_fn,
        timeout=10,
        max_retries=3,
        retry_delay=5,
        expected_exceptions=(ValueError,),
    )

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result = await processor.process(task)

    assert result.status == TaskStatus.SCHEDULED
    state_manager.submit_task.assert_not_awaited()


# ── FromParent ────────────────────────────────────────────────────────────────


def _make_from_parent_task(parent_ids: list[ULID], parameters: dict[str, object] | None = None) -> Task:
    return Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        queue="default",
        parent_ids=parent_ids,
        parameters=parameters or {},
    )


@pytest.mark.asyncio
async def test_from_parent_single_parent_key_present_injects_scalar():
    """A single parent producing the key resolves to a plain scalar value."""
    parent_id = ULID()
    task = _make_from_parent_task([parent_id])
    state_manager = _make_state_manager()
    calls: list[int] = []

    async def fn(rows: Annotated[int, FromParent("rows")], **kwargs):
        calls.append(rows)
        return {"seen": rows}

    # task_config.function must be the real function, not a Mock wrapper: FromParent
    # resolution relies on get_type_hints(), which can't see through a Mock's annotations.
    task_config = TaskConfig(name="test_task", version=1, function=fn, timeout=10)

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        with patch.object(
            task.__class__, "parent_results", new_callable=AsyncMock, return_value={parent_id: {"rows": 42}}
        ):
            processor = TaskProcessor(state_manager)
            result = await processor.process(task)

    assert result.status == TaskStatus.COMPLETED
    assert calls == [42]


@pytest.mark.asyncio
async def test_from_parent_single_parent_key_absent_no_default_raises_type_error():
    """Key absent + no Python default -- the kwarg is omitted and the call itself raises."""
    parent_id = ULID()
    task = _make_from_parent_task([parent_id])
    state_manager = _make_state_manager()

    async def fn(rows: Annotated[int, FromParent("rows")], **kwargs):
        return {"seen": rows}  # pragma: no cover -- never reached, call itself raises first

    task_config = TaskConfig(name="test_task", version=1, function=fn, timeout=10)

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        with patch.object(
            task.__class__, "parent_results", new_callable=AsyncMock, return_value={parent_id: {}}
        ):
            processor = TaskProcessor(state_manager)
            with pytest.raises(TypeError):
                await processor.process(task)


@pytest.mark.asyncio
async def test_from_parent_single_parent_key_absent_with_python_default_uses_it():
    """Key absent + the function's own Python default -- FromParent never sets the kwarg, so the default applies."""
    parent_id = ULID()
    task = _make_from_parent_task([parent_id])
    state_manager = _make_state_manager()
    calls: list[int] = []

    async def fn(rows: Annotated[int, FromParent("rows")] = 0, **kwargs):
        calls.append(rows)
        return {"seen": rows}

    task_config = TaskConfig(name="test_task", version=1, function=fn, timeout=10)

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        with patch.object(
            task.__class__, "parent_results", new_callable=AsyncMock, return_value={parent_id: {}}
        ):
            processor = TaskProcessor(state_manager)
            result = await processor.process(task)

    assert result.status == TaskStatus.COMPLETED
    assert calls == [0]


@pytest.mark.asyncio
async def test_from_parent_wrong_parent_count_always_raises():
    """many=False requires exactly one parent -- always raises, regardless of what the parents' data contains."""
    p1, p2 = ULID(), ULID()
    task = _make_from_parent_task([p1, p2])
    state_manager = _make_state_manager()
    calls: list[int] = []

    async def fn(rows: Annotated[int, FromParent("rows")], **kwargs):
        calls.append(rows)  # pragma: no cover -- never reached, resolution raises first
        return {"seen": rows}

    task_config = TaskConfig(name="test_task", version=1, function=fn, timeout=10)

    # Neither, one, nor both parents having the key changes the outcome -- it's a shape mismatch.
    for parent_results in ({p1: {}, p2: {}}, {p1: {"rows": 1}, p2: {}}, {p1: {"rows": 1}, p2: {"rows": 2}}):
        with patch("jobbers.task_processor.get_task_config", return_value=task_config):
            with patch.object(
                task.__class__, "parent_results", new_callable=AsyncMock, return_value=parent_results
            ):
                processor = TaskProcessor(state_manager)
                with pytest.raises(ValueError, match="requires exactly one parent"):
                    await processor.process(task)
    assert calls == []


@pytest.mark.asyncio
async def test_from_parent_many_collects_list_across_parents():
    """many=True always returns a list -- collected from every parent that produced the key."""
    p1, p2 = ULID(), ULID()
    task = _make_from_parent_task([p1, p2])
    state_manager = _make_state_manager()
    calls: list[list[int]] = []

    async def fn(rows: Annotated[list[int], FromParent("rows", many=True)], **kwargs):
        calls.append(rows)
        return {"total": sum(rows)}

    task_config = TaskConfig(name="test_task", version=1, function=fn, timeout=10)

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        with patch.object(
            task.__class__,
            "parent_results",
            new_callable=AsyncMock,
            return_value={p1: {"rows": 1}, p2: {"rows": 2}},
        ):
            processor = TaskProcessor(state_manager)
            result = await processor.process(task)

    assert result.status == TaskStatus.COMPLETED
    assert sorted(calls[0]) == [1, 2]


@pytest.mark.asyncio
async def test_from_parent_many_empty_when_none_match():
    """many=True resolves to an empty list, not an error, when no parent produced the key."""
    p1, p2 = ULID(), ULID()
    task = _make_from_parent_task([p1, p2])
    state_manager = _make_state_manager()
    calls: list[list[int]] = []

    async def fn(rows: Annotated[list[int], FromParent("rows", many=True)], **kwargs):
        calls.append(rows)
        return {"total": sum(rows)}

    task_config = TaskConfig(name="test_task", version=1, function=fn, timeout=10)

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        with patch.object(
            task.__class__, "parent_results", new_callable=AsyncMock, return_value={p1: {}, p2: {}}
        ):
            processor = TaskProcessor(state_manager)
            result = await processor.process(task)

    assert result.status == TaskStatus.COMPLETED
    assert calls == [[]]


@pytest.mark.asyncio
async def test_from_parent_key_defaults_to_param_name():
    """FromParent() with no key argument resolves using the annotated parameter's own name."""
    parent_id = ULID()
    task = _make_from_parent_task([parent_id])
    state_manager = _make_state_manager()
    calls: list[int] = []

    async def fn(rows: Annotated[int, FromParent()], **kwargs):
        calls.append(rows)
        return {"seen": rows}

    task_config = TaskConfig(name="test_task", version=1, function=fn, timeout=10)

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        with patch.object(
            task.__class__, "parent_results", new_callable=AsyncMock, return_value={parent_id: {"rows": 7}}
        ):
            processor = TaskProcessor(state_manager)
            result = await processor.process(task)

    assert result.status == TaskStatus.COMPLETED
    assert calls == [7]


@pytest.mark.asyncio
async def test_from_parent_root_node_singular_falls_back_to_python_default():
    """Zero parents is not a shape violation -- a root node uses the function's own default instead of raising."""
    task = _make_from_parent_task([])
    state_manager = _make_state_manager()
    calls: list[int] = []

    async def fn(rows: Annotated[int, FromParent("rows")] = 9, **kwargs):
        calls.append(rows)
        return {"seen": rows}

    task_config = TaskConfig(name="test_task", version=1, function=fn, timeout=10)

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result = await processor.process(task)

    assert result.status == TaskStatus.COMPLETED
    assert calls == [9]


@pytest.mark.asyncio
async def test_from_parent_root_node_singular_uses_submitted_parameter():
    """A root node can override FromParent with a directly-submitted parameter of the same name."""
    task = _make_from_parent_task([], parameters={"rows": 5})
    state_manager = _make_state_manager()
    calls: list[int] = []

    async def fn(rows: Annotated[int, FromParent("rows")], **kwargs):
        calls.append(rows)
        return {"seen": rows}

    task_config = TaskConfig(name="test_task", version=1, function=fn, timeout=10)

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result = await processor.process(task)

    assert result.status == TaskStatus.COMPLETED
    assert calls == [5]


@pytest.mark.asyncio
async def test_from_parent_root_node_many_uses_submitted_parameter_not_empty_list():
    """A root node with many=True does not clobber a submitted list with []."""
    task = _make_from_parent_task([], parameters={"rows": [1, 2, 3]})
    state_manager = _make_state_manager()
    calls: list[list[int]] = []

    async def fn(rows: Annotated[list[int], FromParent("rows", many=True)], **kwargs):
        calls.append(rows)
        return {"seen": rows}

    task_config = TaskConfig(name="test_task", version=1, function=fn, timeout=10)

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result = await processor.process(task)

    assert result.status == TaskStatus.COMPLETED
    assert calls == [[1, 2, 3]]


@pytest.mark.asyncio
async def test_from_parent_root_node_many_falls_back_to_python_default():
    """Root node, many=True, no submitted parameter -- the function's own default applies, not []."""
    task = _make_from_parent_task([])
    state_manager = _make_state_manager()
    calls: list[list[int]] = []

    async def fn(rows: Annotated[list[int], FromParent("rows", many=True)] = (), **kwargs):  # type: ignore[assignment]
        calls.append(list(rows))
        return {"seen": list(rows)}

    task_config = TaskConfig(name="test_task", version=1, function=fn, timeout=10)

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        result = await processor.process(task)

    assert result.status == TaskStatus.COMPLETED
    assert calls == [[]]


# ── _maybe_cleanup ────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_maybe_cleanup_standalone_deletes_on_matching_status():
    """Standalone task with cleanup_on={COMPLETED} is deleted after successful completion."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        queue="default",
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(return_value=None)
    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        timeout=10,
        cleanup_on=frozenset({TaskStatus.COMPLETED}),
    )
    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        await processor.process(task)

    assert task.status == TaskStatus.COMPLETED
    state_manager.delete_task.assert_awaited_once_with(task)


@pytest.mark.asyncio
async def test_maybe_cleanup_standalone_does_not_delete_when_status_not_in_cleanup_on():
    """Standalone task with cleanup_on={FAILED} is NOT deleted on COMPLETED."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        queue="default",
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(return_value=None)
    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        timeout=10,
        cleanup_on=frozenset({TaskStatus.FAILED}),
    )
    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        await processor.process(task)

    assert task.status == TaskStatus.COMPLETED
    state_manager.delete_task.assert_not_awaited()


@pytest.mark.asyncio
async def test_maybe_cleanup_standalone_no_cleanup_on():
    """Standalone task without cleanup_on is never auto-deleted."""
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        queue="default",
    )
    state_manager = _make_state_manager()
    task_function = AsyncMock(return_value=None)
    task_config = TaskConfig(name="test_task", version=1, function=task_function, timeout=10)
    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        await processor.process(task)

    state_manager.delete_task.assert_not_awaited()


@pytest.mark.asyncio
async def test_maybe_cleanup_dag_task_delegates_to_state_manager():
    """
    DAG tasks delegate to StateManager.finalize_dag_run_task.

    All the DAG-run bookkeeping (aggregate-status recording, pending-counter close,
    sibling sweep, and the ordering between them) now lives on StateManager behind
    this single method — TaskProcessor just needs to call it exactly once per
    DAG-task completion. See test_state_manager.py for coverage of what
    finalize_dag_run_task itself does.
    """
    dag_run_id = ULID()
    task_id = ULID.from_str("01JQC31AJP7TSA9X8AEP64XG08")

    task = Task(
        id=task_id,
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        queue="default",
        dag_run_id=dag_run_id,
    )

    state_manager = _make_state_manager()

    task_function = AsyncMock(return_value=None)
    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        timeout=10,
        cleanup_on=frozenset({TaskStatus.COMPLETED}),
    )
    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        await processor.process(task)

    assert task.status == TaskStatus.COMPLETED
    state_manager.finalize_dag_run_task.assert_awaited_once_with(task)
    state_manager.delete_task.assert_not_awaited()


@pytest.mark.asyncio
async def test_maybe_cleanup_skipped_for_non_terminal_status():
    """
    A DAG task that retries (non-terminal status) must NOT close itself out of the DAG run's pending set.

    Regression test: process() used to call _maybe_cleanup unconditionally, so a
    task hitting a retryable exception (status SCHEDULED/UNSUBMITTED, not done)
    would still call close_dag_run_task_and_sweep, permanently marking it closed
    before it had actually finished.
    """
    dag_run_id = ULID()
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        queue="default",
        dag_run_id=dag_run_id,
    )

    task_function = AsyncMock(side_effect=ValueError("transient"))
    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        timeout=10,
        max_retries=3,
        expected_exceptions=(ValueError,),
        cleanup_on=frozenset({TaskStatus.COMPLETED}),
    )

    state_manager = _make_state_manager()

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        await processor.process(task)

    # No retry_delay configured means immediate retry: _handle_retry sets UNSUBMITTED,
    # then queue_retry_task re-queues it as SUBMITTED — either way, not terminal.
    assert task.status == TaskStatus.SUBMITTED
    state_manager.finalize_dag_run_task.assert_not_awaited()
    state_manager.delete_task.assert_not_awaited()


@pytest.mark.asyncio
async def test_maybe_cleanup_failed_dag_task_does_not_close_pending():
    """
    A DAG task that permanently FAILS must NOT close itself out of the DAG run's pending set.

    A FAILED task never calls generate_callbacks(), so any FanInCallback/
    DynamicFanOutCallback it carries never fires and the DAG can't complete on its
    own. Closing it out of DAG_RUN_PENDING here would let the run's pending count
    reach zero and trigger the sweep even though the DAG never actually finished —
    the run must stay open (fan-in tracking and sibling records preserved within
    their TTLs) instead.
    """
    dag_run_id = ULID()
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=TaskStatus.SUBMITTED,
        queue="default",
        dag_run_id=dag_run_id,
    )

    # No expected_exceptions configured, so any raised exception is unexpected and
    # goes straight to handle_unexpected_exception -> FAILED, regardless of retries.
    task_function = AsyncMock(side_effect=ValueError("boom"))
    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        timeout=10,
        cleanup_on=frozenset({TaskStatus.COMPLETED}),
    )

    state_manager = _make_state_manager()

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        await processor.process(task)

    assert task.status == TaskStatus.FAILED
    state_manager.finalize_dag_run_task.assert_awaited_once_with(task)
    state_manager.delete_task.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [TaskStatus.CANCELLED, TaskStatus.DROPPED])
async def test_maybe_cleanup_stuck_dag_task_does_not_close_pending(status):
    """
    A DAG task that ends CANCELLED or DROPPED must NOT close itself out of the DAG run's pending set.

    Both share FAILED/STALLED's defect (now reflected in stuck_statuses()): the task
    never calls generate_callbacks(), so any FanInCallback/DynamicFanOutCallback it
    carries never fires. Closing it out of DAG_RUN_PENDING here would let the run's
    pending count reach zero and trigger the sibling sweep even though the collector
    this task belonged to can now never fire.
    """
    dag_run_id = ULID()
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="test_task",
        version=1,
        status=status,
        queue="default",
        dag_run_id=dag_run_id,
    )
    state_manager = _make_state_manager()

    processor = TaskProcessor(state_manager)
    await processor._maybe_cleanup(task)

    state_manager.finalize_dag_run_task.assert_awaited_once_with(task)


@pytest.mark.asyncio
async def test_maybe_cleanup_runs_after_dynamic_fanout_registers_arms():
    """
    Regression test for an ordering hazard with _maybe_cleanup.

    _maybe_cleanup must run after post_process spawns fan-out arms, so a dispatcher
    only closes itself out of the DAG run's pending set once its own arms are
    already registered in that same set. If cleanup ran first (as it used to), a
    dispatcher that looked like the last active task could trigger cleanup before
    the arms it was about to spawn even existed.
    """
    dag_run_id = ULID()
    task = Task(
        id="01JQC31AJP7TSA9X8AEP64XG08",
        name="dispatcher",
        version=1,
        status=TaskStatus.SUBMITTED,
        queue="default",
        dag_run_id=dag_run_id,
    )

    def _dispatch(**kwargs):
        arm = DAGNode("worker")
        collector = DAGNode("aggregator")
        return TaskResult(results={}, fanout=DynamicFanOut(arms=[arm], collector=collector))

    task_function = AsyncMock(side_effect=_dispatch)
    task_config = TaskConfig(
        name="dispatcher",
        version=1,
        function=task_function,
        timeout=10,
        cleanup_on=frozenset({TaskStatus.COMPLETED}),
    )

    state_manager = _make_state_manager()
    state_manager.get_queue_config = AsyncMock(return_value=None)

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        processor = TaskProcessor(state_manager)
        await processor.process(task)

    assert task.status == TaskStatus.COMPLETED
    call_names = [c[0] for c in state_manager.mock_calls]
    submit_index = call_names.index("dispatch_fanout")
    close_index = call_names.index("finalize_dag_run_task")
    assert submit_index < close_index, "arms must be registered before the dispatcher closes out of the run"


@pytest.mark.asyncio
async def test_process_copies_cleaner_fields_onto_task_before_saving_started():
    """
    The STARTED save carries the config's heartbeat interval and DLQ policy.

    The Cleaner reads both off the stored task rather than the registry, because it never
    imports the task module. The worker refreshes them at the start of every attempt, so
    they reflect the code actually running the task.
    """
    seen: list[tuple[TaskStatus, dt.timedelta | None, DeadLetterPolicy]] = []

    async def task_function() -> None: ...

    task_config = TaskConfig(
        name="test_task",
        version=1,
        function=task_function,
        max_heartbeat_interval=dt.timedelta(minutes=5),
        dead_letter_policy=DeadLetterPolicy.SAVE,
    )
    task = Task(id=ULID(), name="test_task", version=1, status=TaskStatus.SUBMITTED, queue="default")
    state_manager = _make_state_manager()

    async def _claim(t: Task) -> bool:
        seen.append((t.status, t.max_heartbeat_interval, t.dead_letter_policy))
        return True

    state_manager.claim_task = AsyncMock(side_effect=_claim)

    with patch("jobbers.task_processor.get_task_config", return_value=task_config):
        await TaskProcessor(state_manager).process(task)

    assert seen[0] == (TaskStatus.STARTED, dt.timedelta(minutes=5), DeadLetterPolicy.SAVE)
