import datetime as dt
from typing import Annotated, Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy.exc import IntegrityError
from ulid import ULID

from jobbers.adapters.sql import SQLQueueConfigAdapter
from jobbers.models.dag import DAGRunDetail, DAGRunPagination, DagRunStatus, DAGRunSummary, FromParent
from jobbers.models.queue_config import QueueConfig
from jobbers.models.task import Task
from jobbers.models.task_config import TaskConfig
from jobbers.state_manager import RateLimitedMultiRootDAGError, TaskException, TaskRateLimitedError
from jobbers.task_routes import app

ULID1 = ULID.from_str("01JQC31AJP7TSA9X8AEP64XG08")
ULID2 = ULID.from_str("01JQC31BHQ5AXV0JK23ZWSS5NA")
FROZEN_TIME = dt.datetime(2024, 1, 1, tzinfo=dt.UTC)


@pytest_asyncio.fixture(autouse=True)
async def setup(session_factory, state_manager):
    """Seed the 'default' queue into both SQL and the routing backend."""
    await SQLQueueConfigAdapter(session_factory).save_queue_config(QueueConfig(name="default"))
    await state_manager.routing.save_queue_config(QueueConfig(name="default"))
    patches = [
        patch("jobbers.task_routes.db.get_session_factory", return_value=session_factory),
        patch("jobbers.task_routes.db.get_state_manager", return_value=state_manager),
        patch("jobbers.db.get_task_adapter", return_value=state_manager.task_state),
    ]
    for p in patches:
        p.start()
    yield
    for p in patches:
        p.stop()


@pytest.mark.asyncio
async def test_main_page():
    """GET / returns a welcome message and an empty task list."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/")

    response_data = response.json()
    assert response.status_code == 200
    # check that the task details are the same as task_data other than status and submitted_at
    assert response_data["message"] == "Welcome to Task Manager!"
    assert response_data["tasks"] == []


@pytest.mark.asyncio
async def test_submit_valid_task(state_manager):
    """A valid task is accepted, stored, and returned with SUBMITTED status."""

    async def task_function(foo: int) -> None: ...

    test_task_config = TaskConfig(name="Test Task", function=task_function)
    task_data = Task(id=ULID1, name="Test Task", status="unsubmitted", parameters={"foo": 42})

    with patch("jobbers.registry.get_task_config", return_value=test_task_config):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post(
                "/submit-task", json=task_data.model_dump(mode="json", exclude_unset=True)
            )

    response_data = response.json()
    assert response.status_code == 200
    # check that the task details are the same as task_data other than status and submitted_at
    assert response_data["message"] == "Task submitted successfully"

    response_task = Task.model_validate(response_data["task"])

    def simplify(task: Task) -> dict[str, Any]:
        return task.model_dump(
            exclude=[
                # changed since submission
                "status",
                "submitted_at",
            ]
        )

    assert simplify(response_task) == simplify(task_data)
    # Check that it actually exists in redis
    assert simplify(task_data) == simplify(await state_manager.task_state.get_task(task_data.id))


@pytest.mark.asyncio
async def test_submit_invalid_task():
    """A task whose parameters fail type validation is rejected with a 400."""

    async def task_function(foo: int) -> None: ...

    test_task_config = TaskConfig(name="Test Task", function=task_function)
    task_data = Task(id=ULID1, name="Test Task", status="unsubmitted", parameters={"foo": "bar"})
    with patch("jobbers.registry.get_task_config", return_value=test_task_config):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post(
                "/submit-task", json=task_data.model_dump(mode="json", exclude_unset=True)
            )
    # this should raise a validation error
    assert response.status_code == 400


@pytest.mark.asyncio
async def test_get_task_status_found(state_manager):
    """Test retrieving the status of an existing task."""
    # Status must != "unsubmitted" or submit_task will change Task details
    task_data = Task(
        id=ULID1, name="Test Task", status="submitted", submitted_at=dt.datetime.now(dt.UTC), parameters={}
    )
    await state_manager.task_state.save_task(task_data)

    # Check that it exists via API
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(f"/task-status/{ULID1}")

    assert response.status_code == 200
    assert Task.model_validate(response.json()) == task_data


@pytest.mark.asyncio
async def test_get_task_status_not_found():
    """Test retrieving the status of a non-existent task."""
    mock_task_adapter = AsyncMock()
    mock_task_adapter.get_task.return_value = None

    with patch("jobbers.db.get_task_adapter", return_value=mock_task_adapter):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get(f"/task-status/{ULID1}")

        assert response.status_code == 404
        assert response.json() == {"detail": "Task not found"}
        mock_task_adapter.get_task.assert_called_once_with(ULID1)


@pytest.mark.asyncio
async def test_get_task_status_malformed_id_returns_400():
    """A malformed task ID returns 400, not a bare 500."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/task-status/not-a-ulid")

    assert response.status_code == 400
    assert "not-a-ulid" in response.json()["detail"]


@pytest.mark.asyncio
async def test_cancel_task_malformed_id_returns_400():
    """A malformed task ID returns 400, not a bare 500."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post("/task/not-a-ulid/cancel")

    assert response.status_code == 400
    assert "not-a-ulid" in response.json()["detail"]


@pytest.mark.asyncio
async def test_cancel_tasks_malformed_id_does_not_abort_whole_batch(state_manager):
    """One malformed ID in a bulk cancel returns a per-item error, not a 500 for the whole batch."""
    good_task = Task(
        id=ULID1,
        name="Test Task",
        status="started",
        submitted_at=dt.datetime.now(dt.UTC),
        parameters={},
    )
    await state_manager.task_state.save_task(good_task)

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post("/tasks/cancel", json={"task_ids": [str(ULID1), "not-a-ulid"]})

    assert response.status_code == 200
    results = {r["task_id"]: r for r in response.json()["results"]}
    assert results[str(ULID1)]["status"] == "cancellation_requested"
    assert results["not-a-ulid"]["status"] == "error"
    assert "not-a-ulid" in results["not-a-ulid"]["detail"]


@pytest.mark.asyncio
async def test_get_cron_dag_malformed_id_returns_400():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/cron-dags/not-a-ulid")

    assert response.status_code == 400
    assert "not-a-ulid" in response.json()["detail"]


@pytest.mark.asyncio
async def test_delete_cron_dag_malformed_id_returns_400():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.delete("/cron-dags/not-a-ulid")

    assert response.status_code == 400
    assert "not-a-ulid" in response.json()["detail"]


@pytest.mark.asyncio
async def test_get_dag_malformed_id_returns_400():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/dags/not-a-ulid")

    assert response.status_code == 400
    assert "not-a-ulid" in response.json()["detail"]


@pytest.mark.asyncio
async def test_get_task_list():
    """Test retrieving the list of all tasks."""
    mock_task_adapter = AsyncMock()
    mock_task_adapter.get_all_tasks.return_value = [
        {"id": str(ULID1), "name": "Task 1", "status": "started"},
        {"id": str(ULID2), "name": "Task 2", "status": "completed"},
    ]

    with patch("jobbers.db.get_task_adapter", return_value=mock_task_adapter):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/task-list", params={"queue": "default"})

        assert response.status_code == 200
        assert response.json() == {
            "tasks": [
                {"id": str(ULID1), "name": "Task 1", "status": "started"},
                {"id": str(ULID2), "name": "Task 2", "status": "completed"},
            ]
        }
        mock_task_adapter.get_all_tasks.assert_called_once()


@pytest.mark.asyncio
async def test_get_queues():
    """Test retrieving the list of all queues for a given role."""
    mock_sm = MagicMock()
    mock_sm.get_queues = AsyncMock(return_value={"queue1", "queue2"})

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/queues/role1")

        assert response.status_code == 200
        assert response.json() == {"queues": ["queue1", "queue2"]}
        mock_sm.get_queues.assert_called_once_with("role1")


@pytest.mark.asyncio
async def test_set_queues():
    """Test setting the list of all queues for a given role."""
    mock_sm = MagicMock()
    mock_sm.get_all_queues = AsyncMock(return_value=["queue1", "queue2"])
    mock_sm.save_role = AsyncMock()

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post("/queues/role1", json=["queue1", "queue2"])

        assert response.status_code == 200
        assert response.json() == {"message": "Queues set successfully"}
        mock_sm.save_role.assert_called_once_with("role1", {"queue1", "queue2"})


@pytest.mark.asyncio
async def test_set_queues_rolls_back_on_invalid_queue(session_factory):
    """Adding a nonexistent queue to a role rolls back: original queues are preserved."""
    qca = SQLQueueConfigAdapter(session_factory)
    await qca.save_queue_config(QueueConfig(name="extra_queue"))
    await qca.save_role("myrole", {"default", "extra_queue"})

    with pytest.raises(IntegrityError):
        await qca.save_role("myrole", {"default", "nonexistent_queue"})

    assert await qca.get_queues("myrole") == {"default", "extra_queue"}


@pytest.mark.asyncio
async def test_get_all_queues():
    """Test retrieving the list of all queues."""
    mock_sm = MagicMock()
    mock_sm.get_all_queues = AsyncMock(return_value=["queue1", "queue2", "queue3"])

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/queues")

        assert response.status_code == 200
        assert response.json() == {"queues": ["queue1", "queue2", "queue3"]}
        mock_sm.get_all_queues.assert_called_once()


@pytest.mark.asyncio
async def test_get_all_roles():
    """Test retrieving the list of all roles."""
    mock_sm = MagicMock()
    mock_sm.get_all_roles = AsyncMock(return_value=["role1", "role2"])

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/roles")

        assert response.status_code == 200
        assert response.json() == {"roles": ["role1", "role2"]}
        mock_sm.get_all_roles.assert_called_once()


@pytest.mark.asyncio
async def test_get_scheduled_tasks_no_optional_filters():
    """Test fetching scheduled tasks with only queue uses all-None optional filters."""
    task1 = Task(id=ULID1, name="Task 1", status="submitted", parameters={})
    task2 = Task(id=ULID2, name="Task 2", status="submitted", parameters={})
    run_at = dt.datetime(2025, 1, 1, tzinfo=dt.UTC)

    mock_sm = MagicMock()
    mock_sm.task_scheduler.get_by_filter = AsyncMock(return_value=[(task1, run_at), (task2, run_at)])

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/scheduled-tasks", params={"queue": "default"})

    assert response.status_code == 200
    assert len(response.json()["tasks"]) == 2
    mock_sm.task_scheduler.get_by_filter.assert_called_once_with(
        queue="default",
        task_name=None,
        task_version=None,
        limit=10,
        start_after=None,
    )


@pytest.mark.asyncio
async def test_get_scheduled_tasks_by_filter():
    """Test fetching scheduled tasks with queue, task_name, task_version, and limit filters."""
    task = Task(id=ULID1, name="My Task", status="submitted", parameters={})
    run_at = dt.datetime(2025, 1, 1, tzinfo=dt.UTC)

    mock_sm = MagicMock()
    mock_sm.task_scheduler.get_by_filter = AsyncMock(return_value=[(task, run_at)])

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get(
                "/scheduled-tasks",
                params={"queue": "high", "task_name": "My Task", "task_version": 2, "limit": 10},
            )

    assert response.status_code == 200
    assert len(response.json()["tasks"]) == 1
    mock_sm.task_scheduler.get_by_filter.assert_called_once_with(
        queue="high",
        task_name="My Task",
        task_version=2,
        limit=10,
        start_after=None,
    )


@pytest.mark.asyncio
async def test_get_scheduled_tasks_empty():
    """Test fetching scheduled tasks returns an empty list when none match."""
    mock_sm = MagicMock()
    mock_sm.task_scheduler.get_by_filter = AsyncMock(return_value=[])

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/scheduled-tasks", params={"queue": "nonexistent"})

    assert response.status_code == 200
    assert response.json() == {"tasks": []}


@pytest.mark.asyncio
async def test_get_scheduled_tasks_with_start_cursor():
    """Test that the start ULID is forwarded as start_after for cursor pagination."""
    task = Task(id=ULID2, name="Task 2", status="submitted", parameters={})
    run_at = dt.datetime(2025, 1, 1, tzinfo=dt.UTC)

    mock_sm = MagicMock()
    mock_sm.task_scheduler.get_by_filter = AsyncMock(return_value=[(task, run_at)])

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get(
                "/scheduled-tasks",
                params={"queue": "default", "start": str(ULID1)},
            )

    assert response.status_code == 200
    assert len(response.json()["tasks"]) == 1
    mock_sm.task_scheduler.get_by_filter.assert_called_once_with(
        queue="default",
        task_name=None,
        task_version=None,
        limit=10,
        start_after=str(ULID1),
    )


@pytest.mark.asyncio
async def test_resubmit_from_dlq_by_ids():
    """Test resubmitting DLQ tasks by explicit task ID list."""
    task = Task(id=ULID1, name="Test Task", status="submitted", parameters={})

    mock_sm = MagicMock()
    mock_sm.dead_queue.get_by_ids = AsyncMock(return_value=[task])
    mock_sm.resubmit_dead_tasks = AsyncMock(return_value=[task])

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post(
                "/dead-letter-queue/resubmit",
                json={"task_ids": [str(ULID1)]},
            )

    assert response.status_code == 200
    data = response.json()
    assert data["resubmitted"] == 1
    assert len(data["tasks"]) == 1
    mock_sm.dead_queue.get_by_ids.assert_called_once_with([str(ULID1)])
    mock_sm.resubmit_dead_tasks.assert_called_once_with([task], reset_retry_count=True)


@pytest.mark.asyncio
async def test_resubmit_from_dlq_by_filter():
    """Test resubmitting DLQ tasks by filter criteria."""
    task = Task(id=ULID2, name="My Task", status="submitted", parameters={})

    mock_sm = MagicMock()
    mock_sm.dead_queue.get_by_filter = AsyncMock(return_value=[task])
    mock_sm.resubmit_dead_tasks = AsyncMock(return_value=[task])

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post(
                "/dead-letter-queue/resubmit",
                json={"queue": "default", "task_name": "My Task"},
            )

    assert response.status_code == 200
    data = response.json()
    assert data["resubmitted"] == 1
    mock_sm.dead_queue.get_by_filter.assert_called_once_with(
        queue="default",
        task_name="My Task",
        task_version=None,
        limit=100,
    )
    mock_sm.resubmit_dead_tasks.assert_called_once_with([task], reset_retry_count=True)


@pytest.mark.asyncio
async def test_resubmit_from_dlq_no_filter_returns_400():
    """Test that omitting all filter criteria returns 400."""
    mock_sm = MagicMock()

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post("/dead-letter-queue/resubmit", json={})

    assert response.status_code == 400
    assert "Provide task_ids" in response.json()["detail"]
    mock_sm.dead_queue.get_by_ids.assert_not_called()
    mock_sm.dead_queue.get_by_filter.assert_not_called()


@pytest.mark.asyncio
async def test_resubmit_from_dlq_reset_retry_false():
    """Test that reset_retry_count=False is forwarded to resubmit_dead_tasks."""
    task = Task(id=ULID1, name="Test Task", status="submitted", parameters={})

    mock_sm = MagicMock()
    mock_sm.dead_queue.get_by_ids = AsyncMock(return_value=[task])
    mock_sm.resubmit_dead_tasks = AsyncMock(return_value=[task])

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post(
                "/dead-letter-queue/resubmit",
                json={"task_ids": [str(ULID1)], "reset_retry_count": False},
            )

    assert response.status_code == 200
    mock_sm.resubmit_dead_tasks.assert_called_once_with([task], reset_retry_count=False)


# --- Cancellation tests ---


@pytest.mark.asyncio
async def test_cancel_task_submitted():
    """Test cancelling a task in SUBMITTED status returns 200."""
    task = Task(id=ULID1, name="Test Task", status="submitted", parameters={})

    mock_sm = MagicMock()
    mock_sm.request_task_cancellation = AsyncMock(return_value=task)

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post(f"/task/{ULID1}/cancel")

    assert response.status_code == 200
    data = response.json()
    assert data["message"] == "Cancellation request sent"
    assert data["task"]["id"] == str(ULID1)
    mock_sm.request_task_cancellation.assert_called_once_with(ULID1)


@pytest.mark.asyncio
async def test_cancel_task_started():
    """Test cancelling a task in STARTED status returns 200."""
    task = Task(id=ULID1, name="Test Task", status="started", parameters={})

    mock_sm = MagicMock()
    mock_sm.request_task_cancellation = AsyncMock(return_value=task)

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post(f"/task/{ULID1}/cancel")

    assert response.status_code == 200
    assert response.json()["message"] == "Cancellation request sent"


@pytest.mark.asyncio
async def test_cancel_task_not_found():
    """Test cancelling a non-existent task returns 404."""
    mock_sm = MagicMock()
    mock_sm.request_task_cancellation = AsyncMock(return_value=None)

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post(f"/task/{ULID1}/cancel")

    assert response.status_code == 404
    assert response.json() == {"detail": "Task not found"}


@pytest.mark.asyncio
async def test_cancel_task_not_cancellable():
    """Test cancelling a completed task returns 409."""
    mock_sm = MagicMock()
    mock_sm.request_task_cancellation = AsyncMock(
        side_effect=TaskException("Task has status 'completed' and cannot be cancelled.")
    )

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post(f"/task/{ULID1}/cancel")

    assert response.status_code == 409
    assert "cannot be cancelled" in response.json()["detail"]


@pytest.mark.asyncio
async def test_cancel_tasks_all_success():
    """Test bulk cancellation when all tasks are cancellable."""
    task1 = Task(id=ULID1, name="Task 1", status="submitted", parameters={})
    task2 = Task(id=ULID2, name="Task 2", status="started", parameters={})

    mock_sm = MagicMock()
    mock_sm.request_task_cancellation = AsyncMock(side_effect=[task1, task2])

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post(
                "/tasks/cancel",
                json={"task_ids": [str(ULID1), str(ULID2)]},
            )

    assert response.status_code == 200
    results = response.json()["results"]
    assert len(results) == 2
    assert all(r["status"] == "cancellation_requested" for r in results)


@pytest.mark.asyncio
async def test_cancel_tasks_mixed_results():
    """Test bulk cancellation with a mix of success, not found, and not cancellable."""
    task1 = Task(id=ULID1, name="Task 1", status="submitted", parameters={})

    mock_sm = MagicMock()
    mock_sm.request_task_cancellation = AsyncMock(
        side_effect=[
            task1,
            None,
            TaskException("Task has status 'completed' and cannot be cancelled."),
        ]
    )

    ulid3 = ULID.from_str("01KJ6CGYRS5WXNW66WEYQ7QTHV")

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post(
                "/tasks/cancel",
                json={"task_ids": [str(ULID1), str(ULID2), str(ulid3)]},
            )

    assert response.status_code == 200
    results = response.json()["results"]
    assert results[0]["status"] == "cancellation_requested"
    assert results[1]["status"] == "not_found"
    assert results[2]["status"] == "error"
    assert "cannot be cancelled" in results[2]["detail"]


# ── Queue CRUD routes ─────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_create_queue():
    """POST /queues creates a new queue."""
    mock_sm = MagicMock()
    mock_sm.create_queue_config = AsyncMock(return_value=True)
    mock_sm.unpolled_queue_warning = AsyncMock(return_value=None)

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post("/queues", json={"name": "myqueue"})

    assert response.status_code == 201
    mock_sm.create_queue_config.assert_called_once()


@pytest.mark.asyncio
async def test_create_queue_conflict_returns_409():
    """POST /queues returns 409 when the queue already exists."""
    mock_sm = MagicMock()
    mock_sm.create_queue_config = AsyncMock(return_value=False)

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post("/queues", json={"name": "myqueue"})

    assert response.status_code == 409


@pytest.mark.asyncio
async def test_get_queue_config_found():
    """GET /queues/{name}/config returns the queue config."""
    mock_sm = MagicMock()
    mock_sm.refresh_config_if_stale = AsyncMock(return_value=False)
    mock_sm.get_queue_config = AsyncMock(return_value=QueueConfig(name="myqueue"))

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/queues/myqueue/config")

    assert response.status_code == 200
    assert response.json()["queue"]["name"] == "myqueue"


@pytest.mark.asyncio
async def test_get_queue_config_not_found():
    """GET /queues/{name}/config returns 404 when queue doesn't exist."""
    mock_sm = MagicMock()
    mock_sm.refresh_config_if_stale = AsyncMock(return_value=False)
    mock_sm.get_queue_config = AsyncMock(return_value=None)

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/queues/noqueue/config")

    assert response.status_code == 404


@pytest.mark.asyncio
async def test_update_queue(state_manager):
    """PUT /queues/{name} saves config via StateManager (which bumps refresh_tags and invalidates cache)."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.put("/queues/myqueue", json={"name": "myqueue", "max_concurrent": 7})

    assert response.status_code == 200
    saved = await state_manager.routing.get_queue_config("myqueue")
    assert saved is not None
    assert saved.max_concurrent == 7


@pytest.mark.asyncio
async def test_saving_a_queue_no_role_holds_warns(state_manager):
    """Both create and update say so when nothing will poll the queue yet."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        created = await client.post("/queues", json={"name": "lonely"})
        updated = await client.put("/queues/lonely", json={"name": "lonely", "max_concurrent": 2})

    assert created.status_code == 201
    assert "No role holds queue 'lonely'" in created.json()["warning"]
    assert "No role holds queue 'lonely'" in updated.json()["warning"]


@pytest.mark.asyncio
async def test_saving_a_queue_a_role_holds_does_not_warn(state_manager):
    await state_manager.routing.save_queue_config(QueueConfig(name="held"))
    await state_manager.routing.save_role("workers", {"held"})

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.put("/queues/held", json={"name": "held", "max_concurrent": 2})

    assert response.status_code == 200
    assert "warning" not in response.json()


@pytest.mark.asyncio
async def test_create_queue_with_invalid_name_returns_422():
    """POST /queues rejects a name no mermaid edge label could address."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post("/queues", json={"name": "priority-shard-a"})

    assert response.status_code == 422


@pytest.mark.asyncio
async def test_update_queue_with_invalid_name_returns_422(state_manager):
    """The path parameter carries the pattern itself -- assigning to .name bypasses the field validator."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.put("/queues/priority-shard-a", json={"name": "ignored", "max_concurrent": 7})

    assert response.status_code == 422
    assert await state_manager.routing.get_queue_config("priority-shard-a") is None


@pytest.mark.asyncio
async def test_delete_queue_found():
    """DELETE /queues/{name} removes the queue."""
    mock_sm = MagicMock()
    mock_sm.get_all_queues = AsyncMock(return_value=["myqueue"])
    mock_sm.queue_work_remaining = AsyncMock(return_value=[])
    mock_sm.delete_queue = AsyncMock()

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.delete("/queues/myqueue")

    assert response.status_code == 200
    mock_sm.delete_queue.assert_called_once_with("myqueue")


@pytest.mark.asyncio
async def test_delete_queue_not_found():
    """DELETE /queues/{name} returns 404 when the queue doesn't exist."""
    mock_sm = MagicMock()
    mock_sm.get_all_queues = AsyncMock(return_value=[])

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.delete("/queues/noqueue")

    assert response.status_code == 404


@pytest.mark.asyncio
async def test_delete_queue_with_work_left_returns_409_unless_forced():
    mock_sm = MagicMock()
    mock_sm.get_all_queues = AsyncMock(return_value=["busy"])
    mock_sm.queue_work_remaining = AsyncMock(return_value=["queued", "scheduled"])
    mock_sm.delete_queue = AsyncMock()

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            refused = await client.delete("/queues/busy")
            forced = await client.delete("/queues/busy?force=true")

    assert refused.status_code == 409
    assert "queued, scheduled" in refused.json()["detail"]
    assert forced.status_code == 200
    mock_sm.delete_queue.assert_called_once_with("busy")


# ── DLQ routes ────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_get_dead_letter_queue(state_manager):
    """GET /dead-letter-queue returns tasks from the DLQ."""
    task = Task(id=ULID1, name="failed_task", version=1, queue="default", status="failed")
    state_manager.dead_queue.get_by_filter = AsyncMock(return_value=[task])

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/dead-letter-queue")

    assert response.status_code == 200
    assert len(response.json()["tasks"]) == 1


@pytest.mark.asyncio
async def test_get_dlq_task_history(state_manager):
    """GET /dead-letter-queue/{id}/history returns the error history."""
    state_manager.dead_queue.get_history = AsyncMock(return_value=[{"attempt": 0, "error": "boom"}])

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(f"/dead-letter-queue/{ULID1}/history")

    assert response.status_code == 200
    assert response.json()["history"][0]["error"] == "boom"


@pytest.mark.asyncio
async def test_remove_from_dlq(state_manager):
    """DELETE /dead-letter-queue removes the specified task IDs."""
    state_manager.dead_queue.remove_many = AsyncMock()

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.request("DELETE", "/dead-letter-queue", json={"task_ids": [str(ULID1)]})

    assert response.status_code == 200
    assert response.json()["removed"] == 1
    state_manager.dead_queue.remove_many.assert_called_once()


# ── Active tasks route ────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_get_active_tasks_with_queue_filter(state_manager):
    """GET /active-tasks?queue=default returns active tasks for that queue."""
    task = Task(id=ULID1, name="t", version=1, queue="default", status="started")
    state_manager.get_active_tasks = AsyncMock(return_value=[task])

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/active-tasks", params={"queue": "default"})

    assert response.status_code == 200
    assert len(response.json()["tasks"]) == 1


@pytest.mark.asyncio
async def test_get_active_tasks_no_filter_uses_all_queues(state_manager):
    """GET /active-tasks without a queue filter uses all queues from SQLite."""
    state_manager.get_active_tasks = AsyncMock(return_value=[])

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/active-tasks")

    assert response.status_code == 200


# ── Role CRUD routes ──────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_create_role():
    """POST /roles creates a new role."""
    mock_sm = MagicMock()
    mock_sm.get_all_queues = AsyncMock(return_value=["default"])
    mock_sm.create_role = AsyncMock(return_value=True)

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post("/roles", json={"name": "myrole", "queues": ["default"]})

    assert response.status_code == 201
    mock_sm.create_role.assert_called_once()


@pytest.mark.asyncio
async def test_create_role_conflict_returns_409():
    """POST /roles returns 409 when the role already exists."""
    mock_sm = MagicMock()
    mock_sm.get_all_queues = AsyncMock(return_value=["default"])
    mock_sm.create_role = AsyncMock(return_value=False)

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post("/roles", json={"name": "myrole", "queues": ["default"]})

    assert response.status_code == 409


@pytest.mark.asyncio
async def test_get_role_found():
    """GET /roles/{name} returns the queues for the role."""
    mock_sm = MagicMock()
    mock_sm.get_all_roles = AsyncMock(return_value=["myrole"])
    mock_sm.get_queues = AsyncMock(return_value={"default"})

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/roles/myrole")

    assert response.status_code == 200
    assert response.json()["queues"] == ["default"]


@pytest.mark.asyncio
async def test_get_role_not_found():
    """GET /roles/{name} returns 404 when the role doesn't exist."""
    mock_sm = MagicMock()
    mock_sm.get_all_roles = AsyncMock(return_value=[])

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/roles/norole")

    assert response.status_code == 404


@pytest.mark.asyncio
async def test_update_role_found():
    """PUT /roles/{name} replaces the queues for the role."""
    mock_sm = MagicMock()
    mock_sm.get_all_roles = AsyncMock(return_value=["myrole"])
    mock_sm.get_all_queues = AsyncMock(return_value=["default"])
    mock_sm.save_role = AsyncMock()

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.put("/roles/myrole", json=["default"])

    assert response.status_code == 200
    mock_sm.save_role.assert_called_once_with("myrole", {"default"})


@pytest.mark.asyncio
async def test_update_role_not_found():
    """PUT /roles/{name} returns 404 when the role doesn't exist."""
    mock_sm = MagicMock()
    mock_sm.get_all_roles = AsyncMock(return_value=[])

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.put("/roles/norole", json=["default"])

    assert response.status_code == 404


@pytest.mark.asyncio
async def test_delete_role_found():
    """DELETE /roles/{name} removes the role."""
    mock_sm = MagicMock()
    mock_sm.get_all_roles = AsyncMock(return_value=["myrole"])
    mock_sm.delete_role = AsyncMock()

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.delete("/roles/myrole")

    assert response.status_code == 200
    mock_sm.delete_role.assert_called_once_with("myrole")


@pytest.mark.asyncio
async def test_delete_role_not_found():
    """DELETE /roles/{name} returns 404 when the role doesn't exist."""
    mock_sm = MagicMock()
    mock_sm.get_all_roles = AsyncMock(return_value=[])

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.delete("/roles/norole")

    assert response.status_code == 404


@pytest.mark.asyncio
async def test_refresh_role_found(state_manager):
    """POST /roles/{name}/refresh returns 200 with a new refresh_tag."""
    await state_manager.routing.save_role("myrole", {"default"})
    tag_before = await state_manager.get_refresh_tag("myrole")

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post("/roles/myrole/refresh")

    assert response.status_code == 200
    data = response.json()
    assert data["role"] == "myrole"
    assert "refresh_tag" in data
    tag_after = await state_manager.get_refresh_tag("myrole")
    assert tag_after != tag_before


@pytest.mark.asyncio
async def test_refresh_role_not_found():
    """POST /roles/{name}/refresh returns 404 when the role doesn't exist."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post("/roles/doesnotexist/refresh")

    assert response.status_code == 404


@pytest.mark.asyncio
async def test_update_queue_bumps_refresh_tag_for_containing_roles(state_manager):
    """PUT /queues/{name} bumps refresh_tag for every role that includes the queue."""
    await state_manager.routing.save_role("role_a", {"default", "q1"})
    await state_manager.routing.save_role("role_b", {"default"})
    tag_a_before = await state_manager.get_refresh_tag("role_a")
    tag_b_before = await state_manager.get_refresh_tag("role_b")

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.put("/queues/q1", json={"name": "q1", "max_concurrent": 3})

    assert response.status_code == 200
    tag_a_after = await state_manager.get_refresh_tag("role_a")
    tag_b_after = await state_manager.get_refresh_tag("role_b")
    assert tag_a_after != tag_a_before, "role_a should have a new refresh_tag (contains q1)"
    assert tag_b_after == tag_b_before, "role_b should be unchanged (does not contain q1)"


@pytest.mark.asyncio
async def test_update_queue_bumps_config_version(state_manager, redis):
    """PUT /queues/{name} updates config:version so other processes drop their cache."""
    version_before = await redis.get("config:version")

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.put("/queues/default", json={"name": "default", "max_concurrent": 3})

    assert response.status_code == 200
    version_after = await redis.get("config:version")
    assert version_after is not None
    assert version_before != version_after


@pytest.mark.asyncio
async def test_delete_queue_bumps_config_version(state_manager, redis):
    """DELETE /queues/{name} updates config:version too."""
    version_before = await redis.get("config:version")

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        # force: the guard is covered elsewhere, and the dummy task state cannot list tasks.
        response = await client.delete("/queues/default?force=true")

    assert response.status_code == 200
    version_after = await redis.get("config:version")
    assert version_after is not None
    assert version_before != version_after


# ── submit_task: TaskException branch ────────────────────────────────────────


@pytest.mark.asyncio
async def test_submit_task_raises_400_on_task_exception():
    """POST /submit-task returns 400 when the state manager raises TaskException."""
    mock_sm = MagicMock()
    mock_sm.refresh_config_if_stale = AsyncMock(return_value=False)
    mock_sm.get_queue_config = AsyncMock(return_value=QueueConfig(name="default"))
    mock_sm.submit_task = AsyncMock(side_effect=TaskException("bad params"))

    async def task_function(foo: int) -> None: ...

    test_task_config = TaskConfig(name="Test Task", function=task_function)
    task_data = Task(id=ULID1, name="Test Task", status="unsubmitted", parameters={"foo": 42})

    with (
        patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm),
        patch("jobbers.registry.get_task_config", return_value=test_task_config),
    ):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post(
                "/submit-task", json=task_data.model_dump(mode="json", exclude_unset=True)
            )

    assert response.status_code == 400
    assert "bad params" in response.json()["detail"]


@pytest.mark.asyncio
async def test_submit_task_raises_429_on_rate_limited_error():
    """POST /submit-task returns 429 when the state manager raises TaskRateLimitedError."""
    mock_sm = MagicMock()
    mock_sm.refresh_config_if_stale = AsyncMock(return_value=False)
    mock_sm.get_queue_config = AsyncMock(return_value=QueueConfig(name="default"))
    mock_sm.submit_task = AsyncMock(side_effect=TaskRateLimitedError("queue is full"))

    async def task_function(foo: int) -> None: ...

    test_task_config = TaskConfig(name="Test Task", function=task_function)
    task_data = Task(id=ULID1, name="Test Task", status="unsubmitted", parameters={"foo": 42})

    with (
        patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm),
        patch("jobbers.registry.get_task_config", return_value=test_task_config),
    ):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post(
                "/submit-task", json=task_data.model_dump(mode="json", exclude_unset=True)
            )

    assert response.status_code == 429
    assert "queue is full" in response.json()["detail"]


# ── schedule_task route ───────────────────────────────────────────────────────

RUN_AT = dt.datetime(2026, 3, 18, 12, 0, 0, tzinfo=dt.UTC)


@pytest.mark.asyncio
async def test_schedule_task_valid(state_manager):
    """POST /schedule-task schedules the task and returns 200 with task summary and run_at."""

    async def task_function(foo: int) -> None: ...

    test_task_config = TaskConfig(name="Test Task", function=task_function)
    task_data = Task(id=ULID1, name="Test Task", queue="default", parameters={"foo": 1})

    with patch("jobbers.registry.get_task_config", return_value=test_task_config):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post(
                "/schedule-task",
                json={
                    "task": task_data.model_dump(mode="json", exclude_unset=True),
                    "run_at": RUN_AT.isoformat(),
                },
            )

    assert response.status_code == 200
    data = response.json()
    assert data["message"] == "Task scheduled successfully"
    assert data["task"]["id"] == str(ULID1)
    assert data["run_at"] == RUN_AT.isoformat()

    scheduled = await state_manager.task_scheduler.get_by_filter(queue="default")
    assert len(scheduled) == 1
    assert scheduled[0][0].id == ULID1


@pytest.mark.asyncio
async def test_schedule_task_invalid_params_returns_400():
    """POST /schedule-task returns 400 when task parameters fail validation."""

    async def task_function(foo: int) -> None: ...

    test_task_config = TaskConfig(name="Test Task", function=task_function)
    task_data = Task(id=ULID1, name="Test Task", queue="default", parameters={"foo": "not_an_int"})

    with patch("jobbers.registry.get_task_config", return_value=test_task_config):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post(
                "/schedule-task",
                json={
                    "task": task_data.model_dump(mode="json", exclude_unset=True),
                    "run_at": RUN_AT.isoformat(),
                },
            )

    assert response.status_code == 400


@pytest.mark.asyncio
async def test_schedule_task_unknown_task_returns_400():
    """POST /schedule-task returns 400 when the task name is not registered."""
    task_data = Task(id=ULID1, name="nonexistent_task", queue="default", parameters={})

    with patch("jobbers.registry.get_task_config", return_value=None):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post(
                "/schedule-task",
                json={
                    "task": task_data.model_dump(mode="json", exclude_unset=True),
                    "run_at": RUN_AT.isoformat(),
                },
            )

    assert response.status_code == 400
    assert "nonexistent_task" in response.json()["detail"]


# ── DAG run listing and detail routes ─────────────────────────────────────────

DAG_RUN_ID = ULID.from_str("01JQC31AJP7TSA9X8AEP64XG09")
SUBMITTED_AT = dt.datetime(2026, 4, 12, 10, 0, 0, tzinfo=dt.UTC)


@pytest.mark.asyncio
async def test_list_dags_empty(state_manager):
    """GET /dags returns an empty list when no DAG runs exist."""
    state_manager.list_dag_runs = AsyncMock(return_value=([], 0))

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/dags")

    assert response.status_code == 200
    data = response.json()
    assert data["total"] == 0
    assert data["dags"] == []


@pytest.mark.asyncio
async def test_list_dags_returns_runs(state_manager):
    """GET /dags returns DAG runs with dag_run_id, name, status, and submitted_at."""
    run = DAGRunSummary(
        dag_run_id=DAG_RUN_ID, name="my-run", status=DagRunStatus.RUNNING, submitted_at=SUBMITTED_AT
    )
    state_manager.list_dag_runs = AsyncMock(return_value=([run], 1))

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/dags")

    assert response.status_code == 200
    data = response.json()
    assert data["total"] == 1
    assert len(data["dags"]) == 1
    assert data["dags"][0]["dag_run_id"] == str(DAG_RUN_ID)
    assert data["dags"][0]["name"] == "my-run"
    assert data["dags"][0]["status"] == "running"
    assert data["dags"][0]["submitted_at"] == SUBMITTED_AT.isoformat()


@pytest.mark.asyncio
async def test_list_dags_passes_pagination(state_manager):
    """GET /dags forwards offset and limit query params as a DAGRunPagination object."""
    state_manager.list_dag_runs = AsyncMock(return_value=([], 0))

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/dags", params={"offset": 10, "limit": 25})

    assert response.status_code == 200
    state_manager.list_dag_runs.assert_called_once_with(DAGRunPagination(offset=10, limit=25))


@pytest.mark.asyncio
async def test_get_dag_found(state_manager):
    """GET /dags/{dag_run_id} returns run details, name, status, and task IDs."""
    detail = DAGRunDetail(
        dag_run_id=DAG_RUN_ID,
        name="my-run",
        status=DagRunStatus.PARTIAL_FAILURE,
        submitted_at=SUBMITTED_AT,
        task_ids=[ULID1, ULID2],
    )
    state_manager.get_dag_run = AsyncMock(return_value=detail)

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(f"/dags/{DAG_RUN_ID}")

    assert response.status_code == 200
    data = response.json()
    assert data["dag_run_id"] == str(DAG_RUN_ID)
    assert data["name"] == "my-run"
    assert data["status"] == "partial_failure"
    assert data["submitted_at"] == SUBMITTED_AT.isoformat()
    assert data["task_ids"] == [str(ULID1), str(ULID2)]


@pytest.mark.asyncio
async def test_get_dag_not_found(state_manager):
    """GET /dags/{dag_run_id} returns 404 when the run does not exist."""
    state_manager.get_dag_run = AsyncMock(return_value=None)

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(f"/dags/{DAG_RUN_ID}")

    assert response.status_code == 404


@pytest.mark.asyncio
async def test_cancel_dag_not_found(state_manager):
    """POST /dags/{dag_run_id}/cancel returns 404 when the run does not exist."""
    state_manager.request_dag_cancellation = AsyncMock(return_value=None)

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(f"/dags/{DAG_RUN_ID}/cancel")

    assert response.status_code == 404


@pytest.mark.asyncio
async def test_cancel_dag_default_response_omits_task_breakdown(state_manager):
    """POST /dags/{dag_run_id}/cancel returns the aggregate summary without a per-task list by default."""
    from jobbers.models.dag import DAGCancelResult, DAGCancelTaskResult

    result = DAGCancelResult(
        dag_run_id=DAG_RUN_ID,
        already_terminal=1,
        cancelled_immediately=2,
        signalled_running=3,
        tasks=[
            DAGCancelTaskResult(task_id=ULID1, status="cancelled"),
            DAGCancelTaskResult(task_id=ULID2, status="signalled"),
        ],
    )
    state_manager.request_dag_cancellation = AsyncMock(return_value=result)

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(f"/dags/{DAG_RUN_ID}/cancel")

    assert response.status_code == 200
    data = response.json()
    assert data == {
        "dag_run_id": str(DAG_RUN_ID),
        "already_terminal": 1,
        "cancelled_immediately": 2,
        "signalled_running": 3,
    }
    state_manager.request_dag_cancellation.assert_called_once_with(DAG_RUN_ID)


@pytest.mark.asyncio
async def test_cancel_dag_verbose_includes_task_breakdown(state_manager):
    """POST /dags/{dag_run_id}/cancel?verbose=true includes the per-task breakdown."""
    from jobbers.models.dag import DAGCancelResult, DAGCancelTaskResult

    result = DAGCancelResult(
        dag_run_id=DAG_RUN_ID,
        already_terminal=0,
        cancelled_immediately=1,
        signalled_running=1,
        tasks=[
            DAGCancelTaskResult(task_id=ULID1, status="cancelled"),
            DAGCancelTaskResult(task_id=ULID2, status="signalled"),
        ],
    )
    state_manager.request_dag_cancellation = AsyncMock(return_value=result)

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(f"/dags/{DAG_RUN_ID}/cancel", params={"verbose": "true"})

    assert response.status_code == 200
    data = response.json()
    assert data["tasks"] == [
        {"task_id": str(ULID1), "status": "cancelled"},
        {"task_id": str(ULID2), "status": "signalled"},
    ]


@pytest.mark.asyncio
async def test_resume_check_dag_returns_precheck_result(state_manager):
    """GET /dags/{dag_run_id}/resume-check returns the precheck's resumable/reason/stuck_task_ids."""
    from jobbers.models.dag import DAGResumePrecheck

    state_manager.can_resume_dag_run = AsyncMock(
        return_value=DAGResumePrecheck(
            dag_run_id=DAG_RUN_ID, resumable=True, reason=None, stuck_task_ids=[ULID1, ULID2]
        )
    )

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(f"/dags/{DAG_RUN_ID}/resume-check")

    assert response.status_code == 200
    assert response.json() == {
        "dag_run_id": str(DAG_RUN_ID),
        "resumable": True,
        "reason": None,
        "stuck_task_ids": [str(ULID1), str(ULID2)],
    }
    state_manager.can_resume_dag_run.assert_called_once_with(DAG_RUN_ID)


@pytest.mark.asyncio
async def test_resume_dag_not_found_returns_404(state_manager):
    """POST /dags/{dag_run_id}/resume returns 404 when the run was never registered."""
    from jobbers.models.dag import DAGResumePrecheck

    state_manager.can_resume_dag_run = AsyncMock(
        return_value=DAGResumePrecheck(
            dag_run_id=DAG_RUN_ID, resumable=False, reason="dag_run_not_found_or_expired"
        )
    )

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(f"/dags/{DAG_RUN_ID}/resume")

    assert response.status_code == 404


@pytest.mark.asyncio
async def test_resume_dag_not_resumable_returns_409_with_reason(state_manager):
    """POST /dags/{dag_run_id}/resume returns 409 with the precheck's reason for other non-resumable cases."""
    from jobbers.models.dag import DAGResumePrecheck

    state_manager.can_resume_dag_run = AsyncMock(
        return_value=DAGResumePrecheck(dag_run_id=DAG_RUN_ID, resumable=False, reason="no_stuck_tasks")
    )

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(f"/dags/{DAG_RUN_ID}/resume")

    assert response.status_code == 409
    assert response.json()["detail"] == "no_stuck_tasks"


@pytest.mark.asyncio
async def test_resume_dag_success_returns_resumed_task_ids(state_manager):
    """POST /dags/{dag_run_id}/resume returns the resumed task IDs on success."""
    from jobbers.models.dag import DAGResumePrecheck, DAGResumeResult

    state_manager.can_resume_dag_run = AsyncMock(
        return_value=DAGResumePrecheck(dag_run_id=DAG_RUN_ID, resumable=True, stuck_task_ids=[ULID1])
    )
    state_manager.resume_dag_run = AsyncMock(
        return_value=DAGResumeResult(dag_run_id=DAG_RUN_ID, resumed_task_ids=[ULID1])
    )

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(f"/dags/{DAG_RUN_ID}/resume")

    assert response.status_code == 200
    assert response.json() == {"dag_run_id": str(DAG_RUN_ID), "resumed_task_ids": [str(ULID1)]}
    state_manager.resume_dag_run.assert_called_once_with(DAG_RUN_ID)


@pytest.mark.asyncio
async def test_resume_dag_race_between_precheck_and_resume_returns_409(state_manager):
    """A TaskException raised by resume_dag_run itself (post-precheck race) still surfaces as 409."""
    from jobbers.models.dag import DAGResumePrecheck

    state_manager.can_resume_dag_run = AsyncMock(
        return_value=DAGResumePrecheck(dag_run_id=DAG_RUN_ID, resumable=True, stuck_task_ids=[ULID1])
    )
    state_manager.resume_dag_run = AsyncMock(
        side_effect=TaskException("DAG run is not resumable: no_stuck_tasks")
    )

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(f"/dags/{DAG_RUN_ID}/resume")

    assert response.status_code == 409


# ── Queue existence validation ────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_set_queues_rejects_unknown_queue():
    """POST /queues/{role} returns 400 when any requested queue does not exist."""
    mock_sm = MagicMock()
    mock_sm.get_all_queues = AsyncMock(return_value=["default"])

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post("/queues/myrole", json=["default", "ghost_queue"])

    assert response.status_code == 400
    assert "ghost_queue" in response.json()["detail"]
    mock_sm.save_role.assert_not_called()


@pytest.mark.asyncio
async def test_create_role_rejects_unknown_queue():
    """POST /roles returns 400 when any requested queue does not exist."""
    mock_sm = MagicMock()
    mock_sm.get_all_queues = AsyncMock(return_value=["default"])

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post("/roles", json={"name": "newrole", "queues": ["default", "nope"]})

    assert response.status_code == 400
    assert "nope" in response.json()["detail"]
    mock_sm.create_role.assert_not_called()


@pytest.mark.asyncio
async def test_create_role_conflict_returns_409_when_existing_role_has_zero_queues(state_manager):
    """
    POST /roles returns 409 even if the existing role currently has no queues assigned.

    Previously the existence check used get_queues(), which is falsy for a role with zero
    queues -- indistinguishable from "doesn't exist" -- so re-"creating" it silently reset it.
    """
    await state_manager.routing.save_queue_config(QueueConfig(name="default"))
    await state_manager.routing.save_role("myrole", set())

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post("/roles", json={"name": "myrole", "queues": ["default"]})

    assert response.status_code == 409
    # The existing (empty) role must be untouched by the rejected create.
    assert await state_manager.routing.get_queues("myrole") == set()


@pytest.mark.asyncio
async def test_update_role_rejects_unknown_queue():
    """PUT /roles/{name} returns 400 when any requested queue does not exist."""
    mock_sm = MagicMock()
    mock_sm.get_all_roles = AsyncMock(return_value=["myrole"])
    mock_sm.get_all_queues = AsyncMock(return_value=["default"])

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.put("/roles/myrole", json=["default", "missing"])

    assert response.status_code == 400
    assert "missing" in response.json()["detail"]
    mock_sm.save_role.assert_not_called()


# ── task-status additional branches ──────────────────────────────────────────


@pytest.mark.asyncio
async def test_get_task_status_scheduled_includes_scheduled_at(state_manager):
    """GET /task-status/{id} includes scheduled_at when the task is SCHEDULED."""
    run_at = dt.datetime(2025, 6, 1, tzinfo=dt.UTC)
    task = Task(id=ULID1, name="my_task", queue="default", status="scheduled", submitted_at=FROZEN_TIME)
    await state_manager.task_state.save_task(task)
    # Seed into the scheduler so get_run_at returns a value
    pipe = state_manager.task_scheduler.pipeline(transaction=True)
    state_manager.task_scheduler.stage_add(pipe, task, run_at)
    await pipe.execute()

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(f"/task-status/{ULID1}")

    assert response.status_code == 200
    data = response.json()
    assert "scheduled_at" in data
    assert data["scheduled_at"] == run_at.isoformat()


@pytest.mark.asyncio
async def test_get_task_status_dag_root_includes_diagram(state_manager):
    """GET /task-status/{id} includes dag_diagram when the task has dag_callbacks set."""
    from jobbers.models.dag import DAGTaskSpec, SimpleCallback

    child_spec = DAGTaskSpec(name="child_task", queue="default")
    task = Task(
        id=ULID1,
        name="root_task",
        queue="default",
        status="submitted",
        submitted_at=FROZEN_TIME,
        dag_callbacks=[SimpleCallback(task=child_spec)],
    )
    await state_manager.task_state.save_task(task)

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(f"/task-status/{ULID1}")

    assert response.status_code == 200
    data = response.json()
    assert "dag_diagram" in data
    assert "root_task" in data["dag_diagram"]
    # The plan as data, which the run views build from.
    assert [cb["type"] for cb in data["dag_callbacks"]] == ["simple"]
    assert data["dag_callbacks"][0]["task"]["name"] == "child_task"


@pytest.mark.asyncio
async def test_get_task_status_includes_run_placement(state_manager):
    """GET /task-status/{id} reports parent_ids and scope_id, which the run views attach arms by."""
    parent, scope = ULID(), ULID()
    task = Task(
        id=ULID1,
        name="arm_task",
        version=3,
        status="submitted",
        submitted_at=FROZEN_TIME,
        parent_ids=[parent],
        scope_id=scope,
    )
    await state_manager.task_state.save_task(task)

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(f"/task-status/{ULID1}")

    assert response.status_code == 200
    data = response.json()
    assert data["version"] == 3
    assert data["parent_ids"] == [str(parent)]
    assert data["scope_id"] == str(scope)
    # The run views pair an arm instance with its template through this.
    assert data["dag_callbacks"] == []


@pytest.mark.asyncio
async def test_get_task_status_top_level_task_has_no_scope(state_manager):
    """A top-level task reports an empty parent list and a null scope."""
    task = Task(id=ULID1, name="root_task", status="submitted", submitted_at=FROZEN_TIME)
    await state_manager.task_state.save_task(task)

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(f"/task-status/{ULID1}")

    data = response.json()
    assert data["parent_ids"] == []
    assert data["scope_id"] is None


# ── DLQ resubmit with task_version filter ────────────────────────────────────


@pytest.mark.asyncio
async def test_resubmit_from_dlq_by_filter_with_task_version():
    """POST /dead-letter-queue/resubmit passes task_version to get_by_filter."""
    task = Task(id=ULID1, name="My Task", version=2, status="failed", parameters={})

    mock_sm = MagicMock()
    mock_sm.dead_queue.get_by_filter = AsyncMock(return_value=[task])
    mock_sm.resubmit_dead_tasks = AsyncMock(return_value=[task])

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post(
                "/dead-letter-queue/resubmit",
                json={"queue": "default", "task_name": "My Task", "task_version": 2},
            )

    assert response.status_code == 200
    mock_sm.dead_queue.get_by_filter.assert_called_once_with(
        queue="default",
        task_name="My Task",
        task_version=2,
        limit=100,
    )


# ── submit-dag with unregistered task ────────────────────────────────────────


@pytest.mark.asyncio
async def test_submit_dag_with_unregistered_task_returns_400():
    """POST /submit-dag returns 400 when the diagram references a task not in the registry."""
    diagram = 'flowchart TD\n  A["totally_unregistered_xyz@1"]'

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post("/submit-dag", json={"diagram": diagram})

    assert response.status_code == 400
    assert "totally_unregistered_xyz" in response.json()["detail"]


@pytest.mark.asyncio
async def test_submit_dag_with_singular_from_parent_fan_in_returns_400():
    """
    A mermaid fan-in wired to a singular FromParent param is a clean 400, not an unhandled 500.

    FanInCardinalityError is a ValueError, not a MermaidParseError -- the route must catch
    both, or this diverges from every other diagram validation error (which returns 400).
    """
    diagram = 'flowchart TD\n  A["branch_a"]\n  B["branch_b"]\n  C["collector"]\n  A --> C\n  B --> C'

    async def collector_fn(rows: Annotated[int, FromParent("rows")], **kwargs: object) -> None: ...

    test_task_config = TaskConfig(name="collector", version=0, function=collector_fn)

    with patch("jobbers.registry.get_task_config", return_value=test_task_config):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post("/submit-dag", json={"diagram": diagram})

    assert response.status_code == 400
    assert "singular FromParent" in response.json()["detail"]


@pytest.mark.asyncio
async def test_submit_dag_raises_429_on_rate_limited_error():
    """POST /submit-dag returns 429 when the state manager raises TaskRateLimitedError."""
    diagram = 'flowchart TD\n  A["my_task@1"]'

    async def task_function(**kwargs: object) -> None: ...

    test_task_config = TaskConfig(name="my_task", version=1, function=task_function)
    mock_sm = MagicMock()
    mock_sm.submit_dag = AsyncMock(side_effect=TaskRateLimitedError("queue is full"))

    with (
        patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm),
        patch("jobbers.registry.get_task_config", return_value=test_task_config),
    ):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post("/submit-dag", json={"diagram": diagram})

    assert response.status_code == 429
    assert "queue is full" in response.json()["detail"]


@pytest.mark.asyncio
async def test_submit_dag_returns_400_for_a_multi_root_dag_on_a_rate_limited_queue():
    """POST /submit-dag returns 400 when the state manager refuses a multi-root DAG over a rate limit."""
    diagram = 'flowchart TD\n  A["my_task@1"]\n  B["my_task@1"]'

    async def task_function(**kwargs: object) -> None: ...

    test_task_config = TaskConfig(name="my_task", version=1, function=task_function)
    mock_sm = MagicMock()
    mock_sm.submit_dag = AsyncMock(side_effect=RateLimitedMultiRootDAGError("single root"))

    with (
        patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm),
        patch("jobbers.registry.get_task_config", return_value=test_task_config),
    ):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post("/submit-dag", json={"diagram": diagram})

    assert response.status_code == 400
    assert "single root" in response.json()["detail"]


@pytest.mark.asyncio
async def test_submit_dag_defaults_name_to_dag_run_id():
    """POST /submit-dag with no name field succeeds; the run's name defaults to its dag_run_id."""
    diagram = 'flowchart TD\n  A["my_task@1"]'

    async def task_function(**kwargs: object) -> None: ...

    test_task_config = TaskConfig(name="my_task", version=1, function=task_function)
    captured: dict[str, object] = {}

    async def fake_submit_dag(*roots: object, name: str, dag_run_id: ULID | None = None) -> tuple[ULID, list]:
        captured["name"] = name
        captured["dag_run_id"] = dag_run_id
        return dag_run_id, []

    mock_sm = MagicMock()
    mock_sm.submit_dag = AsyncMock(side_effect=fake_submit_dag)

    with (
        patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm),
        patch("jobbers.registry.get_task_config", return_value=test_task_config),
    ):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post("/submit-dag", json={"diagram": diagram})

    assert response.status_code == 200
    assert response.json()["dag_run_id"] == str(captured["dag_run_id"])
    assert captured["name"] == str(captured["dag_run_id"])


# ── Cron DAG CRUD happy paths ─────────────────────────────────────────────────


def _registered_cron_task_config() -> TaskConfig:
    async def task_function(**kwargs: object) -> None: ...

    return TaskConfig(name="my_task", version=1, function=task_function)


@pytest.mark.asyncio
async def test_create_cron_dag_success(state_manager):
    """POST /cron-dags persists the entry and returns its full representation."""
    diagram = 'flowchart TD\n  A["my_task@1"]'

    with patch("jobbers.registry.get_task_config", return_value=_registered_cron_task_config()):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post(
                "/cron-dags",
                json={"name": "nightly", "cron_expr": "0 6 * * *", "diagram": diagram},
            )

    assert response.status_code == 201
    data = response.json()
    assert data["name"] == "nightly"
    assert data["cron_expr"] == "0 6 * * *"
    assert data["enabled"] is True
    assert data["concurrency_policy"] == "always"
    assert data["next_run_at"] is not None

    stored = await state_manager.cron_dag_scheduler.get(ULID.from_str(data["id"]))
    assert stored is not None
    assert stored.name == "nightly"


@pytest.mark.asyncio
async def test_list_cron_dags_returns_created_entries(state_manager):
    """GET /cron-dags lists previously created entries with a total count."""
    diagram = 'flowchart TD\n  A["my_task@1"]'

    with patch("jobbers.registry.get_task_config", return_value=_registered_cron_task_config()):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            await client.post(
                "/cron-dags", json={"name": "first", "cron_expr": "0 6 * * *", "diagram": diagram}
            )
            await client.post(
                "/cron-dags", json={"name": "second", "cron_expr": "0 7 * * *", "diagram": diagram}
            )
            response = await client.get("/cron-dags")

    assert response.status_code == 200
    data = response.json()
    assert data["total"] == 2
    assert {e["name"] for e in data["cron_dags"]} == {"first", "second"}


@pytest.mark.asyncio
async def test_get_cron_dag_returns_entry(state_manager):
    """GET /cron-dags/{id} returns 200 with the entry's full representation."""
    diagram = 'flowchart TD\n  A["my_task@1"]'

    with patch("jobbers.registry.get_task_config", return_value=_registered_cron_task_config()):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            create_response = await client.post(
                "/cron-dags", json={"name": "nightly", "cron_expr": "0 6 * * *", "diagram": diagram}
            )
            cron_id = create_response.json()["id"]
            response = await client.get(f"/cron-dags/{cron_id}")

    assert response.status_code == 200
    assert response.json()["id"] == cron_id
    assert response.json()["name"] == "nightly"


@pytest.mark.asyncio
async def test_get_cron_dag_not_found_returns_404(state_manager):
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(f"/cron-dags/{ULID1}")

    assert response.status_code == 404
    assert str(ULID1) in response.json()["detail"]


@pytest.mark.asyncio
async def test_update_cron_dag_success(state_manager):
    """PUT /cron-dags/{id} replaces the diagram/settings but preserves id and created_at."""
    diagram = 'flowchart TD\n  A["my_task@1"]'

    with patch("jobbers.registry.get_task_config", return_value=_registered_cron_task_config()):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            create_response = await client.post(
                "/cron-dags", json={"name": "nightly", "cron_expr": "0 6 * * *", "diagram": diagram}
            )
            cron_id = create_response.json()["id"]
            created_at = create_response.json()["created_at"]

            response = await client.put(
                f"/cron-dags/{cron_id}",
                json={
                    "name": "nightly-updated",
                    "cron_expr": "0 7 * * *",
                    "diagram": diagram,
                    "enabled": False,
                },
            )

    assert response.status_code == 200
    data = response.json()
    assert data["id"] == cron_id
    assert data["created_at"] == created_at
    assert data["name"] == "nightly-updated"
    assert data["cron_expr"] == "0 7 * * *"
    assert data["enabled"] is False

    stored = await state_manager.cron_dag_scheduler.get(ULID.from_str(cron_id))
    assert stored is not None
    assert stored.cron_expr == "0 7 * * *"


@pytest.mark.asyncio
async def test_delete_cron_dag_success(state_manager):
    """DELETE /cron-dags/{id} removes the entry; a subsequent GET returns 404."""
    diagram = 'flowchart TD\n  A["my_task@1"]'

    with patch("jobbers.registry.get_task_config", return_value=_registered_cron_task_config()):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            create_response = await client.post(
                "/cron-dags", json={"name": "nightly", "cron_expr": "0 6 * * *", "diagram": diagram}
            )
            cron_id = create_response.json()["id"]

            delete_response = await client.delete(f"/cron-dags/{cron_id}")
            get_response = await client.get(f"/cron-dags/{cron_id}")

    assert delete_response.status_code == 200
    assert cron_id in delete_response.json()["message"]
    assert get_response.status_code == 404


# ── PUT /cron-dags/{id} branches ─────────────────────────────────────────────


@pytest.mark.asyncio
async def test_update_cron_dag_not_found_returns_404():
    """PUT /cron-dags/{id} returns 404 when the cron DAG does not exist."""
    mock_sm = MagicMock()
    mock_sm.cron_dag_scheduler.get = AsyncMock(return_value=None)

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.put(
                f"/cron-dags/{ULID1}",
                json={
                    "name": "updated",
                    "cron_expr": "0 * * * *",
                    "diagram": 'flowchart TD\n  A["my_task@1"]',
                },
            )

    assert response.status_code == 404
    assert str(ULID1) in response.json()["detail"]


@pytest.mark.asyncio
async def test_update_cron_dag_invalid_cron_expr_returns_400():
    """PUT /cron-dags/{id} returns 400 when cron_expr is not a valid cron expression."""
    from jobbers.models.cron_dag import CronDAGEntry
    from jobbers.models.dag import DAGTaskSpec

    existing = CronDAGEntry(
        name="existing",
        cron_expr="0 * * * *",
        dag_spec=DAGTaskSpec(name="my_task"),
    )
    mock_sm = MagicMock()
    mock_sm.cron_dag_scheduler.get = AsyncMock(return_value=existing)

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.put(
                f"/cron-dags/{existing.id}",
                json={
                    "name": "updated",
                    "cron_expr": "not a cron expression",
                    "diagram": 'flowchart TD\n  A["my_task@1"]',
                },
            )

    assert response.status_code == 400
    assert "cron" in response.json()["detail"].lower()


@pytest.mark.asyncio
async def test_create_cron_dag_with_unregistered_task_returns_400():
    """POST /cron-dags returns 400 when the diagram references a task not in the registry."""
    diagram = 'flowchart TD\n  A["totally_unregistered_xyz@1"]'

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(
            "/cron-dags",
            json={"name": "bad", "cron_expr": "0 * * * *", "diagram": diagram},
        )

    assert response.status_code == 400
    assert "totally_unregistered_xyz" in response.json()["detail"]


@pytest.mark.asyncio
async def test_update_cron_dag_with_unregistered_task_returns_400():
    """PUT /cron-dags/{id} returns 400 when the diagram references a task not in the registry."""
    from jobbers.models.cron_dag import CronDAGEntry
    from jobbers.models.dag import DAGTaskSpec

    existing = CronDAGEntry(
        name="existing",
        cron_expr="0 * * * *",
        dag_spec=DAGTaskSpec(name="my_task"),
    )
    mock_sm = MagicMock()
    mock_sm.cron_dag_scheduler.get = AsyncMock(return_value=existing)
    diagram = 'flowchart TD\n  A["totally_unregistered_xyz@1"]'

    with patch("jobbers.task_routes.db.get_state_manager", return_value=mock_sm):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.put(
                f"/cron-dags/{existing.id}",
                json={"name": "updated", "cron_expr": "0 * * * *", "diagram": diagram},
            )

    assert response.status_code == 400
    assert "totally_unregistered_xyz" in response.json()["detail"]


# ── router node validation ────────────────────────────────────────────────────


ROUTER_DIAGRAM = """
flowchart TD
    A["router_root"]
    R{"pick_branch"}
    B["branch_one"]
    C["branch_two"]

    A --> R
    R --> B
    R -->|heavy| C
"""


@pytest.fixture
def router_dag_registry():
    """Register the tasks and router that ROUTER_DIAGRAM refers to."""
    from jobbers.registry import register_router, register_task, reset_registry

    reset_registry()
    for name in ("router_root", "branch_one", "branch_two"):

        @register_task(name=name, version=0)
        async def _task(**kwargs):  # pragma: no cover - never executed
            return {}

    @register_router(name="pick_branch", version=0)
    def _router(results):  # pragma: no cover - never executed
        return "branch_one"

    yield
    reset_registry()


@pytest.mark.asyncio
@pytest.mark.usefixtures("router_dag_registry")
async def test_submit_dag_with_unregistered_router_returns_400():
    """A diagram naming a router that is not in the registry is rejected."""
    from jobbers.registry import _router_function_map

    _router_function_map.clear()  # tasks stay registered; only the router is missing

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post("/submit-dag", json={"diagram": ROUTER_DIAGRAM})

    assert response.status_code == 400
    detail = response.json()["detail"]
    assert "pick_branch" in detail
    assert "@register_router" in detail


@pytest.mark.asyncio
@pytest.mark.usefixtures("router_dag_registry")
async def test_submit_dag_with_unregistered_router_candidate_returns_400():
    """A candidate task missing from the registry is rejected even though the router exists."""
    diagram = ROUTER_DIAGRAM.replace('C["branch_two"]', 'C["totally_unregistered_xyz"]')

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post("/submit-dag", json={"diagram": diagram})

    assert response.status_code == 400
    assert "totally_unregistered_xyz" in response.json()["detail"]


@pytest.mark.asyncio
@pytest.mark.usefixtures("router_dag_registry")
async def test_submit_dag_with_router_succeeds(state_manager):
    """A fully registered router diagram submits and returns its root task id."""
    await state_manager.routing.save_queue_config(QueueConfig(name="heavy"))
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post("/submit-dag", json={"diagram": ROUTER_DIAGRAM})

    assert response.status_code == 200, response.json()
    body = response.json()
    assert len(body["root_task_ids"]) == 1

    # The root's stored spec carries the router, and GET renders it back as a rhombus.
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        detail = await client.get(f"/task-status/{body['root_task_ids'][0]}")
    assert detail.status_code == 200
    diagram = detail.json()["dag_diagram"]
    assert '{"pick_branch"}:::router' in diagram
    assert "-->|heavy| " in diagram


@pytest.mark.asyncio
@pytest.mark.usefixtures("router_dag_registry")
async def test_submit_dag_naming_a_missing_queue_returns_400(state_manager):
    """ROUTER_DIAGRAM sends one candidate to queue 'heavy', which does not exist here."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post("/submit-dag", json={"diagram": ROUTER_DIAGRAM})

    assert response.status_code == 400
    assert "heavy" in response.json()["detail"]


@pytest.mark.asyncio
@pytest.mark.usefixtures("router_dag_registry")
async def test_create_cron_dag_naming_a_missing_queue_returns_400(state_manager):
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(
            "/cron-dags", json={"name": "c", "cron_expr": "0 * * * *", "diagram": ROUTER_DIAGRAM}
        )

    assert response.status_code == 400
    assert "heavy" in response.json()["detail"]


@pytest.mark.asyncio
@pytest.mark.usefixtures("router_dag_registry")
async def test_create_cron_dag_with_unregistered_router_returns_400():
    """POST /cron-dags applies the same router registry check as /submit-dag."""
    from jobbers.registry import _router_function_map

    _router_function_map.clear()

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(
            "/cron-dags",
            json={"name": "bad", "cron_expr": "0 * * * *", "diagram": ROUTER_DIAGRAM},
        )

    assert response.status_code == 400
    assert "pick_branch" in response.json()["detail"]


# A router nested inside a candidate's subtree: `branch_one` is a candidate of the
# top-level router and has a router of its own. Validation reaches these specs through
# _validate_spec_against_registry rather than the top-level DAGNode walker.
NESTED_ROUTER_DIAGRAM = """
flowchart TD
    A["router_root"]
    R{"pick_branch"}
    B["branch_one"]
    C["branch_two"]
    R2{"pick_branch"}
    D["branch_one"]
    E["branch_two"]

    A --> R
    R --> B
    R -->|heavy| C
    B --> R2
    R2 --> D
    R2 --> E
"""
