import pytest

from clients.postgres import get_pg_connection
from dependencies import get_async_moderation_service
from main import app
from repositories.moderation import RepositoryError
from repositories.moderation_results import ModerationResultRepository
from services.async_moderation import AsyncModerationService

results = ModerationResultRepository()


async def _complete(task_id: int) -> None:
    async with get_pg_connection() as connection:
        await results.mark_completed(connection, task_id, is_violation=True)


async def _fail(task_id: int) -> None:
    async with get_pg_connection() as connection:
        await results.mark_failed(connection, task_id, "PermanentModerationError: Item 1 not found")


async def _keep_pending(task_id: int) -> None:
    return None


@pytest.mark.integration
@pytest.mark.anyio
@pytest.mark.parametrize(
    ("transition", "expected"),
    [
        (_keep_pending, {"status": "pending", "is_violation": None, "error_message": None}),
        (_complete, {"status": "completed", "is_violation": True, "error_message": None}),
        (
            _fail,
            {
                "status": "failed",
                "is_violation": None,
                "error_message": "PermanentModerationError: Item 1 not found",
            },
        ),
    ],
    ids=["pending", "completed", "failed"],
)
async def test_moderation_result_statuses(async_client, create_task, transition, expected):
    task, _, _ = await create_task()
    await transition(task.id)

    response = await async_client.get(f"/moderation_result/{task.id}")

    assert response.status_code == 200
    assert response.json() == {"task_id": task.id, **expected}


@pytest.mark.integration
@pytest.mark.anyio
async def test_moderation_result_missing_task_returns_404(async_client, create_task):
    task, _, _ = await create_task()
    async with get_pg_connection() as connection:
        await connection.execute("DELETE FROM moderation_results WHERE id = $1::INTEGER", task.id)

    response = await async_client.get(f"/moderation_result/{task.id}")

    assert response.status_code == 404
    assert response.json()["detail"] == "Task not found"


@pytest.mark.integration
@pytest.mark.anyio
async def test_failed_does_not_overwrite_completed(create_task):
    task, _, _ = await create_task()
    await _complete(task.id)
    await _fail(task.id)

    stored = await results.get(task.id)

    assert stored.status == "completed"
    assert stored.error_message is None


@pytest.mark.parametrize("task_id", ["0", "-1", "abc", "1.5"])
def test_moderation_result_invalid_task_id_returns_400(client, task_id):
    response = client.get(f"/moderation_result/{task_id}")

    assert response.status_code == 400


class FailingResultRepository(ModerationResultRepository):
    async def get(self, task_id: int):
        raise RepositoryError("database unavailable")


def test_moderation_result_storage_error_returns_500(client):
    app.dependency_overrides[get_async_moderation_service] = lambda: AsyncModerationService(
        results=FailingResultRepository()
    )

    response = client.get("/moderation_result/1")

    assert response.status_code == 500
