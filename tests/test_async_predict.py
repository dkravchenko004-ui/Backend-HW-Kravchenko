from uuid import UUID

import asyncpg
import pytest

import settings
from dependencies import get_async_moderation_service
from main import app
from repositories.outbox import OutboxRepository
from services.async_moderation import AsyncModerationService
from services.moderation import ModerationServiceError
from tests.db_helpers import fetch_outbox_event, fetch_task
from clients.postgres import get_pg_connection


@pytest.mark.integration
@pytest.mark.anyio
async def test_async_predict_creates_task_and_outbox_event(async_client, create_item, db_cleanup):
    item = await create_item()

    response = await async_client.post("/async_predict", json={"item_id": item.id})

    assert response.status_code == 200
    body = response.json()
    assert set(body) == {"task_id", "status"}
    assert body["status"] == "pending"
    task_id = body["task_id"]
    db_cleanup.task_ids.append(task_id)

    task = await fetch_task(task_id)
    assert task["item_id"] == item.id
    assert task["status"] == "pending"
    assert task["is_violation"] is None
    assert task["error_message"] is None
    assert task["processed_at"] is None

    event = await fetch_outbox_event(task_id)
    assert event is not None
    assert event["topic"] == settings.MODERATION_TOPIC
    assert event["key"] == str(item.id)
    assert event["published_at"] is None
    payload = event["payload"]
    assert set(payload) == {"event_id", "task_id", "item_id", "created_at"}
    assert UUID(payload["event_id"]) == event["event_id"]
    assert (payload["task_id"], payload["item_id"]) == (task_id, item.id)


@pytest.mark.integration
@pytest.mark.anyio
async def test_async_predict_missing_item_returns_404(async_client, missing_item_id):
    response = await async_client.post("/async_predict", json={"item_id": missing_item_id})

    assert response.status_code == 404
    assert response.json()["detail"] == "Item not found"
    async with get_pg_connection() as connection:
        count = await connection.fetchval(
            "SELECT count(*) FROM moderation_results WHERE item_id = $1::INTEGER", missing_item_id
        )
    assert count == 0


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"item_id": 0},
        {"item_id": -1},
        {"item_id": "10"},
        {"item_id": "abc"},
        {"item_id": 1.5},
        {"item_id": None},
        {"item_id": True},
        [1],
    ],
)
def test_async_predict_invalid_body_returns_400(client, body):
    response = client.post("/async_predict", json=body)

    assert response.status_code == 400


def test_async_predict_missing_body_returns_400(client):
    response = client.post("/async_predict")

    assert response.status_code == 400


class FailingOutboxRepository(OutboxRepository):
    async def insert(self, *args, **kwargs):
        raise asyncpg.PostgresError("outbox insert failed")


async def _tasks_count(item_id: int) -> int:
    async with get_pg_connection() as connection:
        return await connection.fetchval(
            "SELECT count(*) FROM moderation_results WHERE item_id = $1::INTEGER", item_id
        )


@pytest.mark.integration
@pytest.mark.anyio
async def test_outbox_failure_rolls_back_task(create_item):
    item = await create_item()
    service = AsyncModerationService(outbox=FailingOutboxRepository())

    with pytest.raises(ModerationServiceError):
        await service.create_task(item.id)

    assert await _tasks_count(item.id) == 0


@pytest.mark.integration
@pytest.mark.anyio
async def test_async_predict_outbox_failure_returns_500_without_task(async_client, create_item):
    item = await create_item()
    app.dependency_overrides[get_async_moderation_service] = lambda: AsyncModerationService(
        outbox=FailingOutboxRepository()
    )

    response = await async_client.post("/async_predict", json={"item_id": item.id})

    assert response.status_code == 500
    assert await _tasks_count(item.id) == 0
