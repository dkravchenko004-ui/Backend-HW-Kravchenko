import asyncio

import pytest
from prometheus_client import REGISTRY

import services.moderation as moderation
import settings
from tests.db_helpers import fetch_outbox_event


def test_request_id_is_returned(client):
    response = client.get("/", headers={"X-Request-ID": "trace-from-client"})

    assert response.status_code == 200
    assert response.headers["x-request-id"] == "trace-from-client"


def test_request_id_is_generated(client):
    response = client.get("/")

    assert response.status_code == 200
    assert response.headers["x-request-id"]


@pytest.mark.integration
@pytest.mark.anyio
async def test_async_predict_stores_trace_id(async_client, create_item, db_cleanup):
    item = await create_item()
    response = await async_client.post(
        "/async_predict",
        json={"item_id": item.id},
        headers={"X-Request-ID": "trace-async-1"},
    )

    assert response.status_code == 200
    assert response.headers["x-request-id"] == "trace-async-1"
    task_id = response.json()["task_id"]
    db_cleanup.task_ids.append(task_id)
    event = await fetch_outbox_event(task_id)
    db_cleanup.event_ids.append(event["event_id"])
    assert event["trace_id"] == "trace-async-1"


@pytest.mark.integration
@pytest.mark.anyio
async def test_busy_model_returns_503_with_retry_after(async_client, create_item, monkeypatch):
    monkeypatch.setattr(settings, "MODEL_MAX_CONCURRENCY", 1)
    monkeypatch.setattr(settings, "MODEL_QUEUE_TIMEOUT_S", 0.01)
    moderation._model_slots = None

    async def slow() -> None:
        await asyncio.sleep(0.2)

    monkeypatch.setattr(moderation, "pause_for_model", slow)
    first = await create_item()
    second = await create_item()
    rejected_before = REGISTRY.get_sample_value("model_rejected_total") or 0

    responses = await asyncio.gather(
        async_client.post("/simple_predict", params={"item_id": first.id}),
        async_client.post("/simple_predict", params={"item_id": second.id}),
    )

    statuses = sorted(response.status_code for response in responses)
    assert statuses == [200, 503]
    busy = next(response for response in responses if response.status_code == 503)
    assert busy.headers["retry-after"] == "1"
    rejected_after = REGISTRY.get_sample_value("model_rejected_total") or 0
    assert rejected_after == rejected_before + 1
    moderation._model_slots = None
