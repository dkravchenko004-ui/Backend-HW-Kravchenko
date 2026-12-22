import asyncio

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

from clients.postgres import get_pg_connection
from clients.redis import get_redis
from dependencies import get_moderation_service
from models.moderation_results import TaskStatus
from repositories.items import ItemRepository
from repositories.moderation_results import ModerationResultRepository, _dump
from repositories.prediction_cache import PredictionCache, prediction_key, simple_predict_key
from services.async_moderation import AsyncModerationService
from services.listings import ListingService
from services.moderation import ItemClosedError


def test_close_rejects_bad_item_id(client):
    assert client.post("/close", params={"item_id": 0}).status_code == 400
    assert client.post("/close", params={"item_id": "abc"}).status_code == 400


@pytest.mark.integration
@pytest.mark.anyio
async def test_close_marks_item_and_drops_predictions(async_client, create_task):
    task, item, _event = await create_task()
    kept, _other, _kept_event = await create_task()
    await ModerationResultRepository().get(task.id)
    assert await PredictionCache().get(prediction_key(task.id)) is not None

    get_moderation_service()._repository.save_decision(item.id, item.seller_id, True)
    response = await async_client.post("/close", params={"item_id": item.id})

    assert response.status_code == 200
    assert response.json() == {"item_id": item.id, "is_closed": True}
    assert get_moderation_service()._repository.get_decision(item.id) is None
    assert await PredictionCache().get(prediction_key(task.id)) is None
    async with get_pg_connection() as connection:
        closed = await connection.fetchrow("SELECT is_closed FROM advertisements WHERE id = $1", item.id)
        deleted = await connection.fetchrow("SELECT id FROM moderation_results WHERE id = $1", task.id)
        still_there = await connection.fetchrow("SELECT id FROM moderation_results WHERE id = $1", kept.id)
    assert closed["is_closed"] is True
    assert deleted is None
    assert still_there is not None


@pytest.mark.integration
@pytest.mark.anyio
async def test_close_unknown_item_returns_404(async_client, missing_item_id):
    response = await async_client.post("/close", params={"item_id": missing_item_id})
    assert response.status_code == 404


@pytest.mark.integration
@pytest.mark.anyio
async def test_cached_result_survives_db_delete_until_invalidated(create_task):
    task, _item, _event = await create_task()
    repository = ModerationResultRepository()

    first = await repository.get(task.id)
    async with get_pg_connection() as connection:
        await connection.execute("DELETE FROM moderation_results WHERE id = $1", task.id)
    second = await repository.get(task.id)
    await repository.forget(task.id)
    third = await repository.get(task.id)

    assert first is not None and first.id == task.id
    assert second is not None and second.id == task.id
    assert third is None


@pytest.mark.integration
@pytest.mark.anyio
async def test_cached_result_gets_ttl_in_redis(create_task):
    task, _item, _event = await create_task()
    repository = ModerationResultRepository()
    await repository.forget(task.id)

    await repository.get(task.id)

    ttl = await get_redis().ttl(prediction_key(task.id))
    assert 0 < ttl <= PredictionCache.TTL_SECONDS


@pytest.mark.integration
@pytest.mark.anyio
async def test_stale_read_is_not_written_back_after_close(async_client, create_task):
    task, item, _event = await create_task()
    repository = ModerationResultRepository()
    key = prediction_key(task.id)
    revision = await repository._cache.revision(key)
    stale = await repository._storage.get(task.id)

    response = await async_client.post("/close", params={"item_id": item.id})

    assert response.status_code == 200
    assert await repository._cache.set_if_current(key, _dump(stale), revision) is False
    assert await repository._cache.get(key) is None
    loaded = await async_client.get(f"/moderation_result/{task.id}")
    assert loaded.status_code == 404


@pytest.mark.integration
@pytest.mark.anyio
async def test_stale_pending_is_not_written_back_after_fail(create_task):
    task, _item, _event = await create_task()
    repository = ModerationResultRepository()
    key = prediction_key(task.id)
    revision = await repository._cache.revision(key)
    stale = await repository._storage.get(task.id)

    async with get_pg_connection() as connection:
        await repository.mark_failed(connection, task.id, "model error")
    await repository.forget(task.id)

    assert await repository._cache.set_if_current(key, _dump(stale), revision) is False
    fresh = await repository.get(task.id)
    assert fresh is not None
    assert fresh.status == TaskStatus.FAILED
    assert fresh.error_message == "model error"


@pytest.mark.integration
@pytest.mark.anyio
async def test_closed_item_is_not_moderated_again(async_client, create_task):
    _task, item, _event = await create_task()

    closed = await async_client.post("/close", params={"item_id": item.id})
    response = await async_client.post("/async_predict", json={"item_id": item.id})

    assert closed.status_code == 200
    assert response.status_code == 409
    assert response.json()["detail"] == "Item is closed"
    async with get_pg_connection() as connection:
        count = await connection.fetchval(
            "SELECT count(*) FROM moderation_results WHERE item_id = $1::INTEGER", item.id
        )
    assert count == 0


async def _advertisements_lock_is_waiting() -> bool:
    async with get_pg_connection() as connection:
        waiting = await connection.fetchval(
            """
            SELECT count(*)
            FROM pg_stat_activity
            WHERE pid <> pg_backend_pid()
              AND wait_event_type = 'Lock'
              AND query ILIKE '%advertisements%'
            """
        )
    return waiting > 0


async def _wait_until_advertisements_lock_waits() -> None:
    for _ in range(50):
        if await _advertisements_lock_is_waiting():
            return
        await asyncio.sleep(0.05)
    raise AssertionError("второй запрос не стал ждать блокировку объявления")


@pytest.mark.integration
@pytest.mark.anyio
async def test_close_waits_for_task_insert_and_then_deletes_it(create_item, db_cleanup, monkeypatch):
    item = await create_item()
    started = asyncio.Event()
    release = asyncio.Event()
    original = ItemRepository.get_for_prediction

    async def pause_after_lock(self, item_id, connection=None, for_update=False):
        row = await original(self, item_id, connection=connection, for_update=for_update)
        if for_update:
            started.set()
            await release.wait()
        return row

    monkeypatch.setattr(ItemRepository, "get_for_prediction", pause_after_lock)
    creating = asyncio.create_task(AsyncModerationService().create_task(item.id))
    closing = None
    try:
        await asyncio.wait_for(started.wait(), timeout=5)
        closing = asyncio.create_task(ListingService().close(item.id))
        await _wait_until_advertisements_lock_waits()
        assert not closing.done()
    finally:
        release.set()

    task = await asyncio.wait_for(creating, timeout=5)
    db_cleanup.task_ids.append(task.id)
    async with get_pg_connection() as connection:
        await connection.execute(
            "UPDATE outbox SET published_at = now() "
            "WHERE (payload->>'task_id')::INTEGER = $1 AND published_at IS NULL",
            task.id,
        )
    await asyncio.wait_for(closing, timeout=5)

    async with get_pg_connection() as connection:
        closed = await connection.fetchrow("SELECT is_closed FROM advertisements WHERE id = $1", item.id)
        left = await connection.fetchrow("SELECT id FROM moderation_results WHERE id = $1", task.id)
    assert closed["is_closed"] is True
    assert left is None


@pytest.mark.integration
@pytest.mark.anyio
async def test_task_creation_waits_for_close_and_then_rejects(create_item, monkeypatch):
    item = await create_item()
    started = asyncio.Event()
    release = asyncio.Event()
    original = ItemRepository.mark_closed

    async def pause_after_update(self, connection, item_id):
        result = await original(self, connection, item_id)
        started.set()
        await release.wait()
        return result

    monkeypatch.setattr(ItemRepository, "mark_closed", pause_after_update)
    closing = asyncio.create_task(ListingService().close(item.id))
    creating = None
    try:
        await asyncio.wait_for(started.wait(), timeout=5)
        creating = asyncio.create_task(AsyncModerationService().create_task(item.id))
        await _wait_until_advertisements_lock_waits()
        assert not creating.done()
    finally:
        release.set()

    await asyncio.wait_for(closing, timeout=5)
    with pytest.raises(ItemClosedError):
        await asyncio.wait_for(creating, timeout=5)


@pytest.mark.integration
@pytest.mark.anyio
async def test_close_during_simple_predict_does_not_restore_cache(
    async_client, create_item, monkeypatch
):
    item = await create_item()
    started = asyncio.Event()
    release = asyncio.Event()

    async def hold_model():
        started.set()
        await release.wait()

    monkeypatch.setattr("services.moderation.pause_for_model", hold_model)
    params = {"item_id": item.id}
    prediction = asyncio.create_task(async_client.post("/simple_predict", params=params))
    try:
        await asyncio.wait_for(started.wait(), timeout=3)
        closed = await async_client.post("/close", params=params)
    finally:
        release.set()
        response = await asyncio.wait_for(prediction, timeout=3)

    assert closed.status_code == 200
    assert response.status_code == 200
    assert await get_redis().get(simple_predict_key(item.id)) is None
    assert get_moderation_service()._repository.get_decision(item.id) is None
    assert (await async_client.post("/simple_predict", params=params)).status_code == 409


@pytest.mark.integration
@pytest.mark.anyio
async def test_simple_predict_uses_cache_and_close_invalidates_it(
    async_client, create_item, monkeypatch
):
    item = await create_item(is_verified=True)
    params = {"item_id": item.id}
    key = simple_predict_key(item.id)
    first = await async_client.post("/simple_predict", params=params)
    assert first.json() is False
    assert 0 < await get_redis().ttl(key) <= PredictionCache.TTL_SECONDS

    async def unexpected_model_call():
        pytest.fail("Повторный запрос должен читать Redis")

    monkeypatch.setattr("services.moderation.pause_for_model", unexpected_model_call)
    assert (await async_client.post("/simple_predict", params=params)).json() is False
    assert (await async_client.post("/close", params=params)).status_code == 200
    assert await get_redis().get(key) is None


@pytest.mark.integration
@pytest.mark.anyio
async def test_close_when_redis_unavailable_does_not_restore_predictions(
    async_client, create_task, monkeypatch
):
    task, item, _ = await create_task()
    params = {"item_id": item.id}
    url = f"/moderation_result/{task.id}"
    keys = [simple_predict_key(item.id), prediction_key(task.id)]
    redis = get_redis()

    assert (await async_client.post("/simple_predict", params=params)).status_code == 200
    assert (await async_client.get(url)).status_code == 200
    assert await redis.exists(*keys) == 2

    async def unavailable(*args, **kwargs):
        raise RedisConnectionError("offline")

    # Сохраняем реальные ключи, но делаем Redis недоступным для API во время /close.
    with monkeypatch.context() as offline:
        offline.setattr(redis, "execute_command", unavailable)
        assert (await async_client.post("/close", params=params)).status_code == 200
        assert (await async_client.post("/simple_predict", params=params)).status_code == 409
        assert (await async_client.get(url)).status_code == 404

    assert await redis.exists(*keys) == 2
    for _ in range(2):
        assert (await async_client.post("/simple_predict", params=params)).status_code == 409
        assert (await async_client.get(url)).status_code == 404
    assert await redis.exists(*keys) == 0
