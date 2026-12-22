import json
from datetime import datetime, timezone
from unittest.mock import AsyncMock

import pytest

from models.moderation_results import ModerationResultModel, TaskStatus
from repositories.moderation_results import ModerationResultRepository
from repositories.prediction_cache import PredictionCache, prediction_key
from services.moderation import model_delay_seconds


def _model(task_id: int = 5) -> ModerationResultModel:
    return ModerationResultModel(
        id=task_id,
        item_id=9,
        status=TaskStatus.COMPLETED,
        is_violation=True,
        error_message=None,
        created_at=datetime(2026, 12, 11, tzinfo=timezone.utc),
        processed_at=datetime(2026, 12, 11, 1, tzinfo=timezone.utc),
    )


def test_model_delay_stays_between_100ms_and_6s(monkeypatch):
    monkeypatch.setattr("settings.MODEL_DELAY_MIN_S", 0.1)
    monkeypatch.setattr("settings.MODEL_DELAY_MAX_S", 6)
    for _ in range(30):
        delay = model_delay_seconds()
        assert 0.1 <= delay <= 6


@pytest.mark.anyio
async def test_cache_writes_with_ttl_and_reads_back():
    client = AsyncMock()
    client.get.return_value = '{"ok": true}'
    cache = PredictionCache(client)

    assert await cache.get("prediction:1") == '{"ok": true}'
    await cache.set("prediction:1", '{"ok": true}')
    await cache.delete("prediction:1")

    client.get.assert_awaited_once_with("prediction:1")
    client.set.assert_awaited_once_with("prediction:1", '{"ok": true}', ex=PredictionCache.TTL_SECONDS)
    client.eval.assert_awaited_once()
    _script, key_count, revision_key, data_key, ttl = client.eval.await_args.args
    assert key_count == 2
    assert (revision_key, data_key, ttl) == (
        "prediction:1:rev",
        "prediction:1",
        str(PredictionCache.REVISION_TTL_SECONDS),
    )


@pytest.mark.anyio
async def test_repository_returns_cached_result_without_db():
    cache = AsyncMock()
    cache.get.return_value = json.dumps(
        {
            "id": 5,
            "item_id": 9,
            "status": "completed",
            "is_violation": True,
            "error_message": None,
            "created_at": "2026-12-11T00:00:00+00:00",
            "processed_at": "2026-12-11T01:00:00+00:00",
        }
    )
    repository = ModerationResultRepository(cache=cache)
    repository._storage.get = AsyncMock()

    model = await repository.get(5)

    assert model == _model()
    cache.get.assert_awaited_once_with("prediction:5")
    repository._storage.get.assert_not_awaited()
    cache.revision.assert_not_awaited()
    cache.set_if_current.assert_not_awaited()


@pytest.mark.anyio
async def test_repository_miss_reads_db_and_fills_cache():
    cache = AsyncMock()
    cache.get.return_value = None
    cache.revision.return_value = "0"
    repository = ModerationResultRepository(cache=cache)

    async def fetch(task_id: int):
        cache.revision.assert_awaited_once_with(prediction_key(5))
        cache.set_if_current.assert_not_awaited()
        return _model(task_id)

    repository._storage.get = fetch

    assert await repository.get(5) == _model()

    cache.set_if_current.assert_awaited_once()
    key, raw, revision = cache.set_if_current.await_args.args
    assert key == prediction_key(5)
    assert revision == "0"
    assert json.loads(raw)["is_violation"] is True


@pytest.mark.anyio
async def test_repository_forget_invalidates_cached_result():
    cache = AsyncMock()
    repository = ModerationResultRepository(cache=cache)

    await repository.forget(5)

    cache.delete.assert_awaited_once_with("prediction:5")


@pytest.mark.anyio
async def test_failed_delete_blocks_stale_write_and_retries_before_read(monkeypatch):
    monkeypatch.setattr(PredictionCache, "_pending_deletes", {})
    client = AsyncMock()
    client.eval.side_effect = [ConnectionError("offline"), 1]
    key = prediction_key(9)
    await PredictionCache(client).delete(key)

    reader = PredictionCache(client)
    assert await reader.revision(key) is None
    assert not await reader.set_if_current(key, "old", "0")
    assert await reader.get(key) is None
    assert client.eval.await_count == 2
    client.get.assert_not_awaited()

    client.get.return_value = "fresh"
    assert await reader.get(key) == "fresh"
