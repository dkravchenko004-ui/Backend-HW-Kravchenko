import json
from datetime import datetime

import asyncpg

from models.moderation_results import ModerationResultModel, TaskStatus
from observability.metrics import CACHE_REQUESTS
from repositories.moderation_result_storage import DB_ERRORS, ModerationResultStorage
from repositories.prediction_cache import CacheUnavailable, PredictionCache, prediction_key

__all__ = ["DB_ERRORS", "ModerationResultRepository"]


def _dump(model: ModerationResultModel) -> str:
    return json.dumps(
        {
            "id": model.id,
            "item_id": model.item_id,
            "status": model.status.value,
            "is_violation": model.is_violation,
            "error_message": model.error_message,
            "created_at": model.created_at.isoformat(),
            "processed_at": None if model.processed_at is None else model.processed_at.isoformat(),
        }
    )


def _load(raw: str) -> ModerationResultModel:
    data = json.loads(raw)
    data["status"] = TaskStatus(data["status"])
    data["created_at"] = datetime.fromisoformat(data["created_at"])
    processed_at = data["processed_at"]
    data["processed_at"] = None if processed_at is None else datetime.fromisoformat(processed_at)
    return ModerationResultModel(**data)


class ModerationResultRepository:
    """Кэш поверх PostgreSQL и Redis.

    Чтение сначала смотрит Redis и только при промахе идёт в PostgreSQL.
    Запись в базу делает ModerationResultStorage, Redis — PredictionCache.
    """

    def __init__(
        self,
        cache: PredictionCache | None = None,
        storage: ModerationResultStorage | None = None,
    ) -> None:
        self._cache = cache if cache is not None else PredictionCache()
        self._storage = storage if storage is not None else ModerationResultStorage()

    async def create_pending(
        self, connection: asyncpg.Connection, item_id: int
    ) -> ModerationResultModel:
        return await self._storage.create_pending(connection, item_id)

    async def mark_completed(
        self, connection: asyncpg.Connection, task_id: int, is_violation: bool
    ) -> bool:
        return await self._storage.mark_completed(connection, task_id, is_violation)

    async def mark_failed(
        self, connection: asyncpg.Connection, task_id: int, error_message: str
    ) -> None:
        await self._storage.mark_failed(connection, task_id, error_message)

    async def get(self, task_id: int) -> ModerationResultModel | None:
        key = prediction_key(task_id)
        try:
            cached = await self._cache.get(key)
        except CacheUnavailable:
            cached = None
        else:
            if cached is not None:
                CACHE_REQUESTS.labels("hit").inc()
                return _load(cached)
            CACHE_REQUESTS.labels("miss").inc()
        # Версию читаем до базы. Если пока мы читали строку, ключ инвалидировали,
        # запись со старой версией в Redis не попадёт.
        revision = await self._cache.revision(key)
        model = await self._storage.get(task_id)
        if model is not None and revision is not None:
            await self._cache.set_if_current(key, _dump(model), revision)
        return model

    async def forget(self, task_id: int) -> None:
        await self._cache.delete(prediction_key(task_id))

    async def delete_for_item(self, connection: asyncpg.Connection, item_id: int) -> list[int]:
        return await self._storage.delete_for_item(connection, item_id)
