import json
from datetime import datetime

import asyncpg

from clients.postgres import get_pg_connection
from models.moderation_results import ModerationResultModel, TaskStatus
from repositories.moderation import RepositoryError
from repositories.prediction_cache import PredictionCache, prediction_key

DB_ERRORS = (asyncpg.PostgresError, asyncpg.InterfaceError, OSError)


def _to_model(row: asyncpg.Record) -> ModerationResultModel:
    data = dict(row)
    data["status"] = TaskStatus(data["status"])
    return ModerationResultModel(**data)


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
    """Задачи асинхронной модерации в таблице moderation_results.

    Методы записи принимают соединение снаружи, чтобы работать внутри
    транзакции вызывающего кода (вместе с outbox или processed_events).
    Чтение сначала смотрит Redis и только при промахе идёт в PostgreSQL.
    """

    def __init__(self, cache: PredictionCache | None = None) -> None:
        self._cache = cache if cache is not None else PredictionCache()

    async def create_pending(
        self, connection: asyncpg.Connection, item_id: int
    ) -> ModerationResultModel:
        query = """
            INSERT INTO moderation_results (item_id, status)
            VALUES ($1::INTEGER, 'pending')
            RETURNING *
        """
        return _to_model(await connection.fetchrow(query, item_id))

    async def mark_completed(
        self, connection: asyncpg.Connection, task_id: int, is_violation: bool
    ) -> bool:
        """Возвращает False, если задачи с таким id нет."""
        query = """
            UPDATE moderation_results
            SET status = 'completed',
                is_violation = $2::BOOLEAN,
                error_message = NULL,
                processed_at = now()
            WHERE id = $1::INTEGER
        """
        status = await connection.execute(query, task_id, is_violation)
        return status != "UPDATE 0"

    async def mark_failed(
        self, connection: asyncpg.Connection, task_id: int, error_message: str
    ) -> None:
        # Завершённую задачу не перетираем: failed ставится только из pending.
        query = """
            UPDATE moderation_results
            SET status = 'failed',
                error_message = $2::TEXT,
                processed_at = now()
            WHERE id = $1::INTEGER AND status = 'pending'
        """
        await connection.execute(query, task_id, error_message)

    async def get(self, task_id: int) -> ModerationResultModel | None:
        key = prediction_key(task_id)
        cached = await self._cache.get(key)
        if cached is not None:
            return _load(cached)
        # Версию читаем до базы. Если пока мы читали строку, ключ инвалидировали,
        # запись со старой версией в Redis не попадёт.
        revision = await self._cache.revision(key)
        model = await self._fetch(task_id)
        if model is not None and revision is not None:
            await self._cache.set_if_current(key, _dump(model), revision)
        return model

    async def _fetch(self, task_id: int) -> ModerationResultModel | None:
        query = "SELECT * FROM moderation_results WHERE id = $1::INTEGER"
        try:
            async with get_pg_connection() as connection:
                row = await connection.fetchrow(query, task_id)
        except DB_ERRORS as exc:
            raise RepositoryError("Failed to get moderation result") from exc
        return _to_model(row) if row else None

    async def forget(self, task_id: int) -> None:
        await self._cache.delete(prediction_key(task_id))

    async def delete_for_item(self, connection: asyncpg.Connection, item_id: int) -> list[int]:
        query = """
            DELETE FROM moderation_results
            WHERE item_id = $1::INTEGER
            RETURNING id
        """
        rows = await connection.fetch(query, item_id)
        return [row["id"] for row in rows]
