import asyncpg

from clients.postgres import get_pg_connection
from models.moderation_results import ModerationResultModel, TaskStatus
from repositories.moderation import RepositoryError

DB_ERRORS = (asyncpg.PostgresError, asyncpg.InterfaceError, OSError)


def _to_model(row: asyncpg.Record) -> ModerationResultModel:
    data = dict(row)
    data["status"] = TaskStatus(data["status"])
    return ModerationResultModel(**data)


class ModerationResultStorage:
    """Задачи асинхронной модерации в PostgreSQL.

    Методы записи принимают соединение снаружи, чтобы работать внутри
    транзакции вызывающего кода вместе с outbox или processed_events.
    """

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
        query = "SELECT * FROM moderation_results WHERE id = $1::INTEGER"
        try:
            async with get_pg_connection() as connection:
                row = await connection.fetchrow(query, task_id)
        except DB_ERRORS as exc:
            raise RepositoryError("Failed to get moderation result") from exc
        return _to_model(row) if row else None

    async def delete_for_item(self, connection: asyncpg.Connection, item_id: int) -> list[int]:
        query = """
            DELETE FROM moderation_results
            WHERE item_id = $1::INTEGER
            RETURNING id
        """
        rows = await connection.fetch(query, item_id)
        return [row["id"] for row in rows]
