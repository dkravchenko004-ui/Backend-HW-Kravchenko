import json
from collections.abc import Mapping, Sequence
from typing import Any
from uuid import UUID, uuid4

import asyncpg

from clients.postgres import get_pg_connection


class OutboxRepository:
    """Работает с таблицей outbox на переданном соединении.

    Соединение передаётся снаружи, чтобы запись в outbox попала
    в ту же транзакцию, что и изменение данных.
    """

    async def insert(
        self,
        connection: asyncpg.Connection,
        topic: str,
        key: str,
        payload: Mapping[str, Any],
        event_id: UUID | None = None,
        trace_id: str | None = None,
    ) -> UUID:
        event_id = event_id or uuid4()
        query = """
            INSERT INTO outbox (event_id, topic, key, payload, trace_id)
            VALUES ($1::UUID, $2::TEXT, $3::TEXT, $4::JSONB, $5::TEXT)
        """
        body = {"event_id": str(event_id), **payload}
        await connection.execute(
            query,
            event_id,
            topic,
            key,
            json.dumps(body, ensure_ascii=False, default=str),
            trace_id,
        )
        return event_id

    async def select_unpublished_for_update(
        self,
        connection: asyncpg.Connection,
        limit: int,
    ) -> list[dict[str, Any]]:
        # SKIP LOCKED: несколько relay-процессов не возьмут одни и те же строки.
        # Вызывать внутри транзакции, иначе блокировка сразу снимется.
        query = """
            SELECT id, event_id, topic, key, payload, trace_id
            FROM outbox
            WHERE published_at IS NULL
            ORDER BY id
            LIMIT $1::INTEGER
            FOR UPDATE SKIP LOCKED
        """
        rows = await connection.fetch(query, limit)
        return [{**dict(row), "payload": json.loads(row["payload"])} for row in rows]

    async def mark_published(self, connection: asyncpg.Connection, ids: Sequence[int]) -> None:
        query = """
            UPDATE outbox
            SET published_at = now()
            WHERE id = ANY($1::BIGINT[])
        """
        await connection.execute(query, list(ids))


class ProcessedEventRepository:
    """Таблица processed_events: дедупликация событий на стороне воркера."""

    async def already_processed(self, event_id: UUID) -> bool:
        query = "SELECT 1 FROM processed_events WHERE event_id = $1::UUID"
        async with get_pg_connection() as connection:
            return await connection.fetchval(query, event_id) is not None

    async def mark_processed(self, connection: asyncpg.Connection, event_id: UUID) -> bool:
        """Возвращает False, если событие уже было обработано (дубль)."""
        query = """
            INSERT INTO processed_events (event_id)
            VALUES ($1::UUID)
            ON CONFLICT DO NOTHING
            RETURNING event_id
        """
        return await connection.fetchval(query, event_id) is not None
