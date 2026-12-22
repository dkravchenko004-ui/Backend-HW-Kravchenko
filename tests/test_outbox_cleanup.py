import json
from datetime import timedelta
from uuid import uuid4

import pytest

from clients.postgres import get_pg_connection
from jobs import outbox_cleanup
from repositories.outbox import OutboxRepository

pytestmark = [pytest.mark.integration, pytest.mark.anyio]

outbox = OutboxRepository()


async def _insert(topic: str, *, published_age: timedelta | None, processed_age: timedelta | None):
    event_id = uuid4()
    async with get_pg_connection() as connection:
        await outbox.insert(connection, topic, "1", {"task_id": -1}, event_id=event_id)
        if published_age is not None:
            await connection.execute(
                "UPDATE outbox SET published_at = now() - $2::interval WHERE event_id = $1::UUID",
                event_id,
                published_age,
            )
        if processed_age is not None:
            await connection.execute(
                """
                INSERT INTO processed_events (event_id, processed_at)
                VALUES ($1::UUID, now() - $2::interval)
                """,
                event_id,
                processed_age,
            )
    return event_id


async def _outbox_exists(event_id) -> bool:
    async with get_pg_connection() as connection:
        return await connection.fetchval("SELECT 1 FROM outbox WHERE event_id = $1::UUID", event_id) == 1


async def _processed_exists(event_id) -> bool:
    async with get_pg_connection() as connection:
        return await connection.fetchval(
            "SELECT 1 FROM processed_events WHERE event_id = $1::UUID", event_id
        ) == 1


async def test_cleanup_deletes_only_old_rows(db_cleanup, capsys):
    topic = f"test.cleanup.{uuid4().hex[:8]}"
    old_published = await _insert(topic, published_age=timedelta(days=2), processed_age=timedelta(days=8))
    fresh_published = await _insert(topic, published_age=timedelta(hours=1), processed_age=timedelta(days=1))
    unpublished = await _insert(topic, published_age=None, processed_age=None)
    db_cleanup.event_ids.extend([old_published, fresh_published, unpublished])

    assert await outbox_cleanup.main() == 0

    record = json.loads(capsys.readouterr().out)
    assert record["logger"] == "outbox_cleanup"
    assert record["trace_id"] and record["status"] == "completed"
    assert not await _outbox_exists(old_published)
    assert not await _processed_exists(old_published)
    assert await _outbox_exists(fresh_published)
    assert await _processed_exists(fresh_published)
    assert await _outbox_exists(unpublished)


async def test_second_run_exits_when_lock_is_held(db_cleanup, capsys):
    topic = f"test.cleanup.{uuid4().hex[:8]}"
    old_published = await _insert(topic, published_age=timedelta(days=2), processed_age=None)
    db_cleanup.event_ids.append(old_published)

    async with get_pg_connection() as connection:
        assert await connection.fetchval(
            "SELECT pg_try_advisory_lock($1::bigint)", outbox_cleanup.LOCK_ID
        )
        try:
            assert await outbox_cleanup.main() == 0
            record = json.loads(capsys.readouterr().out)
            assert record["reason"] == "lock_busy" and record["trace_id"]
            assert await _outbox_exists(old_published)
        finally:
            await connection.execute("SELECT pg_advisory_unlock($1::bigint)", outbox_cleanup.LOCK_ID)
