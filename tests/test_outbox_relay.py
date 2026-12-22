from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from aiokafka.errors import KafkaConnectionError
from prometheus_client import REGISTRY

from clients.postgres import get_pg_connection
from jobs.outbox_relay import publish_batch, update_outbox_metrics
from repositories.outbox import OutboxRepository

pytestmark = [pytest.mark.integration, pytest.mark.anyio]

outbox = OutboxRepository()


@pytest.fixture
def topic() -> str:
    # Свой топик на тест, чтобы отличать наши события от чужих строк в outbox.
    return f"test.relay.{uuid4().hex[:8]}"


@pytest.fixture
async def outbox_rows(db_cleanup, topic):
    """Две неотправленные строки и одна уже отправленная."""
    async with get_pg_connection() as connection:
        pending = [
            await outbox.insert(
                connection, topic, key=str(key), payload={"task_id": -key, "item_id": key},
                trace_id=f"relay-{key}",
            )
            for key in (101, 102)
        ]
        published = await outbox.insert(connection, topic, key="103", payload={"task_id": -103, "item_id": 103})
        await connection.execute(
            "UPDATE outbox SET published_at = now() - INTERVAL '1 hour' WHERE event_id = $1::UUID", published
        )
    db_cleanup.event_ids.extend([*pending, published])
    return pending, published


async def _rows(event_ids) -> dict:
    async with get_pg_connection() as connection:
        rows = await connection.fetch("SELECT * FROM outbox WHERE event_id = ANY($1::UUID[])", event_ids)
    return {row["event_id"]: dict(row) for row in rows}


def _sent_to(producer: AsyncMock, topic: str) -> list:
    return [call for call in producer.send_and_wait.await_args_list if call.args[0] == topic]


async def test_relay_publishes_unpublished_and_marks_them(outbox_rows, topic):
    pending, published = outbox_rows
    before = await _rows([published])
    producer = AsyncMock()

    await update_outbox_metrics()
    before_count = REGISTRY.get_sample_value("outbox_unpublished")
    sent_total = await publish_batch(producer, limit=10_000)
    await update_outbox_metrics()
    assert before_count - REGISTRY.get_sample_value("outbox_unpublished") == sent_total

    calls = _sent_to(producer, topic)
    assert sent_total >= 2
    assert [(call.kwargs["key"], call.kwargs["value"]["item_id"]) for call in calls] == [
        ("101", 101),
        ("102", 102),
    ]
    assert [call.kwargs["headers"] for call in calls] == [
        [("trace_id", b"relay-101")],
        [("trace_id", b"relay-102")],
    ]
    assert {call.kwargs["value"]["event_id"] for call in calls} == {str(e) for e in pending}

    rows = await _rows([*pending, published])
    assert all(rows[event_id]["published_at"] is not None for event_id in pending)
    # Уже отправленная строка не тронута.
    assert rows[published]["published_at"] == before[published]["published_at"]


async def test_relay_second_run_sends_nothing_new(outbox_rows, topic):
    producer = AsyncMock()
    await publish_batch(producer, limit=10_000)
    producer.reset_mock()

    await publish_batch(producer, limit=10_000)

    assert _sent_to(producer, topic) == []


async def test_relay_kafka_failure_keeps_rows_unpublished(outbox_rows):
    pending, _ = outbox_rows
    producer = AsyncMock()
    producer.send_and_wait.side_effect = KafkaConnectionError("broker down")

    await update_outbox_metrics()
    before_count = REGISTRY.get_sample_value("outbox_unpublished")
    with pytest.raises(KafkaConnectionError):
        await publish_batch(producer, limit=10_000)

    await update_outbox_metrics()
    assert REGISTRY.get_sample_value("outbox_unpublished") == before_count
    rows = await _rows(pending)
    assert all(row["published_at"] is None for row in rows.values())
