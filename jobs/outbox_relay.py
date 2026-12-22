"""Outbox relay: переносит события из таблицы outbox в Kafka.

Запуск из корня проекта: python -m jobs.outbox_relay
"""

import asyncio
import logging

from observability.trace import set_trace_id, setup_json_logging, trace_id_var

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

import settings
from clients.kafka import get_kafka_producer
from clients.postgres import PoolAcquireTimeout, get_pg_connection
from observability.metrics import OUTBOX_OLDEST_AGE, OUTBOX_UNPUBLISHED
from repositories.moderation_results import DB_ERRORS
from repositories.outbox import OutboxRepository

BATCH_SIZE = 100
POLL_INTERVAL_S = 1.0
RECONNECT_INTERVAL_S = 5.0

logger = logging.getLogger("outbox_relay")
outbox = OutboxRepository()


async def publish_batch(producer: AIOKafkaProducer, limit: int = BATCH_SIZE) -> int:
    """Публикует до limit неотправленных событий и возвращает их число.

    Всё в одной транзакции: строки блокируются через FOR UPDATE SKIP LOCKED,
    отправляются в Kafka и помечаются published_at = now().
    Если Kafka упадёт посреди пачки, транзакция откатится и строки останутся
    неотправленными: часть событий уйдёт повторно, поэтому воркер идемпотентен.
    """
    async with get_pg_connection() as connection:
        async with connection.transaction():
            rows = await outbox.select_unpublished_for_update(connection, limit)
            for row in rows:
                token = set_trace_id(row.get("trace_id") or "")
                try:
                    headers = []
                    if row.get("trace_id"):
                        headers.append(("trace_id", row["trace_id"].encode("utf-8")))
                    logger.info("Публикуем event_id=%s", row["event_id"])
                    await producer.send_and_wait(
                        row["topic"], key=row["key"], value=row["payload"], headers=headers
                    )
                finally:
                    trace_id_var.reset(token)
            if rows:
                await outbox.mark_published(connection, [row["id"] for row in rows])
    return len(rows)


async def update_outbox_metrics() -> None:
    query = """
        SELECT count(*) AS unpublished,
               COALESCE(EXTRACT(EPOCH FROM (now() - min(created_at))), 0) AS oldest_age
        FROM outbox
        WHERE published_at IS NULL
    """
    async with get_pg_connection() as connection:
        row = await connection.fetchrow(query)
    OUTBOX_UNPUBLISHED.set(row["unpublished"])
    OUTBOX_OLDEST_AGE.set(float(row["oldest_age"]))


async def run_relay() -> None:
    """Бесконечный цикл. При недоступной Kafka или БД не падает: пишет в лог и пробует снова."""
    from prometheus_client import start_http_server

    start_http_server(settings.RELAY_METRICS_PORT)
    async with asyncio.TaskGroup() as group:
        group.create_task(_monitor_outbox())
        group.create_task(_publish_forever())


async def _monitor_outbox() -> None:
    # При недоступной Kafka очередь растёт, и это важно видеть даже во время переподключения.
    while True:
        try:
            await update_outbox_metrics()
        except (PoolAcquireTimeout, *DB_ERRORS) as error:
            logger.warning("Не удалось измерить outbox: %r", error)
        await asyncio.sleep(POLL_INTERVAL_S)


async def _publish_forever() -> None:
    while True:
        try:
            async with get_kafka_producer() as producer:
                logger.info("Relay запущен")
                while True:
                    published = await publish_batch(producer)
                    if published:
                        logger.info("Опубликовано событий: %s", published)
                    else:
                        await asyncio.sleep(POLL_INTERVAL_S)
        except KafkaError as error:
            logger.warning("Kafka недоступна (%r), повтор через %s с", error, RECONNECT_INTERVAL_S)
        except (PoolAcquireTimeout, *DB_ERRORS) as error:
            logger.warning("БД недоступна (%r), повтор через %s с", error, RECONNECT_INTERVAL_S)
        except Exception:
            logger.exception("Неожиданная ошибка relay, повтор через %s с", RECONNECT_INTERVAL_S)
        await asyncio.sleep(RECONNECT_INTERVAL_S)


if __name__ == "__main__":
    setup_json_logging("outbox_relay.jsonl")
    try:
        asyncio.run(run_relay())
    except KeyboardInterrupt:
        pass
