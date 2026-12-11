"""Outbox relay: переносит события из таблицы outbox в Kafka.

Запуск из корня проекта: python -m jobs.outbox_relay
"""

import asyncio
import logging

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

from clients.kafka import get_kafka_producer
from clients.postgres import get_pg_connection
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
                await producer.send_and_wait(row["topic"], key=row["key"], value=row["payload"])
            if rows:
                await outbox.mark_published(connection, [row["id"] for row in rows])
    return len(rows)


async def run_relay() -> None:
    """Бесконечный цикл. При недоступной Kafka или БД не падает: пишет в лог и пробует снова."""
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
        except DB_ERRORS as error:
            logger.warning("БД недоступна (%r), повтор через %s с", error, RECONNECT_INTERVAL_S)
        except Exception:
            logger.exception("Неожиданная ошибка relay, повтор через %s с", RECONNECT_INTERVAL_S)
        await asyncio.sleep(RECONNECT_INTERVAL_S)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(message)s")
    try:
        asyncio.run(run_relay())
    except KeyboardInterrupt:
        pass
