"""Воркер модерации: читает moderation.requests, делает предсказание и сохраняет результат.

Запуск из корня проекта: python -m jobs.moderation_worker

Гарантии:
- at-least-once: автокоммит выключен, offset коммитится только после того,
  как сообщение обработано или отправлено в DLQ;
- идемпотентность: event_id пишется в processed_events в одной транзакции с результатом,
  повторное событие пропускается;
- временные ошибки повторяются с exponential backoff и jitter, постоянные сразу уходят в DLQ.
"""

import asyncio
import json
import logging
import random
import signal
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRecord, TopicPartition
from aiokafka.errors import KafkaError

import services.moderation as moderation_rules
import settings
from observability.trace import set_trace_id, setup_json_logging, trace_id_var
from observability.metrics import (
    MODERATION_DLQ,
    MODERATION_E2E,
    MODERATION_MESSAGES,
    MODERATION_RETRIES,
)
from services.moderation import ModelError, ModelTimeoutError, predict_with_timeout
from clients.kafka import get_kafka_consumer, get_kafka_producer
from clients.postgres import PoolAcquireTimeout, get_pg_connection
from repositories.items import ItemRepository
from repositories.moderation import RepositoryError
from repositories.moderation_results import DB_ERRORS, ModerationResultRepository
from repositories.outbox import ProcessedEventRepository
from schemas.predict import PredictRequest

MAX_ATTEMPTS = 3
BACKOFF_BASE_S = 0.5
BACKOFF_MAX_S = 10.0
BACKOFF_JITTER_S = 0.5
RECONNECT_INTERVAL_S = 5.0

logger = logging.getLogger("moderation_worker")

items = ItemRepository()
results = ModerationResultRepository()
processed_events = ProcessedEventRepository()


class TemporaryModerationError(Exception):
    """Временная ошибка (недоступна БД, таймаут модели). Её повторяем."""


class PermanentModerationError(Exception):
    """Постоянная ошибка (объявление удалили, невалидное сообщение). Её не повторяем."""


class ModerationFailed(Exception):
    """Обработка не удалась окончательно: сообщение нужно отправить в DLQ."""

    def __init__(self, error: Exception, attempts: int) -> None:
        super().__init__(f"{type(error).__name__}: {error}")
        self.error = error
        self.attempts = attempts


@dataclass(frozen=True)
class ModerationEvent:
    event_id: UUID
    task_id: int
    item_id: int
    created_at: datetime | None = None


def _positive_int(data: dict[str, Any], field: str) -> int:
    value = data[field]
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{field} must be a positive integer, got {value!r}")
    return value


def parse_event(raw: bytes | None) -> ModerationEvent:
    try:
        data = json.loads(raw.decode("utf-8"))
        return ModerationEvent(
            event_id=UUID(str(data["event_id"])),
            task_id=_positive_int(data, "task_id"),
            item_id=_positive_int(data, "item_id"),
            created_at=_parse_created_at(data.get("created_at")),
        )
    except (AttributeError, UnicodeDecodeError, json.JSONDecodeError, TypeError, KeyError, ValueError) as exc:
        raise PermanentModerationError(f"Invalid message: {exc!r}") from exc


def _parse_created_at(raw: object) -> datetime | None:
    if not isinstance(raw, str):
        return None
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed


def extract_task_id(raw: bytes | None) -> int | None:
    """Пытается достать task_id даже из невалидного сообщения, чтобы пометить задачу failed."""
    try:
        task_id = json.loads(raw.decode("utf-8"))["task_id"]
    except Exception:
        return None
    return task_id if isinstance(task_id, int) and not isinstance(task_id, bool) else None


async def run_prediction(item: dict[str, Any]) -> bool:
    """Предсказание. Сейчас это то же правило, что у /simple_predict; здесь появится ML-модель."""
    try:
        return await predict_with_timeout(PredictRequest(**item))
    except ModelTimeoutError as exc:
        raise TemporaryModerationError("Model timeout") from exc
    except ModelError as exc:
        raise TemporaryModerationError("Model failed") from exc


async def handle_event(event: ModerationEvent) -> bool:
    """Обрабатывает событие. Возвращает False, если это дубль и предсказание пропущено.

    Соединение с БД не держим, пока думает модель: пул нужен только на время запросов.
    """
    try:
        if await processed_events.already_processed(event.event_id):
            logger.info("Дубль event_id=%s (task_id=%s), пропускаем", event.event_id, event.task_id)
            return False

        item = await items.get_for_prediction(event.item_id)
        if item is None:
            raise PermanentModerationError(f"Item {event.item_id} not found")

        is_violation = await run_prediction(item)

        async with get_pg_connection() as connection:
            async with connection.transaction():
                # Дубль: event_id уже есть. Конкурентная копия ждёт на этой вставке,
                # пока первая не закоммитится, и затем тоже получает конфликт.
                if not await processed_events.mark_processed(connection, event.event_id):
                    logger.info("Дубль event_id=%s (task_id=%s), пропускаем", event.event_id, event.task_id)
                    return False
                if not await results.mark_completed(connection, event.task_id, is_violation):
                    raise PermanentModerationError(f"Task {event.task_id} not found")
    except (PoolAcquireTimeout, RepositoryError, *DB_ERRORS) as exc:
        raise TemporaryModerationError(f"Database error: {exc!r}") from exc

    logger.info("Задача %s выполнена: is_violation=%s", event.task_id, is_violation)
    if event.created_at is not None:
        MODERATION_E2E.observe((datetime.now(timezone.utc) - event.created_at).total_seconds())
    await results.forget(event.task_id)
    return True


async def sleep(delay: float) -> None:
    await asyncio.sleep(delay)


def backoff_delay(
    attempt: int,
    base: float = BACKOFF_BASE_S,
    max_delay: float = BACKOFF_MAX_S,
    jitter: float = BACKOFF_JITTER_S,
) -> float:
    """Exponential backoff с потолком и jitter."""
    return min(base * 2**attempt, max_delay) + random.uniform(0, jitter)


async def handle_with_retry(event: ModerationEvent, max_attempts: int = MAX_ATTEMPTS) -> bool:
    """До max_attempts попыток; повторяется только TemporaryModerationError."""
    for attempt in range(1, max_attempts + 1):
        try:
            return await handle_event(event)
        except TemporaryModerationError as error:
            if attempt == max_attempts:
                raise ModerationFailed(error, attempt) from error
            MODERATION_RETRIES.inc()
            delay = backoff_delay(attempt)
            logger.warning(
                "Попытка %s/%s для task_id=%s не удалась (%s), повтор через %.2f с",
                attempt, max_attempts, event.task_id, error, delay,
            )
            await sleep(delay)
        except PermanentModerationError as error:
            raise ModerationFailed(error, attempt) from error
        except Exception as error:
            # Неизвестная ошибка — скорее всего баг: ретраи не помогут.
            raise ModerationFailed(error, attempt) from error
    raise AssertionError("unreachable")


def _decode_original(raw: bytes | None) -> Any:
    if raw is None:
        return None
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return raw.decode("utf-8", errors="replace")


async def send_to_dlq(
    producer: AIOKafkaProducer,
    msg: ConsumerRecord,
    error: Exception,
    attempts: int,
) -> None:
    """Отправляет сообщение в DLQ с тем же ключом, причиной ошибки и координатами."""
    body = {
        "original": _decode_original(msg.value),
        "error_type": type(error).__name__,
        "error": str(error),
        "attempts": attempts,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "source": {"topic": msg.topic, "partition": msg.partition, "offset": msg.offset},
    }
    key = msg.key.decode("utf-8") if msg.key is not None else None
    await producer.send_and_wait(settings.MODERATION_DLQ_TOPIC, key=key, value=body)


async def mark_task_failed(task_id: int, error_message: str) -> None:
    try:
        async with get_pg_connection() as connection:
            await results.mark_failed(connection, task_id, error_message)
        await results.forget(task_id)
    except (PoolAcquireTimeout, *DB_ERRORS):
        # Сообщение уже в DLQ, задачу покажет мониторинг как застрявшую в pending.
        logger.exception("Не удалось пометить задачу %s как failed", task_id)


async def process_message(
    consumer: AIOKafkaConsumer,
    producer: AIOKafkaProducer,
    msg: ConsumerRecord,
) -> None:
    key = msg.key.decode("utf-8", errors="replace") if msg.key else None
    token = set_trace_id(_trace_id_from_message(msg))
    try:
        await _process_message(consumer, producer, msg, key)
    finally:
        trace_id_var.reset(token)


def _trace_id_from_message(msg: ConsumerRecord) -> str:
    for name, value in getattr(msg, "headers", None) or []:
        if name == "trace_id" and value:
            return value.decode("utf-8")
    return ""


async def _process_message(
    consumer: AIOKafkaConsumer,
    producer: AIOKafkaProducer,
    msg: ConsumerRecord,
    key: str | None,
) -> None:
    logger.info("Получено сообщение: partition=%s offset=%s key=%s", msg.partition, msg.offset, key)

    try:
        try:
            event = parse_event(msg.value)
        except PermanentModerationError as error:
            raise ModerationFailed(error, 1) from error
        completed = await handle_with_retry(event)
        MODERATION_MESSAGES.labels("completed" if completed else "duplicate").inc()
    except ModerationFailed as failure:
        MODERATION_MESSAGES.labels("failed").inc()
        logger.error("Сообщение offset=%s уходит в DLQ: %s (попыток: %s)", msg.offset, failure, failure.attempts)
        # Если DLQ недоступна, исключение пробросится и offset не закоммитится.
        await send_to_dlq(producer, msg, failure.error, failure.attempts)
        MODERATION_DLQ.inc()
        task_id = extract_task_id(msg.value)
        if task_id is not None:
            await mark_task_failed(task_id, str(failure))

    # Коммит только после обработки или отправки в DLQ: если воркер упадёт раньше,
    # сообщение придёт снова (at-least-once).
    await consumer.commit({TopicPartition(msg.topic, msg.partition): msg.offset + 1})


def install_stop_signals(stop_event: asyncio.Event) -> None:
    """SIGTERM и SIGINT ставят флаг. Текущее сообщение ещё будет дообработано."""
    loop = asyncio.get_running_loop()

    def ask_stop() -> None:
        logger.info("Сигнал остановки: дообрабатываем текущее сообщение")
        stop_event.set()

    try:
        loop.add_signal_handler(signal.SIGTERM, ask_stop)
        loop.add_signal_handler(signal.SIGINT, ask_stop)
    except NotImplementedError:
        signal.signal(signal.SIGTERM, lambda *_: loop.call_soon_threadsafe(ask_stop))
        signal.signal(signal.SIGINT, lambda *_: loop.call_soon_threadsafe(ask_stop))


async def _cancel(task: asyncio.Task) -> None:
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass


async def consume_until_stop(
    consumer: AIOKafkaConsumer,
    producer: AIOKafkaProducer,
    stop_event: asyncio.Event,
) -> None:
    """Читает сообщения, пока не попросили остановиться.

    Сигнал во время обработки не прерывает её: offset коммитится в process_message,
    и только потом цикл выходит. Дальше run_worker закрывает consumer и producer.
    """
    while not stop_event.is_set():
        incoming = asyncio.create_task(consumer.getone())
        stopping = asyncio.create_task(stop_event.wait())
        await asyncio.wait({incoming, stopping}, return_when=asyncio.FIRST_COMPLETED)
        if not incoming.done():
            await _cancel(incoming)
            await _cancel(stopping)
            return
        await _cancel(stopping)
        await process_message(consumer, producer, incoming.result())


async def run_worker(stop_event: asyncio.Event | None = None) -> None:
    from prometheus_client import start_http_server

    start_http_server(settings.WORKER_METRICS_PORT)
    if stop_event is None:
        stop_event = asyncio.Event()
        install_stop_signals(stop_event)
    while not stop_event.is_set():
        try:
            async with (
                get_kafka_producer() as producer,
                get_kafka_consumer(settings.MODERATION_TOPIC, settings.MODERATION_CONSUMER_GROUP) as consumer,
            ):
                logger.info(
                    "Читаем %s в группе %s", settings.MODERATION_TOPIC, settings.MODERATION_CONSUMER_GROUP
                )
                await consume_until_stop(consumer, producer, stop_event)
        except KafkaError as error:
            if stop_event.is_set():
                break
            # Незакоммиченное сообщение будет прочитано заново после переподключения.
            logger.warning("Kafka недоступна (%r), повтор через %s с", error, RECONNECT_INTERVAL_S)
        except Exception:
            if stop_event.is_set():
                break
            logger.exception("Неожиданная ошибка воркера, повтор через %s с", RECONNECT_INTERVAL_S)
        if stop_event.is_set():
            break
        await asyncio.sleep(RECONNECT_INTERVAL_S)
    logger.info("Воркер остановлен")


if __name__ == "__main__":
    setup_json_logging("moderation_worker.jsonl")
    try:
        asyncio.run(run_worker())
    except KeyboardInterrupt:
        pass
    raise SystemExit(0)
