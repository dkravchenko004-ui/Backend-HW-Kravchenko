import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from aiokafka import TopicPartition
from aiokafka.errors import KafkaConnectionError
from prometheus_client import REGISTRY

import settings
from observability.trace import get_trace_id
from workers import moderation_worker as worker
from workers.moderation_worker import MAX_ATTEMPTS, TemporaryModerationError, process_message
from repositories.users import UserRepository
from tests.db_helpers import fetch_task

real_sleep = asyncio.sleep
real_prediction = worker.run_prediction


@pytest.fixture
def sleep_calls(monkeypatch) -> list[float]:
    """Патчим паузу backoff воркера, чтобы тесты не ждали."""
    calls: list[float] = []

    async def fake_sleep(delay, *args, **kwargs):
        calls.append(delay)
        await real_sleep(0)

    monkeypatch.setattr(worker, "sleep", fake_sleep)
    return calls


@pytest.fixture
def prediction(monkeypatch):
    """Обёртка над предсказанием: считает вызовы и позволяет подставить ошибки."""
    mock = AsyncMock(side_effect=real_prediction)
    monkeypatch.setattr(worker, "run_prediction", mock)
    return mock


@pytest.fixture
def consumer() -> AsyncMock:
    return AsyncMock()


@pytest.fixture
def producer() -> AsyncMock:
    return AsyncMock()


def make_message(event: dict | None = None, *, value: bytes | None = None, offset: int = 7):
    """Сообщение Kafka в том виде, в каком его опубликует relay из строки outbox."""
    if value is None:
        value = json.dumps(event["payload"], ensure_ascii=False).encode("utf-8")
    key = event["key"].encode("utf-8") if event else b"42"
    return SimpleNamespace(
        topic=settings.MODERATION_TOPIC, partition=1, offset=offset, key=key, value=value
    )


def assert_committed(consumer: AsyncMock, msg, times: int = 1) -> None:
    assert consumer.commit.await_count == times
    consumer.commit.assert_awaited_with({TopicPartition(msg.topic, msg.partition): msg.offset + 1})


def dlq_body(producer: AsyncMock) -> dict:
    producer.send_and_wait.assert_awaited_once()
    call = producer.send_and_wait.await_args
    assert call.args[0] == settings.MODERATION_DLQ_TOPIC
    return {"key": call.kwargs["key"], **call.kwargs["value"]}


@pytest.fixture
def moderation_message():
    payload = {"event_id": str(uuid4()), "task_id": 7, "item_id": 42}
    return make_message({"payload": payload, "key": "42"})


@pytest.mark.anyio
async def test_worker_uses_trace_header_only_for_current_message(
    monkeypatch, moderation_message, consumer, producer
):
    moderation_message.headers = [("trace_id", b"trace-worker-1")]
    previous = get_trace_id()
    observed = []

    async def handle(event):
        observed.append(get_trace_id())
        return True

    monkeypatch.setattr(worker, "handle_event", handle)
    await process_message(consumer, producer, moderation_message)

    assert observed == ["trace-worker-1"]
    assert get_trace_id() == previous


@pytest.mark.anyio
async def test_worker_retries_until_success(
    monkeypatch, moderation_message, consumer, producer, sleep_calls
):
    handle = AsyncMock(side_effect=[
        TemporaryModerationError("timeout"),
        TemporaryModerationError("timeout"),
        True,
    ])
    monkeypatch.setattr(worker, "handle_event", handle)
    before = REGISTRY.get_sample_value("moderation_retries_total") or 0

    await process_message(consumer, producer, moderation_message)

    assert handle.await_count == 3
    assert len(sleep_calls) == 2
    assert REGISTRY.get_sample_value("moderation_retries_total") - before == 2
    producer.send_and_wait.assert_not_awaited()
    assert_committed(consumer, moderation_message)


@pytest.mark.anyio
async def test_worker_sends_to_dlq_after_last_attempt(
    monkeypatch, moderation_message, consumer, producer, sleep_calls
):
    handle = AsyncMock(side_effect=TemporaryModerationError("timeout"))
    failed = AsyncMock()
    monkeypatch.setattr(worker, "handle_event", handle)
    monkeypatch.setattr(worker, "mark_task_failed", failed)
    before = REGISTRY.get_sample_value("moderation_dlq_total") or 0

    await process_message(consumer, producer, moderation_message)

    assert handle.await_count == MAX_ATTEMPTS
    assert len(sleep_calls) == MAX_ATTEMPTS - 1
    assert REGISTRY.get_sample_value("moderation_dlq_total") - before == 1
    body = dlq_body(producer)
    assert body["attempts"] == MAX_ATTEMPTS
    assert body["original"] == json.loads(moderation_message.value)
    failed.assert_awaited_once_with(7, "TemporaryModerationError: timeout")
    assert_committed(consumer, moderation_message)


@pytest.mark.integration
@pytest.mark.anyio
async def test_success_completes_task(create_task, consumer, producer, prediction, sleep_calls):
    task, _, event = await create_task(is_verified=False, images_qty=0)
    msg = make_message(event)

    before = REGISTRY.get_sample_value("moderation_task_e2e_seconds_count")
    await process_message(consumer, producer, msg)
    assert REGISTRY.get_sample_value("moderation_task_e2e_seconds_count") - before == 1

    stored = await fetch_task(task.id)
    assert stored["status"] == "completed"
    assert stored["is_violation"] is True
    assert stored["processed_at"] is not None
    producer.send_and_wait.assert_not_awaited()
    assert_committed(consumer, msg)


@pytest.mark.integration
@pytest.mark.anyio
async def test_duplicate_event_gives_single_prediction(
    create_task, consumer, producer, prediction, sleep_calls, caplog
):
    task, _, event = await create_task(is_verified=True)
    msg = make_message(event)

    await process_message(consumer, producer, msg)
    first = await fetch_task(task.id)
    with caplog.at_level("INFO", logger="moderation_worker"):
        await process_message(consumer, producer, make_message(event, offset=8))

    assert prediction.await_count == 1
    assert await fetch_task(task.id) == first
    assert first["status"] == "completed" and first["is_violation"] is False
    assert "Дубль" in caplog.text
    assert consumer.commit.await_count == 2


@pytest.mark.integration
@pytest.mark.anyio
async def test_temporary_error_twice_then_success(create_task, consumer, producer, prediction, sleep_calls):
    task, _, event = await create_task(is_verified=True)
    prediction.side_effect = [
        TemporaryModerationError("model timeout"),
        TemporaryModerationError("model timeout"),
        False,
    ]
    msg = make_message(event)

    retries_before = REGISTRY.get_sample_value("moderation_retries_total") or 0
    await process_message(consumer, producer, msg)
    assert (REGISTRY.get_sample_value("moderation_retries_total") or 0) - retries_before == 2

    assert prediction.await_count == 3
    assert len(sleep_calls) == 2
    stored = await fetch_task(task.id)
    assert stored["status"] == "completed"
    assert stored["is_violation"] is False
    producer.send_and_wait.assert_not_awaited()
    assert_committed(consumer, msg)


@pytest.mark.integration
@pytest.mark.anyio
async def test_permanent_error_goes_to_dlq_without_retries(
    create_task, consumer, producer, prediction, sleep_calls
):
    task, item, event = await create_task()
    # Объявление удалили, пока задача ждала в очереди.
    await UserRepository().delete(item.seller_id)
    msg = make_message(event)

    await process_message(consumer, producer, msg)

    prediction.assert_not_awaited()
    assert sleep_calls == []
    body = dlq_body(producer)
    assert body["key"] == str(item.id)
    assert body["error_type"] == "PermanentModerationError"
    assert str(item.id) in body["error"]
    assert body["attempts"] == 1
    assert body["original"] == event["payload"]
    assert body["source"] == {"topic": msg.topic, "partition": msg.partition, "offset": msg.offset}
    assert "failed_at" in body

    stored = await fetch_task(task.id)
    assert stored["status"] == "failed"
    assert "not found" in stored["error_message"]
    assert stored["is_violation"] is None
    assert_committed(consumer, msg)


@pytest.mark.integration
@pytest.mark.anyio
async def test_retries_exhausted_go_to_dlq(create_task, consumer, producer, prediction, sleep_calls):
    task, _, event = await create_task()
    prediction.side_effect = TemporaryModerationError("model timeout")
    msg = make_message(event)

    dlq_before = REGISTRY.get_sample_value("moderation_dlq_total") or 0
    await process_message(consumer, producer, msg)
    assert (REGISTRY.get_sample_value("moderation_dlq_total") or 0) - dlq_before == 1

    assert prediction.await_count == MAX_ATTEMPTS
    assert len(sleep_calls) == MAX_ATTEMPTS - 1
    body = dlq_body(producer)
    assert body["error_type"] == "TemporaryModerationError"
    assert body["attempts"] == MAX_ATTEMPTS

    stored = await fetch_task(task.id)
    assert stored["status"] == "failed"
    assert "model timeout" in stored["error_message"]
    assert_committed(consumer, msg)


@pytest.mark.integration
@pytest.mark.anyio
async def test_retry_after_failure_does_not_mark_event_processed(
    create_task, consumer, producer, prediction, sleep_calls
):
    """Упавшая попытка откатывает вставку в processed_events, иначе ретрай счёл бы её дублем."""
    task, _, event = await create_task()
    prediction.side_effect = [TemporaryModerationError("db blip"), True]

    await process_message(consumer, producer, make_message(event))

    assert prediction.await_count == 2
    assert (await fetch_task(task.id))["status"] == "completed"


@pytest.mark.anyio
@pytest.mark.parametrize(
    "value",
    [
        b"not json",
        b"\xff\xfe",
        json.dumps({"task_id": 1}).encode(),
        json.dumps({"event_id": "not-a-uuid", "task_id": 1, "item_id": 1}).encode(),
        json.dumps(
            {"event_id": "6f1c3a3e-4b0a-4c55-8a49-6e0d8f5b9d11", "task_id": "1", "item_id": 1}
        ).encode(),
    ],
)
async def test_invalid_message_goes_to_dlq(consumer, producer, sleep_calls, monkeypatch, value):
    mark_failed = AsyncMock()
    monkeypatch.setattr(worker, "mark_task_failed", mark_failed)
    msg = make_message(value=value)

    await process_message(consumer, producer, msg)

    body = dlq_body(producer)
    assert body["error_type"] == "PermanentModerationError"
    assert body["attempts"] == 1
    assert body["key"] == "42"
    assert sleep_calls == []
    assert_committed(consumer, msg)


@pytest.mark.anyio
async def test_dlq_unavailable_does_not_commit(consumer, producer, sleep_calls):
    producer.send_and_wait.side_effect = KafkaConnectionError("broker down")
    msg = make_message(value=b"not json")

    with pytest.raises(KafkaConnectionError):
        await process_message(consumer, producer, msg)

    consumer.commit.assert_not_awaited()


@pytest.mark.anyio
async def test_worker_converts_model_timeout_to_temporary_error(listing, monkeypatch):
    async def slow():
        await real_sleep(0.1)

    monkeypatch.setattr("services.moderation.pause_for_model", slow)
    monkeypatch.setattr(settings, "MODEL_TIMEOUT_S", 0.01)
    with pytest.raises(TemporaryModerationError, match="Model timeout"):
        await worker.run_prediction(listing)
