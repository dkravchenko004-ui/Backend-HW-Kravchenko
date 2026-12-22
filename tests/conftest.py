import asyncio
from dataclasses import dataclass, field
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi.testclient import TestClient

import settings
from clients.postgres import get_pg_connection
from main import app
from repositories.items import ItemRepository
from repositories.users import UserRepository
from services.async_moderation import AsyncModerationService
from tests.db_helpers import fetch_outbox_event


@pytest.fixture(autouse=True)
def instant_model(monkeypatch):
    """В тестах модель не ждёт 0.1–6 секунд."""

    async def instant() -> None:
        return None

    monkeypatch.setattr(settings, "MODEL_FAILURE_RATE", 0)
    monkeypatch.setattr("services.moderation.pause_for_model", instant)


@pytest.fixture(autouse=True)
def logs_dir(tmp_path, monkeypatch):
    """Фоновые задачи пишут логи во временную папку, а не в logs/ проекта."""
    path = tmp_path / "logs"
    monkeypatch.setattr(settings, "LOGS_DIR", path)
    return path


@pytest.fixture(autouse=True)
def kafka_test_topics(monkeypatch):
    """Свой топик на тест: живые relay/воркер не должны разбирать тестовые события."""
    suffix = uuid4().hex[:12]
    monkeypatch.setattr(settings, "MODERATION_TOPIC", f"test.moderation.{suffix}")
    monkeypatch.setattr(settings, "MODERATION_DLQ_TOPIC", f"test.moderation.{suffix}.dlq")


@pytest.fixture
def client():
    with TestClient(app) as test_client:
        yield test_client
    app.dependency_overrides.clear()


@pytest.fixture
async def async_client():
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client
    app.dependency_overrides.clear()


@pytest.fixture
def listing() -> dict:
    return {
        "seller_id": 1,
        "is_verified_seller": True,
        "item_id": 100,
        "name": "Велосипед",
        "description": "Почти новый",
        "category": 3,
        "images_qty": 2,
    }


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


async def _ping_db() -> None:
    async with get_pg_connection() as connection:
        await connection.fetchval("SELECT 1 FROM advertisements LIMIT 1")


@pytest.fixture(scope="session")
def db_available() -> None:
    try:
        asyncio.run(_ping_db())
    except Exception as exc:
        pytest.skip(
            "PostgreSQL недоступен: docker compose up -d --wait postgres "
            f"&& pgmigrate -d . -t latest migrate ({exc!r})"
        )


@pytest.fixture
def user_repository(db_available) -> UserRepository:
    return UserRepository()


@pytest.fixture
def item_repository(db_available) -> ItemRepository:
    return ItemRepository()


@pytest.fixture
async def create_user(user_repository):
    created_ids = []

    async def _create(**overrides):
        data = {
            "first_name": "Иван",
            "last_name": "Петров",
            "is_verified": False,
            "violations_qty": 0,
            **overrides,
        }
        user = await user_repository.create(**data)
        created_ids.append(user.id)
        return user

    yield _create

    for user_id in created_ids:
        await user_repository.delete(user_id)


@pytest.fixture
async def create_item(item_repository, create_user):
    async def _create(is_verified: bool = False, **overrides):
        seller = await create_user(is_verified=is_verified)
        data = {
            "seller_id": seller.id,
            "name": "Велосипед",
            "description": "Почти новый",
            "category": 3,
            "images_qty": 2,
            **overrides,
        }
        return await item_repository.create(**data)

    return _create


@pytest.fixture
async def missing_item_id(create_item, user_repository) -> int:
    item = await create_item()
    await user_repository.delete(item.seller_id)
    return item.id


@dataclass
class DbCleanup:
    """Что тест создал в таблицах модерации: удаляется после теста."""

    task_ids: list[int] = field(default_factory=list)
    event_ids: list[UUID] = field(default_factory=list)


@pytest.fixture
async def db_cleanup(db_available):
    created = DbCleanup()
    yield created
    async with get_pg_connection() as connection:
        await connection.execute(
            "DELETE FROM outbox WHERE event_id = ANY($1::UUID[]) "
            "OR (payload->>'task_id')::INTEGER = ANY($2::INTEGER[])",
            created.event_ids,
            created.task_ids,
        )
        await connection.execute(
            "DELETE FROM processed_events WHERE event_id = ANY($1::UUID[])", created.event_ids
        )
        await connection.execute(
            "DELETE FROM moderation_results WHERE id = ANY($1::INTEGER[])", created.task_ids
        )


@pytest.fixture
async def create_task(create_item, db_cleanup):
    """Создаёт объявление и задачу на модерацию так же, как POST /async_predict."""

    async def _create(**item_overrides):
        item = await create_item(**item_overrides)
        task = await AsyncModerationService().create_task(item.id)
        db_cleanup.task_ids.append(task.id)
        event = await fetch_outbox_event(task.id)
        db_cleanup.event_ids.append(event["event_id"])
        # Помечаем отправленным, чтобы живой relay не утащил событие в Kafka.
        async with get_pg_connection() as connection:
            await connection.execute(
                "UPDATE outbox SET published_at = now() "
                "WHERE event_id = $1::UUID AND published_at IS NULL",
                event["event_id"],
            )
        return task, item, event

    return _create
