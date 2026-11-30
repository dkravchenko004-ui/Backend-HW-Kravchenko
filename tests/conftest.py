import asyncio

import pytest
from fastapi.testclient import TestClient

from clients.postgres import get_pg_connection
from main import app
from repositories.items import ItemRepository
from repositories.users import UserRepository


@pytest.fixture
def client():
    with TestClient(app) as test_client:
        yield test_client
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
        await connection.fetchval("SELECT 1 FROM items LIMIT 1")


@pytest.fixture(scope="session")
def db_available() -> None:
    try:
        asyncio.run(_ping_db())
    except Exception as exc:
        pytest.skip(
            "PostgreSQL недоступен: docker compose up -d --wait postgres "
            f"&& pgmigrate -d db -t latest migrate ({exc!r})"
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
