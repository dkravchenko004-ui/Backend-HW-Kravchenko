import httpx
import pytest

from dependencies import get_moderation_service
from main import app
from repositories.items import ItemRepository
from repositories.moderation import ModerationRepository, RepositoryError
from services.moderation import ItemNotFoundError, ModerationService, ModerationServiceError


@pytest.fixture
async def async_client():
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


@pytest.mark.integration
@pytest.mark.anyio
@pytest.mark.parametrize(
    ("is_verified", "images_qty", "expected"),
    [
        (True, 0, False),
        (True, 3, False),
        (False, 1, False),
        (False, 0, True),
    ],
)
async def test_simple_predict_returns_violation_flag(
    async_client, create_item, is_verified, images_qty, expected
):
    item = await create_item(is_verified=is_verified, images_qty=images_qty)

    response = await async_client.post("/simple_predict", params={"item_id": item.id})

    assert response.status_code == 200
    assert response.json() is expected


@pytest.mark.integration
@pytest.mark.anyio
async def test_simple_predict_missing_item_returns_404(async_client, missing_item_id):
    response = await async_client.post("/simple_predict", params={"item_id": missing_item_id})

    assert response.status_code == 404
    assert response.json()["detail"] == "Item not found"


@pytest.mark.parametrize(
    "params",
    [
        {},
        {"item_id": 0},
        {"item_id": -1},
        {"item_id": "abc"},
        {"item_id": 1.5},
        {"item_id": ""},
    ],
)
def test_simple_predict_invalid_item_id_returns_400(client, params):
    response = client.post("/simple_predict", params=params)

    assert response.status_code == 400


class MissCache:
    async def get(self, key: str) -> None:
        return None

    async def revision(self, key: str) -> str:
        return "0"

    async def set_if_current(self, key: str, value: str, revision: str) -> bool:
        return True


class FakeItemRepository(ItemRepository):
    def __init__(self, rows: dict[int, dict]) -> None:
        self._rows = rows

    async def get_for_prediction(self, item_id: int) -> dict | None:
        return self._rows.get(item_id)


class FailingItemRepository(ItemRepository):
    async def get_for_prediction(self, item_id: int) -> dict | None:
        raise RepositoryError("database unavailable")


def test_simple_predict_storage_error_returns_500(client):
    app.dependency_overrides[get_moderation_service] = lambda: ModerationService(
        ModerationRepository(MissCache()), FailingItemRepository()
    )

    response = client.post("/simple_predict", params={"item_id": 1})

    assert response.status_code == 500
    assert response.json()["detail"] == "Internal moderation error"


def make_row(is_verified_seller: bool, images_qty: int) -> dict:
    return {
        "seller_id": 1,
        "is_verified_seller": is_verified_seller,
        "item_id": 10,
        "name": "Велосипед",
        "description": "Почти новый",
        "category": 3,
        "images_qty": images_qty,
    }


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("is_verified_seller", "images_qty", "expected"),
    [
        (True, 0, False),
        (False, 2, False),
        (False, 0, True),
    ],
)
async def test_service_simple_predict(is_verified_seller, images_qty, expected):
    repository = ModerationRepository(MissCache())
    service = ModerationService(
        repository, FakeItemRepository({10: make_row(is_verified_seller, images_qty)})
    )

    assert await service.simple_predict(10) is expected
    assert repository.get_decision(10).has_violation is expected


@pytest.mark.anyio
async def test_service_simple_predict_missing_item():
    service = ModerationService(ModerationRepository(MissCache()), FakeItemRepository({}))

    with pytest.raises(ItemNotFoundError):
        await service.simple_predict(10)


@pytest.mark.anyio
async def test_service_simple_predict_storage_error():
    service = ModerationService(ModerationRepository(MissCache()), FailingItemRepository())

    with pytest.raises(ModerationServiceError):
        await service.simple_predict(10)
