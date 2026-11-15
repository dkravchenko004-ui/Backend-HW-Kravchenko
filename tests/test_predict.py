import pytest

from dependencies import get_moderation_service
from main import app
from repositories.moderation import ModerationRepository, RepositoryError
from services.moderation import ModerationService


@pytest.mark.parametrize(
    ("is_verified_seller", "images_qty", "expected"),
    [
        (True, 0, False),
        (True, 5, False),
        (False, 1, False),
        (False, 8, False),
        (False, 0, True),
    ],
)
def test_predict_returns_violation_flag(client, listing, is_verified_seller, images_qty, expected):
    payload = {
        **listing,
        "is_verified_seller": is_verified_seller,
        "images_qty": images_qty,
    }

    response = client.post("/predict", json=payload)

    assert response.status_code == 200
    assert response.json() is expected


@pytest.mark.parametrize(
    "field",
    [
        "seller_id",
        "is_verified_seller",
        "item_id",
        "name",
        "description",
        "category",
        "images_qty",
    ],
)
def test_missing_required_field_returns_400(client, listing, field):
    payload = dict(listing)
    del payload[field]

    response = client.post("/predict", json=payload)

    assert response.status_code == 400


@pytest.mark.parametrize(
    "overrides",
    [
        {"seller_id": "abc"},
        {"seller_id": 1.5},
        {"seller_id": 0},
        {"seller_id": -1},
        {"is_verified_seller": "true"},
        {"is_verified_seller": 1},
        {"item_id": "10"},
        {"item_id": 0},
        {"name": ""},
        {"name": 15},
        {"description": None},
        {"category": "electronics"},
        {"images_qty": -1},
        {"images_qty": "2"},
    ],
)
def test_invalid_values_return_400(client, listing, overrides):
    response = client.post("/predict", json={**listing, **overrides})

    assert response.status_code == 400


def test_missing_body_returns_400(client):
    response = client.post("/predict")

    assert response.status_code == 400


def test_business_logic_error_returns_500(client, listing):
    class FailingRepository(ModerationRepository):
        def save_decision(self, item_id: int, seller_id: int, has_violation: bool) -> None:
            raise RepositoryError("storage unavailable")

    app.dependency_overrides[get_moderation_service] = lambda: ModerationService(
        FailingRepository()
    )

    response = client.post("/predict", json=listing)

    assert response.status_code == 500
    assert response.json()["detail"] == "Internal moderation error"


def test_root_returns_hello_world(client):
    response = client.get("/")

    assert response.status_code == 200
    assert response.json() == {"message": "Hello World"}
