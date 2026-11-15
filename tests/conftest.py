import pytest
from fastapi.testclient import TestClient

from main import app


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
