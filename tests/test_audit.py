import json
from datetime import datetime
from unittest.mock import AsyncMock

import pytest

from dependencies import get_moderation_service
from main import app
from repositories.items import ItemRepository
from repositories.moderation import ModerationRepository
from services import audit
from services.moderation import ModerationService


class FakeItemRepository(ItemRepository):
    async def get_for_prediction(self, item_id: int, connection=None) -> dict | None:
        return {
            "seller_id": 1,
            "is_verified_seller": False,
            "item_id": item_id,
            "name": "Велосипед",
            "description": "Почти новый",
            "category": 3,
            "images_qty": 0,
        }


@pytest.fixture
def fake_items_service():
    cache = AsyncMock()
    cache.get.return_value = None
    cache.revision.return_value = "0"
    app.dependency_overrides[get_moderation_service] = lambda: ModerationService(
        ModerationRepository(cache), FakeItemRepository()
    )


def read_audit(logs_dir) -> list[dict]:
    path = logs_dir / "predictions.jsonl"
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def test_simple_predict_writes_audit_record(client, fake_items_service, logs_dir):
    response = client.post("/simple_predict", params={"item_id": 55})

    assert response.status_code == 200
    assert response.json() is True
    [record] = read_audit(logs_dir)
    assert record["item_id"] == 55
    assert record["is_violation"] is True
    assert record["endpoint"] == "/simple_predict"
    datetime.fromisoformat(record["logged_at"])


def test_predict_writes_audit_record(client, listing, logs_dir):
    response = client.post("/predict", json=listing)

    assert response.status_code == 200
    [record] = read_audit(logs_dir)
    assert record["item_id"] == listing["item_id"]
    assert record["is_violation"] is False
    assert record["endpoint"] == "/predict"
    assert record["trace_id"] == response.headers["X-Request-ID"]
    assert record["trace_id"]


def test_audit_appends_one_line_per_request(client, listing, logs_dir):
    client.post("/predict", json=listing)
    client.post("/predict", json={**listing, "item_id": 101})

    assert [r["item_id"] for r in read_audit(logs_dir)] == [100, 101]


def test_no_audit_record_for_failed_request(client, logs_dir):
    client.post("/predict", json={})

    assert not (logs_dir / "predictions.jsonl").exists()


def test_audit_write_error_does_not_affect_response(client, listing, monkeypatch, tmp_path):
    # Путь указывает на папку: открыть её как файл нельзя.
    monkeypatch.setattr(audit, "audit_log_path", lambda: tmp_path)

    response = client.post("/predict", json=listing)

    assert response.status_code == 200
    assert response.json() is False
