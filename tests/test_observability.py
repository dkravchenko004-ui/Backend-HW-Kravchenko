import asyncio

import pytest
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError as RedisConnectionError

import settings
from clients.postgres import get_pg_connection
from repositories.prediction_cache import PredictionCache


def sample(name: str, labels: dict | None = None) -> float:
    value = REGISTRY.get_sample_value(name, labels or {})
    return 0.0 if value is None else value


def test_metrics_use_route_template(client, monkeypatch):
    async def missing(self, task_id):
        from services.async_moderation import TaskNotFoundError

        raise TaskNotFoundError("missing")

    monkeypatch.setattr(
        "services.async_moderation.AsyncModerationService.get_result", missing
    )
    before = sample(
        "http_requests_total",
        {"method": "GET", "path": "/moderation_result/{task_id}", "status": "404"},
    )

    assert client.get("/moderation_result/1").status_code == 404
    assert client.get("/moderation_result/2").status_code == 404

    after = sample(
        "http_requests_total",
        {"method": "GET", "path": "/moderation_result/{task_id}", "status": "404"},
    )
    assert after - before == 2


@pytest.mark.parametrize("path", ["/no-such-route", "/health/unknown", "/metrics-other"])
def test_unknown_path_is_unmatched(client, path):
    before = sample(
        "http_requests_total",
        {"method": "GET", "path": "unmatched", "status": "404"},
    )
    assert client.get(path).status_code == 404
    after = sample(
        "http_requests_total",
        {"method": "GET", "path": "unmatched", "status": "404"},
    )
    assert after - before == 1


def test_handler_exception_counts_as_500_and_releases_in_flight(client, listing, monkeypatch):
    async def boom(listing):
        raise RuntimeError("boom")

    monkeypatch.setattr("routers.predict.predict_sync", boom)
    before_errors = sample(
        "http_requests_total",
        {"method": "POST", "path": "/predict", "status": "500"},
    )
    before_flight = sample("http_in_flight_requests")

    with pytest.raises(RuntimeError):
        client.post("/predict", json=listing)

    assert sample(
        "http_requests_total",
        {"method": "POST", "path": "/predict", "status": "500"},
    ) - before_errors == 1
    assert sample("http_in_flight_requests") == before_flight


def test_health_routes_are_not_counted(client):
    before = sample(
        "http_requests_total",
        {"method": "GET", "path": "/health/live", "status": "200"},
    )
    assert client.get("/health/live").status_code == 200
    assert (
        sample(
            "http_requests_total",
            {"method": "GET", "path": "/health/live", "status": "200"},
        )
        == before
    )


@pytest.mark.integration
@pytest.mark.anyio
async def test_model_timeout_returns_503(async_client, create_item, monkeypatch):
    item = await create_item()

    async def slow() -> None:
        await asyncio.sleep(0.2)

    monkeypatch.setattr("services.moderation.pause_for_model", slow)
    monkeypatch.setattr(settings, "MODEL_TIMEOUT_S", 0.05)
    before = sample("model_predictions_total", {"result": "timeout"})

    response = await async_client.post("/simple_predict", params={"item_id": item.id})

    assert response.status_code == 503
    assert sample("model_predictions_total", {"result": "timeout"}) - before == 1


@pytest.mark.integration
@pytest.mark.anyio
@pytest.mark.parametrize("failure", ["read", "write"])
async def test_redis_error_does_not_break_simple_predict(async_client, create_item, monkeypatch, failure):
    item = await create_item()

    class BrokenRedis:
        async def get(self, key):
            if failure == "read":
                raise RedisConnectionError("redis down")
            return None

        async def eval(self, *args):
            raise RedisConnectionError("redis down")

    monkeypatch.setattr(PredictionCache, "_redis", lambda self: BrokenRedis())
    before = sample("cache_requests_total", {"result": "error"})

    response = await async_client.post("/simple_predict", params={"item_id": item.id})

    assert response.status_code == 200
    assert sample("cache_requests_total", {"result": "error"}) - before >= 1


def test_health_live_is_always_ok(client):
    assert client.get("/health/live").json() == {"status": "ok"}


@pytest.mark.parametrize(
    "postgres_down, redis_down, status_code, body_status",
    [
        (False, False, 200, "ok"),
        (False, True, 200, "degraded"),
        (True, False, 503, "unavailable"),
    ],
)
def test_health_ready(client, monkeypatch, postgres_down, redis_down, status_code, body_status):
    async def postgres() -> bool:
        return not postgres_down

    async def redis() -> bool:
        return not redis_down

    monkeypatch.setattr("routers.health._postgres_ready", postgres)
    monkeypatch.setattr("routers.health._redis_ready", redis)
    response = client.get("/health/ready")
    assert response.status_code == status_code
    assert response.json()["status"] == body_status
    if redis_down:
        assert response.json()["redis"] == "unavailable"


@pytest.mark.parametrize("path", ["/metrics", "/metrics/"])
def test_metrics_without_redirect_or_self_counting(client, path):
    labels = {"method": "GET", "path": path, "status": "200"}
    before = sample("http_requests_total", labels)
    response = client.get(path, follow_redirects=False)
    assert response.status_code == 200
    assert "pg_pool_acquire_seconds_bucket" in response.text
    assert sample("http_requests_total", labels) == before


def test_predict_model_failure_is_counted(client, listing, monkeypatch):
    monkeypatch.setattr(settings, "MODEL_FAILURE_RATE", 1)
    before = sample("model_predictions_total", {"result": "error"})
    response = client.post("/predict", json=listing)
    assert response.status_code == 500
    assert sample("model_predictions_total", {"result": "error"}) - before == 1


def test_predict_timeout_without_db(client, listing, monkeypatch):
    async def slow():
        await asyncio.sleep(0.1)

    monkeypatch.setattr("services.moderation.pause_for_model", slow)
    monkeypatch.setattr(settings, "MODEL_TIMEOUT_S", 0.01)
    before = sample("model_predictions_total", {"result": "timeout"})
    response = client.post("/predict", json=listing)
    assert response.status_code == 503
    assert "/async_predict" in response.json()["detail"]
    assert sample("model_predictions_total", {"result": "timeout"}) - before == 1


@pytest.mark.integration
@pytest.mark.anyio
async def test_pool_saturation_returns_503_and_releases_connection(
    async_client, create_item, monkeypatch
):
    monkeypatch.setattr(settings, "PG_POOL_MAX", 1)
    item = await create_item()
    monkeypatch.setattr(settings, "PG_POOL_ACQUIRE_TIMEOUT_S", 0.1)
    before = sample("pg_pool_in_use")
    assert before == 0
    timeouts = sample("pg_pool_acquire_timeouts_total")
    count = sample("pg_pool_acquire_seconds_count")
    async with get_pg_connection():
        assert sample("pg_pool_in_use") == before + 1
        response = await async_client.post("/simple_predict", params={"item_id": item.id})
        assert response.status_code == 503
        assert response.json()["detail"] == "Database is busy"
    assert sample("pg_pool_in_use") == before
    assert sample("pg_pool_acquire_timeouts_total") - timeouts == 1
    assert sample("pg_pool_acquire_seconds_count") - count == 2
