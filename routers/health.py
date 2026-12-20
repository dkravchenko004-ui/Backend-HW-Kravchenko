import asyncio

from fastapi import APIRouter
from fastapi.responses import JSONResponse

from clients.postgres import get_pg_connection
from clients.redis import get_redis

router = APIRouter(tags=["health"])


@router.get("/health/live")
async def live() -> dict:
    return {"status": "ok"}


@router.get("/health/ready")
async def ready() -> JSONResponse:
    postgres_ok = await _postgres_ready()
    redis_ok = await _redis_ready()
    if not postgres_ok:
        return JSONResponse(
            status_code=503,
            content={"status": "unavailable", "postgres": "unavailable", "redis": "ok" if redis_ok else "unavailable"},
        )
    if not redis_ok:
        return JSONResponse(
            status_code=200,
            content={"status": "degraded", "postgres": "ok", "redis": "unavailable"},
        )
    return JSONResponse(status_code=200, content={"status": "ok", "postgres": "ok", "redis": "ok"})


async def _postgres_ready() -> bool:
    try:
        async with get_pg_connection(timeout=1) as connection:
            await asyncio.wait_for(connection.fetchval("SELECT 1"), timeout=1)
    except Exception:
        return False
    return True


async def _redis_ready() -> bool:
    try:
        await asyncio.wait_for(get_redis().ping(), timeout=0.3)
    except Exception:
        return False
    return True
