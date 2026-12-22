from fastapi import APIRouter
from fastapi.responses import JSONResponse

from services.health import postgres_ready, redis_ready

router = APIRouter(tags=["health"])


@router.get("/health/live")
async def live() -> dict:
    return {"status": "ok"}


@router.get("/health/ready")
async def ready() -> JSONResponse:
    postgres_ok = await postgres_ready()
    redis_ok = await redis_ready()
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
