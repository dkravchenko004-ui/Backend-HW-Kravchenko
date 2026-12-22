import asyncio

from clients.postgres import get_pg_connection
from clients.redis import get_redis


async def postgres_ready() -> bool:
    try:
        async with get_pg_connection(timeout=1) as connection:
            await asyncio.wait_for(connection.fetchval("SELECT 1"), timeout=1)
    except Exception:
        return False
    return True


async def redis_ready() -> bool:
    try:
        await asyncio.wait_for(get_redis().ping(), timeout=0.3)
    except Exception:
        return False
    return True
