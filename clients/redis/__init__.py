import asyncio

import redis.asyncio as redis

import settings

_client: redis.Redis | None = None
_loop: asyncio.AbstractEventLoop | None = None


def get_redis() -> redis.Redis:
    """Соединение asyncio живёт в том цикле, где его открыли, поэтому клиент свой на цикл."""
    global _client, _loop
    loop = asyncio.get_running_loop()
    if _client is None or _loop is not loop:
        _client = redis.from_url(
            settings.REDIS_URL,
            decode_responses=True,
            socket_connect_timeout=settings.REDIS_SOCKET_TIMEOUT_S,
            socket_timeout=settings.REDIS_SOCKET_TIMEOUT_S,
        )
        _loop = loop
    return _client
