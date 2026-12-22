import asyncio
import time
from contextlib import asynccontextmanager
from typing import AsyncIterator

import asyncpg

import settings
from observability.metrics import PG_POOL_ACQUIRE, PG_POOL_IN_USE, PG_POOL_TIMEOUTS

_pool: asyncpg.Pool | None = None
_pool_loop: asyncio.AbstractEventLoop | None = None
_pool_lock: asyncio.Lock | None = None
_pool_lock_loop: asyncio.AbstractEventLoop | None = None


def _busy_connections() -> int:
    # asyncpg может повторно выдать соединение до возврата из await pool.release().
    # Снимаем состояние самого пула, чтобы не посчитать такое соединение дважды.
    pool = _pool
    if pool is None:
        return 0
    return pool.get_size() - pool.get_idle_size()


PG_POOL_IN_USE.set_function(_busy_connections)


class PoolAcquireTimeout(Exception):
    """Свободное соединение из пула не появилось за отведённое время."""


async def _get_pool() -> asyncpg.Pool:
    """Пул свой на event loop: в тестах у каждого теста свой цикл."""
    global _pool, _pool_loop, _pool_lock, _pool_lock_loop
    loop = asyncio.get_running_loop()
    if _pool is not None and _pool_loop is loop:
        return _pool
    # Без замка первые параллельные запросы создают несколько пулов, и лишние соединения остаются в PostgreSQL.
    if _pool_lock is None or _pool_lock_loop is not loop:
        _pool_lock = asyncio.Lock()
        _pool_lock_loop = loop
    async with _pool_lock:
        if _pool is None or _pool_loop is not loop:
            _pool = await asyncpg.create_pool(
                dsn=settings.DATABASE_URL,
                min_size=0,  # Первое соединение тоже открывается в пределах acquire timeout.
                max_size=settings.PG_POOL_MAX,
            )
            _pool_loop = loop
    return _pool


@asynccontextmanager
async def get_pg_connection(timeout: float | None = None) -> AsyncIterator[asyncpg.Connection]:
    pool = await _get_pool()
    acquire_timeout = settings.PG_POOL_ACQUIRE_TIMEOUT_S if timeout is None else timeout
    started = time.perf_counter()
    try:
        connection = await pool.acquire(timeout=acquire_timeout)
    except TimeoutError as exc:
        PG_POOL_TIMEOUTS.inc()
        raise PoolAcquireTimeout("PostgreSQL pool timeout") from exc
    finally:
        PG_POOL_ACQUIRE.observe(time.perf_counter() - started)
    try:
        yield connection
    finally:
        await pool.release(connection)
