from contextlib import asynccontextmanager
from typing import AsyncIterator

import asyncpg

import settings

DATABASE_URL = settings.DATABASE_URL


@asynccontextmanager
async def get_pg_connection(timeout: float = 10.0) -> AsyncIterator[asyncpg.Connection]:
    connection = await asyncpg.connect(DATABASE_URL, timeout=timeout)
    try:
        yield connection
    finally:
        await connection.close()
