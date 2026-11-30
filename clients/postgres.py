import os
from contextlib import asynccontextmanager
from typing import AsyncIterator

import asyncpg

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5435/hw")


@asynccontextmanager
async def get_pg_connection() -> AsyncIterator[asyncpg.Connection]:
    connection = await asyncpg.connect(DATABASE_URL)
    try:
        yield connection
    finally:
        await connection.close()
