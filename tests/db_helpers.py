import json

from clients.postgres import get_pg_connection


async def fetch_outbox_event(task_id: int) -> dict | None:
    async with get_pg_connection() as connection:
        row = await connection.fetchrow(
            "SELECT * FROM outbox WHERE (payload->>'task_id')::INTEGER = $1::INTEGER", task_id
        )
    return {**dict(row), "payload": json.loads(row["payload"])} if row else None


async def fetch_task(task_id: int) -> dict | None:
    async with get_pg_connection() as connection:
        row = await connection.fetchrow("SELECT * FROM moderation_results WHERE id = $1::INTEGER", task_id)
    return dict(row) if row else None
