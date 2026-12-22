"""Чистка outbox и processed_events по расписанию.

Запуск из корня проекта: python -m jobs.outbox_cleanup
Удаляет опубликованные строки outbox старше суток и processed_events старше 7 дней.
Перед работой берёт pg_try_advisory_lock. Если замок занят, сразу выходит.
"""

import asyncio
import json
import sys

from clients.postgres import get_pg_connection
from observability.trace import job_record

LOCK_ID = 4_000_001


async def cleanup(connection) -> tuple[str, str]:
    outbox_status = await connection.execute(
        """
        DELETE FROM outbox
        WHERE published_at IS NOT NULL
          AND published_at < now() - INTERVAL '1 day'
        """
    )
    events_status = await connection.execute(
        """
        DELETE FROM processed_events
        WHERE processed_at < now() - INTERVAL '7 days'
        """
    )
    return outbox_status, events_status


async def run_cleanup() -> dict:
    async with get_pg_connection() as connection:
        locked = await connection.fetchval("SELECT pg_try_advisory_lock($1::bigint)", LOCK_ID)
        if not locked:
            return {"status": "skipped", "reason": "lock_busy"}
        try:
            outbox_status, events_status = await cleanup(connection)
        finally:
            await connection.execute("SELECT pg_advisory_unlock($1::bigint)", LOCK_ID)
    return {"status": "completed", "outbox": outbox_status, "processed_events": events_status}


async def main() -> int:
    try:
        result = await run_cleanup()
    except Exception as exc:
        record = job_record("outbox_cleanup", status="failed", error=f"{type(exc).__name__}: {exc}")
        print(json.dumps(record, ensure_ascii=False), file=sys.stderr)
        return 1
    print(json.dumps(job_record("outbox_cleanup", **result), ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
