"""Мониторинг асинхронной модерации по расписанию.

Запуск из корня проекта: python -m jobs.moderation_monitor
Каждый запуск дописывает одну строку JSON в logs/moderation_monitor.log.
Периодичность (раз в 5 минут) задаёт cron, см. jobs/crontab.example.
"""

import asyncio
import json
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import IO, Any

import settings
from clients.postgres import get_pg_connection
from observability.trace import job_record

try:
    import fcntl
except ImportError:  # Windows: для локального запуска; в cron (Linux) работает fcntl.flock
    fcntl = None
    import msvcrt

ALERT_PENDING_AGE_S = 10 * 60
DB_TIMEOUT_S = 5.0


def log_file() -> Path:
    return settings.LOGS_DIR / "moderation_monitor.log"


def lock_file() -> Path:
    return settings.LOGS_DIR / "moderation_monitor.lock"


def _try_lock(file: IO[str]) -> bool:
    try:
        if fcntl is not None:
            fcntl.flock(file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        else:
            file.seek(0)
            msvcrt.locking(file.fileno(), msvcrt.LK_NBLCK, 1)
    except OSError:
        return False
    return True


def _unlock(file: IO[str]) -> None:
    if fcntl is not None:
        fcntl.flock(file.fileno(), fcntl.LOCK_UN)
    else:
        file.seek(0)
        msvcrt.locking(file.fileno(), msvcrt.LK_UNLCK, 1)


@contextmanager
def single_instance(path: Path) -> Iterator[bool]:
    """Неблокирующий flock: True — замок наш, False — уже работает другой экземпляр."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a+") as file:
        acquired = _try_lock(file)
        try:
            yield acquired
        finally:
            if acquired:
                _unlock(file)


def _seconds(value: Any) -> float | None:
    return None if value is None else round(float(value), 1)


async def collect_metrics() -> dict[str, Any]:
    async with get_pg_connection(timeout=DB_TIMEOUT_S) as connection:
        tasks = await connection.fetchrow(
            """
            SELECT
                count(*) FILTER (WHERE status = 'pending') AS pending_count,
                EXTRACT(EPOCH FROM now() - min(created_at) FILTER (WHERE status = 'pending'))
                    AS oldest_pending_age_s,
                count(*) FILTER (
                    WHERE status = 'failed' AND processed_at >= now() - INTERVAL '1 hour'
                ) AS failed_last_hour
            FROM moderation_results
            """
        )
        outbox = await connection.fetchrow(
            """
            SELECT
                count(*) AS unpublished_count,
                EXTRACT(EPOCH FROM now() - min(created_at)) AS oldest_unpublished_age_s
            FROM outbox
            WHERE published_at IS NULL
            """
        )

    oldest_pending_age_s = _seconds(tasks["oldest_pending_age_s"])
    return {
        "pending_count": tasks["pending_count"],
        "oldest_pending_age_s": oldest_pending_age_s,
        "outbox_unpublished_count": outbox["unpublished_count"],
        "oldest_unpublished_age_s": _seconds(outbox["oldest_unpublished_age_s"]),
        "failed_last_hour": tasks["failed_last_hour"],
        "alert": oldest_pending_age_s is not None and oldest_pending_age_s > ALERT_PENDING_AGE_S,
    }


def build_record() -> dict[str, Any]:
    checked_at = datetime.now(timezone.utc).isoformat()
    try:
        metrics = asyncio.run(collect_metrics())
    except Exception as error:
        # Недоступная БД — это результат проверки, а не падение скрипта.
        return {"checked_at": checked_at, "ok": False, "error": f"{type(error).__name__}: {error}"}
    return {"checked_at": checked_at, "ok": True, **metrics}


def write_record(record: dict[str, Any]) -> None:
    path = log_file()
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as file:
        file.write(json.dumps(record, ensure_ascii=False) + "\n")


def main() -> int:
    with single_instance(lock_file()) as acquired:
        if not acquired:
            record = job_record("moderation_monitor", status="skipped", reason="lock_busy")
            print(json.dumps(record), file=sys.stderr)
            return 0
        record = job_record("moderation_monitor", **build_record())
        write_record(record)
        print(json.dumps(record, ensure_ascii=False))
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
