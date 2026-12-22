import json

import pytest

import clients.postgres
import settings
from clients.postgres import get_pg_connection
from jobs import moderation_monitor as monitor
from jobs import outbox_cleanup
from repositories.moderation_results import ModerationResultRepository
from repositories.outbox import OutboxRepository


def read_log(logs_dir) -> list[dict]:
    path = logs_dir / "moderation_monitor.log"
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def test_db_unavailable_writes_not_ok_record(monkeypatch, logs_dir):
    monkeypatch.setattr(settings, "DATABASE_URL", "postgresql://postgres:postgres@127.0.0.1:1/hw")
    monkeypatch.setattr(clients.postgres, "_pool", None)
    monkeypatch.setattr(clients.postgres, "_pool_loop", None)

    assert monitor.main() == 0

    [record] = read_log(logs_dir)
    assert record["logger"] == "moderation_monitor"
    assert record["trace_id"]
    assert record["ok"] is False
    assert record["error"]
    assert "checked_at" in record


def test_second_instance_exits_immediately(logs_dir, monkeypatch, capsys):
    called = []
    monkeypatch.setattr(monitor, "build_record", lambda: called.append(1) or {})

    with monitor.single_instance(monitor.lock_file()) as acquired:
        assert acquired
        assert monitor.main() == 0

    record = json.loads(capsys.readouterr().err)
    assert record["trace_id"] and record["reason"] == "lock_busy"
    assert called == []
    assert not (logs_dir / "moderation_monitor.log").exists()


@pytest.mark.anyio
async def test_cleanup_error_has_own_trace_per_run(monkeypatch, capsys):
    async def unavailable():
        raise ConnectionError("database unavailable")

    monkeypatch.setattr(outbox_cleanup, "run_cleanup", unavailable)
    assert await outbox_cleanup.main() == 1
    assert await outbox_cleanup.main() == 1
    first, second = map(json.loads, capsys.readouterr().err.splitlines())
    assert first["status"] == "failed"
    assert "ConnectionError" in first["error"]
    assert first["trace_id"] and first["trace_id"] != second["trace_id"]


def test_lock_is_released_after_run(logs_dir):
    with monitor.single_instance(monitor.lock_file()) as first:
        assert first
    with monitor.single_instance(monitor.lock_file()) as second:
        assert second


@pytest.mark.integration
@pytest.mark.anyio
async def test_metrics_alert_on_old_pending_task(create_task, db_cleanup):
    task, _, _ = await create_task()
    async with get_pg_connection() as connection:
        await connection.execute(
            "UPDATE moderation_results SET created_at = now() - INTERVAL '11 minutes' "
            "WHERE id = $1::INTEGER",
            task.id,
        )
        unpublished = await OutboxRepository().insert(
            connection, "test.monitor.unpublished", str(task.id), {"task_id": task.id}
        )
    db_cleanup.event_ids.append(unpublished)

    metrics = await monitor.collect_metrics()

    assert metrics["pending_count"] >= 1
    assert metrics["oldest_pending_age_s"] >= 11 * 60
    assert metrics["alert"] is True
    assert metrics["outbox_unpublished_count"] >= 1
    assert metrics["oldest_unpublished_age_s"] is not None


@pytest.mark.integration
@pytest.mark.anyio
async def test_metrics_count_failed_last_hour(create_task):
    before = (await monitor.collect_metrics())["failed_last_hour"]
    task, _, _ = await create_task()
    async with get_pg_connection() as connection:
        await ModerationResultRepository().mark_failed(connection, task.id, "boom")

    metrics = await monitor.collect_metrics()

    assert metrics["failed_last_hour"] == before + 1
    assert set(metrics) == {
        "pending_count",
        "oldest_pending_age_s",
        "outbox_unpublished_count",
        "oldest_unpublished_age_s",
        "failed_last_hour",
        "alert",
    }


@pytest.mark.integration
def test_main_writes_ok_record(db_available, logs_dir):
    assert monitor.main() == 0

    [record] = read_log(logs_dir)
    assert record["trace_id"]
    assert record["ok"] is True
    assert isinstance(record["alert"], bool)
