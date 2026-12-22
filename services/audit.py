"""Аудит-лог решений модерации. Пишется через FastAPI BackgroundTasks после ответа."""

import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import settings
from observability.trace import get_trace_id

logger = logging.getLogger("audit")


def audit_log_path() -> Path:
    return settings.LOGS_DIR / "predictions.jsonl"


def write_prediction_audit(item_id: int, is_violation: bool, endpoint: str) -> None:
    """Дописывает одну строку JSON. Ошибку только логируем: ответ клиенту уже ушёл,
    и сбой аудита не должен ни на что влиять."""
    record = {
        "logged_at": datetime.now(timezone.utc).isoformat(),
        "item_id": item_id,
        "is_violation": is_violation,
        "endpoint": endpoint,
        "trace_id": get_trace_id(),
    }
    try:
        path = audit_log_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "a", encoding="utf-8") as file:
            file.write(json.dumps(record, ensure_ascii=False) + "\n")
    except Exception:
        logger.exception("Не удалось записать аудит-лог: %s", record)
