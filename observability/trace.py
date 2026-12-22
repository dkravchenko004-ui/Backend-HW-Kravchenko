import json
import logging
import queue
from contextvars import ContextVar
from datetime import datetime, timezone
from logging.handlers import QueueHandler, QueueListener
from uuid import uuid4

import settings

trace_id_var: ContextVar[str] = ContextVar("trace_id", default="")


def new_trace_id() -> str:
    return uuid4().hex


def get_trace_id() -> str:
    return trace_id_var.get()


def set_trace_id(trace_id: str):
    return trace_id_var.set(trace_id)


def job_record(job: str, **fields) -> dict:
    """У каждого запуска cron своя запись, даже если задача пропущена из-за блокировки."""
    return {
        "time": datetime.now(timezone.utc).isoformat(),
        "logger": job,
        "trace_id": new_trace_id(),
        **fields,
    }


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "time": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "trace_id": get_trace_id(),
        }
        if record.exc_info:
            payload["error"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False)


_logging_target: tuple[str, str] | None = None
_listener: QueueListener | None = None


class ContextQueueHandler(QueueHandler):
    """Форматирует строку сразу: trace_id живёт в contextvars текущего запроса, а не в потоке записи."""

    def prepare(self, record: logging.LogRecord) -> logging.LogRecord:
        record.msg = self.format(record)
        record.args = None
        record.exc_info = None
        record.exc_text = None
        return record


def setup_json_logging(filename: str) -> None:
    """Пишет JSON-строки в LOGS_DIR и дублирует их в консоль. В каждой строке есть trace_id."""
    global _logging_target, _listener
    target = (str(settings.LOGS_DIR), filename)
    if _logging_target == target:
        return
    settings.LOGS_DIR.mkdir(parents=True, exist_ok=True)
    formatter = JsonFormatter()
    file_handler = logging.FileHandler(settings.LOGS_DIR / filename, encoding="utf-8")
    file_handler.setFormatter(logging.Formatter("%(message)s"))
    console = logging.StreamHandler()
    console.setFormatter(logging.Formatter("%(message)s"))
    if _listener is not None:
        _listener.stop()
    log_queue: queue.Queue[logging.LogRecord] = queue.Queue()
    handler = ContextQueueHandler(log_queue)
    handler.setFormatter(formatter)
    _listener = QueueListener(log_queue, file_handler, console, respect_handler_level=True)
    _listener.start()
    root = logging.getLogger()
    root.handlers.clear()
    root.setLevel(logging.INFO)
    root.addHandler(handler)
    _logging_target = target
