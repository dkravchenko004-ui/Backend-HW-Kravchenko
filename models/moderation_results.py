from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum


class TaskStatus(StrEnum):
    PENDING = "pending"
    COMPLETED = "completed"
    FAILED = "failed"


@dataclass(frozen=True)
class ModerationResultModel:
    id: int
    item_id: int
    status: TaskStatus
    is_violation: bool | None
    error_message: str | None
    created_at: datetime
    processed_at: datetime | None
