from dataclasses import dataclass


class RepositoryError(Exception):
    """Ошибка при работе с хранилищем решений модерации."""


@dataclass(frozen=True)
class StoredDecision:
    item_id: int
    seller_id: int
    has_violation: bool


class ModerationRepository:
    """In-memory хранилище результатов проверки объявлений."""

    def __init__(self) -> None:
        self._decisions: dict[int, StoredDecision] = {}

    def save_decision(self, item_id: int, seller_id: int, has_violation: bool) -> None:
        self._decisions[item_id] = StoredDecision(
            item_id=item_id,
            seller_id=seller_id,
            has_violation=has_violation,
        )

    def get_decision(self, item_id: int) -> StoredDecision | None:
        return self._decisions.get(item_id)

    def delete_decision(self, item_id: int) -> None:
        self._decisions.pop(item_id, None)
