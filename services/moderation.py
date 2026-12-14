import asyncio
import random

from repositories.items import ItemRepository
from repositories.moderation import ModerationRepository, RepositoryError
from schemas.predict import PredictRequest


class ModerationServiceError(Exception):
    """Ошибка бизнес-логики модерации."""


class ItemNotFoundError(Exception):
    """Объявление не найдено."""


class ItemClosedError(Exception):
    """Объявление закрыто, новую модерацию не ставим."""


class ModerationService:
    def __init__(
        self,
        repository: ModerationRepository,
        items: ItemRepository | None = None,
    ) -> None:
        self._repository = repository
        self._items = items or ItemRepository()

    def predict(self, listing: PredictRequest) -> bool:
        has_violation = self._has_violation(listing)
        try:
            self._repository.save_decision(
                item_id=listing.item_id,
                seller_id=listing.seller_id,
                has_violation=has_violation,
            )
        except RepositoryError as exc:
            raise ModerationServiceError("Failed to save moderation decision") from exc
        return has_violation

    async def simple_predict(self, item_id: int) -> bool:
        try:
            row = await self._items.get_for_prediction(item_id)
        except RepositoryError as exc:
            raise ModerationServiceError("Failed to load item") from exc
        if row is None:
            raise ItemNotFoundError(f"Item {item_id} not found")
        return self.predict(PredictRequest(**row))

    @staticmethod
    def _has_violation(listing: PredictRequest) -> bool:
        return has_violation(listing)


def model_delay_seconds() -> float:
    return random.uniform(0.1, 6)


async def pause_for_model() -> None:
    """Случайная пауза модели, чтобы повторное чтение из кэша было заметно быстрее."""
    await asyncio.sleep(model_delay_seconds())


def has_violation(listing: PredictRequest) -> bool:
    """Правило модерации. Его же использует фоновый воркер."""
    # Подтверждённый продавец публикует без нарушений.
    # Неподтверждённый — без нарушений только при наличии изображений.
    if listing.is_verified_seller:
        return False
    return listing.images_qty == 0
