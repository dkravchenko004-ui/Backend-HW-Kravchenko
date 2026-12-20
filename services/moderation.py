import asyncio
import random
import time

import settings
from observability.metrics import (
    MODEL_DURATION,
    MODEL_IN_FLIGHT,
    MODEL_PREDICTIONS,
    MODEL_REJECTED,
)
from repositories.items import ItemRepository
from repositories.moderation import ModerationRepository, RepositoryError
from schemas.predict import PredictRequest


class ModerationServiceError(Exception):
    """Ошибка бизнес-логики модерации."""


class ItemNotFoundError(Exception):
    """Объявление не найдено."""


class ItemClosedError(Exception):
    """Объявление закрыто, новую модерацию не ставим."""


class ModelError(Exception):
    """Модель не смогла посчитать результат."""


class ModelTimeoutError(Exception):
    """Модель не ответила за MODEL_TIMEOUT_S."""


class ModelBusyError(Exception):
    """Свободного слота модели не появилось за MODEL_QUEUE_TIMEOUT_S."""


class ModerationService:
    def __init__(
        self,
        repository: ModerationRepository,
        items: ItemRepository | None = None,
    ) -> None:
        self._repository = repository
        self._items = items or ItemRepository()

    def predict(self, listing: PredictRequest, has_violation: bool | None = None) -> bool:
        if has_violation is None:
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
        cached, revision = await self._repository.lookup(item_id)
        if cached is not None:
            return cached
        try:
            row = await self._items.get_for_prediction(item_id)
        except RepositoryError as exc:
            raise ModerationServiceError("Failed to load item") from exc
        if row is None:
            raise ItemNotFoundError(f"Item {item_id} not found")
        if row.get("is_closed"):
            raise ItemClosedError(f"Item {item_id} is closed")
        listing = PredictRequest(**row)
        result = await predict_sync(listing)
        try:
            await self._repository.save_if_current(item_id, listing.seller_id, result, revision)
        except RepositoryError as exc:
            raise ModerationServiceError("Failed to save moderation decision") from exc
        return result

    @staticmethod
    def _has_violation(listing: PredictRequest) -> bool:
        return has_violation(listing)


def model_delay_seconds() -> float:
    return random.uniform(settings.MODEL_DELAY_MIN_S, settings.MODEL_DELAY_MAX_S)


async def pause_for_model() -> None:
    """Случайная пауза модели, чтобы повторное чтение из кэша было заметно быстрее."""
    await asyncio.sleep(model_delay_seconds())


async def call_model(listing: PredictRequest) -> bool:
    started = time.perf_counter()
    try:
        await pause_for_model()
        if random.random() < settings.MODEL_FAILURE_RATE:
            raise ModelError("Model failed")
        result = has_violation(listing)
    except ModelError:
        MODEL_PREDICTIONS.labels("error").inc()
        raise
    else:
        MODEL_PREDICTIONS.labels("violation" if result else "ok").inc()
        return result
    finally:
        MODEL_DURATION.observe(time.perf_counter() - started)


_model_slots: asyncio.Semaphore | None = None
_model_slots_loop: asyncio.AbstractEventLoop | None = None


def _slots() -> asyncio.Semaphore:
    """Семафор свой на event loop: в тестах у каждого теста свой цикл."""
    global _model_slots, _model_slots_loop
    loop = asyncio.get_running_loop()
    if _model_slots is None or _model_slots_loop is not loop:
        _model_slots = asyncio.Semaphore(settings.MODEL_MAX_CONCURRENCY)
        _model_slots_loop = loop
    return _model_slots


async def predict_sync(listing: PredictRequest) -> bool:
    """Вызов модели из синхронной ручки. Лишние запросы не копятся в бесконечной очереди."""
    slots = _slots()
    try:
        await asyncio.wait_for(slots.acquire(), timeout=settings.MODEL_QUEUE_TIMEOUT_S)
    except TimeoutError as exc:
        MODEL_REJECTED.inc()
        raise ModelBusyError("Model is busy") from exc
    MODEL_IN_FLIGHT.inc()
    try:
        return await predict_with_timeout(listing)
    finally:
        MODEL_IN_FLIGHT.dec()
        slots.release()


async def predict_with_timeout(listing: PredictRequest) -> bool:
    try:
        async with asyncio.timeout(settings.MODEL_TIMEOUT_S):
            return await call_model(listing)
    except TimeoutError as exc:
        # asyncio.timeout отменяет ожидание модели, внутри call_model это CancelledError.
        MODEL_PREDICTIONS.labels("timeout").inc()
        raise ModelTimeoutError("Model timed out") from exc


def has_violation(listing: PredictRequest) -> bool:
    """Правило модерации. Его же использует фоновый воркер."""
    # Подтверждённый продавец публикует без нарушений.
    # Неподтверждённый — без нарушений только при наличии изображений.
    if listing.is_verified_seller:
        return False
    return listing.images_qty == 0
