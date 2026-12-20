from dataclasses import dataclass

from observability.metrics import CACHE_REQUESTS
from repositories.prediction_cache import CacheUnavailable, PredictionCache, simple_predict_key


class RepositoryError(Exception):
    """Ошибка при работе с хранилищем решений модерации."""


@dataclass(frozen=True)
class StoredDecision:
    item_id: int
    seller_id: int
    has_violation: bool


class ModerationRepository:
    """Решения в памяти процесса и кэш /simple_predict в Redis."""

    def __init__(self, cache: PredictionCache | None = None) -> None:
        self._cache = cache or PredictionCache()
        self._decisions: dict[int, StoredDecision] = {}

    def save_decision(self, item_id: int, seller_id: int, has_violation: bool) -> None:
        self._decisions[item_id] = StoredDecision(
            item_id=item_id,
            seller_id=seller_id,
            has_violation=has_violation,
        )

    def get_decision(self, item_id: int) -> StoredDecision | None:
        return self._decisions.get(item_id)

    async def lookup(self, item_id: int) -> tuple[bool | None, str | None]:
        """При промахе фиксируем версию до чтения БД и запуска модели."""
        key = simple_predict_key(item_id)
        try:
            raw = await self._cache.get(key)
        except CacheUnavailable:
            return None, None
        if raw is not None:
            CACHE_REQUESTS.labels("hit").inc()
            return raw == "1", None
        CACHE_REQUESTS.labels("miss").inc()
        return None, await self._cache.revision(key)

    async def save_if_current(
        self, item_id: int, seller_id: int, result: bool, revision: str | None
    ) -> None:
        # После /close запоздавший ответ не должен восстановить ни один кэш.
        if revision is not None and await self._cache.set_if_current(
            simple_predict_key(item_id), "1" if result else "0", revision
        ):
            self.save_decision(item_id, seller_id, result)

    async def delete_decision(self, item_id: int) -> None:
        await self._cache.delete(simple_predict_key(item_id))
        self._decisions.pop(item_id, None)
