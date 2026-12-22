import logging
from time import monotonic

from redis.exceptions import RedisError

from clients.redis import get_redis
from observability.metrics import CACHE_REQUESTS

logger = logging.getLogger("prediction_cache")


class CacheUnavailable(Exception):
    """Redis не ответил. Вызывающий код идёт в PostgreSQL."""


class PredictionCache:
    """Кэш сохранённых результатов предсказания.

    Ключ удаляется сразу, когда результат меняется или объявление закрывают.
    10 минут оставлены как запас: если удаление ключа не случилось, устаревший
    флаг нарушения не должен жить часами. Короче нет смысла — результат читают
    чаще, чем он меняется.
    """

    TTL_SECONDS = 10 * 60
    # Дольше жизни значения: пока версия на месте, опоздавшая запись со старым номером не проходит.
    REVISION_TTL_SECONDS = 24 * 60 * 60

    # /close и чтение результата используют разные экземпляры кэша одного API.
    # Храним только неудачные удаления до повтора или истечения TTL значения.
    _pending_deletes: dict[str, float] = {}

    def __init__(self, client=None) -> None:
        self._client = client

    def _redis(self):
        if self._client is not None:
            return self._client
        return get_redis()

    async def get(self, key: str) -> str | None:
        if key in self._pending_deletes:
            await self.delete(key)
            if key in self._pending_deletes:
                raise CacheUnavailable
            return None
        try:
            return await self._redis().get(key)
        except (RedisError, OSError, ConnectionError) as exc:
            logger.warning("Redis недоступен при чтении %s: %r", key, exc)
            CACHE_REQUESTS.labels("error").inc()
            raise CacheUnavailable from exc

    async def set(self, key: str, value: str, ttl: int = TTL_SECONDS) -> None:
        try:
            await self._redis().set(key, value, ex=ttl)
        except (RedisError, OSError, ConnectionError) as exc:
            logger.warning("Redis недоступен при записи %s: %r", key, exc)
            CACHE_REQUESTS.labels("error").inc()

    async def revision(self, key: str) -> str | None:
        """Номер версии до чтения базы. None — Redis недоступен, кэш не заполняем."""
        if key in self._pending_deletes:
            return None
        try:
            value = await self._redis().get(_revision_key(key))
        except (RedisError, OSError, ConnectionError) as exc:
            logger.warning("Redis недоступен при чтении версии %s: %r", key, exc)
            CACHE_REQUESTS.labels("error").inc()
            return None
        return "0" if value is None else str(value)

    async def set_if_current(self, key: str, value: str, revision: str, ttl: int = TTL_SECONDS) -> bool:
        """Пишет значение, только если с момента `revision` ключ не инвалидировали."""
        if key in self._pending_deletes:
            return False
        try:
            wrote = await self._redis().eval(
                _SET_IF_CURRENT,
                2,
                _revision_key(key),
                key,
                revision,
                value,
                str(ttl),
            )
        except (RedisError, OSError, ConnectionError) as exc:
            logger.warning("Redis недоступен при записи %s: %r", key, exc)
            CACHE_REQUESTS.labels("error").inc()
            return False
        return bool(wrote)

    async def delete(self, key: str) -> None:
        pending = self._pending_deletes
        now = monotonic()
        # Словарь упорядочен по времени первого сбоя. Повторы не продлевают TTL.
        while pending:
            oldest = next(iter(pending))
            if pending[oldest] > now:
                break
            del pending[oldest]
        try:
            await self._redis().eval(
                _INVALIDATE,
                2,
                _revision_key(key),
                key,
                str(self.REVISION_TTL_SECONDS),
            )
        except (RedisError, OSError, ConnectionError) as exc:
            pending.setdefault(key, now + self.TTL_SECONDS)
            logger.warning("Redis недоступен при удалении %s: %r", key, exc)
            CACHE_REQUESTS.labels("error").inc()
        else:
            pending.pop(key, None)


def _revision_key(key: str) -> str:
    return f"{key}:rev"


# Версия и значение меняются одной командой, иначе между ними пролезает старая запись.
_INVALIDATE = """
redis.call('INCR', KEYS[1])
redis.call('EXPIRE', KEYS[1], ARGV[1])
redis.call('DEL', KEYS[2])
return 1
"""

_SET_IF_CURRENT = """
local rev = redis.call('GET', KEYS[1])
if rev == false then rev = '0' end
if rev == ARGV[1] then
    redis.call('SET', KEYS[2], ARGV[2], 'EX', ARGV[3])
    return 1
end
return 0
"""


def prediction_key(task_id: int) -> str:
    return f"prediction:{task_id}"


def simple_predict_key(item_id: int) -> str:
    return f"simple_predict:{item_id}"
