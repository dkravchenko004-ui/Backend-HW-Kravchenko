from redis.exceptions import RedisError

from clients.redis import get_redis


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

    def __init__(self, client=None) -> None:
        self._client = client

    def _redis(self):
        if self._client is not None:
            return self._client
        return get_redis()

    async def get(self, key: str) -> str | None:
        try:
            return await self._redis().get(key)
        except RedisError:
            return None

    async def set(self, key: str, value: str, ttl: int = TTL_SECONDS) -> None:
        try:
            await self._redis().set(key, value, ex=ttl)
        except RedisError:
            return None

    async def revision(self, key: str) -> str | None:
        """Номер версии до чтения базы. None — Redis недоступен, кэш не заполняем."""
        try:
            value = await self._redis().get(_revision_key(key))
        except RedisError:
            return None
        return "0" if value is None else str(value)

    async def set_if_current(self, key: str, value: str, revision: str, ttl: int = TTL_SECONDS) -> bool:
        """Пишет значение, только если с момента `revision` ключ не инвалидировали."""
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
        except RedisError:
            return False
        return bool(wrote)

    async def delete(self, key: str) -> None:
        # Сначала новая версия, затем удаление значения: запись со старой версией уже не попадёт в кэш.
        try:
            await self._redis().eval(
                _INVALIDATE,
                2,
                _revision_key(key),
                key,
                str(self.REVISION_TTL_SECONDS),
            )
        except RedisError:
            return None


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
