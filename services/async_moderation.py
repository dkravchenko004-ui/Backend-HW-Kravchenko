import settings
from clients.postgres import get_pg_connection
from models.moderation_results import ModerationResultModel
from repositories.items import ItemRepository
from repositories.moderation import RepositoryError
from repositories.moderation_results import DB_ERRORS, ModerationResultRepository
from repositories.outbox import OutboxRepository
from observability.trace import get_trace_id
from services.moderation import ItemClosedError, ItemNotFoundError, ModerationServiceError


class TaskNotFoundError(Exception):
    """Задача модерации не найдена."""


class AsyncModerationService:
    """Создание задач асинхронной модерации и чтение их результатов.

    Сервис не ходит в Kafka и не ждёт предсказания: он только пишет задачу
    и событие в outbox в одной транзакции. Дальше работают relay и воркер.
    """

    def __init__(
        self,
        items: ItemRepository | None = None,
        results: ModerationResultRepository | None = None,
        outbox: OutboxRepository | None = None,
    ) -> None:
        self._items = items or ItemRepository()
        self._results = results or ModerationResultRepository()
        self._outbox = outbox or OutboxRepository()

    async def create_task(self, item_id: int) -> ModerationResultModel:
        try:
            async with get_pg_connection() as connection:
                async with connection.transaction():
                    # Блокировка до конца транзакции: закрытие не вклинится
                    # между проверкой is_closed и вставкой задачи.
                    item = await self._items.get_for_prediction(
                        item_id, connection=connection, for_update=True
                    )
                    if item is None:
                        raise ItemNotFoundError(f"Item {item_id} not found")
                    if item["is_closed"]:
                        raise ItemClosedError(f"Item {item_id} is closed")

                    task = await self._results.create_pending(connection, item_id)
                    await self._outbox.insert(
                        connection,
                        topic=settings.MODERATION_TOPIC,
                        # Ключ item_id: все задачи одного объявления попадут в одну партицию.
                        key=str(item_id),
                        payload={
                            "task_id": task.id,
                            "item_id": item_id,
                            "created_at": task.created_at.isoformat(),
                        },
                        trace_id=get_trace_id() or None,
                    )
        except (RepositoryError, *DB_ERRORS) as exc:
            raise ModerationServiceError("Failed to create moderation task") from exc
        return task

    async def get_result(self, task_id: int) -> ModerationResultModel:
        try:
            task = await self._results.get(task_id)
        except RepositoryError as exc:
            raise ModerationServiceError("Failed to load moderation result") from exc
        if task is None:
            raise TaskNotFoundError(f"Task {task_id} not found")
        return task
