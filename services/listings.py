from clients.postgres import get_pg_connection
from repositories.items import ItemRepository
from repositories.moderation import ModerationRepository
from repositories.moderation_results import ModerationResultRepository
from services.moderation import ItemNotFoundError


class ListingService:
    def __init__(
        self,
        items: ItemRepository | None = None,
        results: ModerationResultRepository | None = None,
        decisions: ModerationRepository | None = None,
    ) -> None:
        self._items = items or ItemRepository()
        self._results = results or ModerationResultRepository()
        self._decisions = decisions or ModerationRepository()

    async def close(self, item_id: int) -> None:
        async with get_pg_connection() as connection:
            async with connection.transaction():
                closed = await self._items.mark_closed(connection, item_id)
                if not closed:
                    raise ItemNotFoundError(f"Item {item_id} not found")
                task_ids = await self._results.delete_for_item(connection, item_id)
        await self._decisions.delete_decision(item_id)
        for task_id in task_ids:
            await self._results.forget(task_id)
