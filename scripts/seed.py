"""Создаёт объявления для нагрузочного теста и пишет их id в load/item_ids.json.

Запуск из корня проекта: python scripts/seed.py
"""

import asyncio
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from clients.postgres import get_pg_connection
from repositories.items import ItemRepository
from repositories.users import UserRepository

COUNT = 1000
OUT = Path(__file__).resolve().parents[1] / "load" / "item_ids.json"


async def main() -> None:
    users = UserRepository()
    items = ItemRepository()
    seller = await users.create(
        first_name="Нагрузка",
        last_name="Тест",
        is_verified=True,
        violations_qty=0,
    )
    ids = []
    for index in range(COUNT):
        item = await items.create(
            seller_id=seller.id,
            name=f"Лот {index}",
            description="Для нагрузочного теста",
            category=1,
            images_qty=1,
        )
        ids.append(item.id)
    OUT.write_text(json.dumps(ids), encoding="utf-8")
    print(f"Записано {len(ids)} объявлений в {OUT}")
    async with get_pg_connection() as connection:
        await connection.fetchval("SELECT 1")


if __name__ == "__main__":
    asyncio.run(main())
