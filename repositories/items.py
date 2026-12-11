import asyncpg

from clients.postgres import get_pg_connection
from models.items import ItemModel
from repositories.moderation import RepositoryError


class SellerNotFoundError(RepositoryError):
    """Продавец, указанный в объявлении, не существует."""


class ItemRepository:
    """Хранилище объявлений в PostgreSQL."""

    async def create(
        self,
        seller_id: int,
        name: str,
        description: str,
        category: int,
        images_qty: int,
    ) -> ItemModel:
        query = """
            INSERT INTO items (seller_id, name, description, category, images_qty)
            VALUES ($1::INTEGER, $2::TEXT, $3::TEXT, $4::INTEGER, $5::INTEGER)
            RETURNING *
        """
        try:
            async with get_pg_connection() as connection:
                row = await connection.fetchrow(
                    query, seller_id, name, description, category, images_qty
                )
        except asyncpg.ForeignKeyViolationError as exc:
            raise SellerNotFoundError(f"Seller {seller_id} not found") from exc
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError) as exc:
            raise RepositoryError("Failed to create item") from exc
        return ItemModel(**dict(row))

    async def get_for_prediction(
        self, item_id: int, connection: asyncpg.Connection | None = None
    ) -> dict | None:
        """Объявление вместе с продавцом. Можно передать соединение, чтобы
        выполнить запрос внутри уже открытой транзакции."""
        query = """
            SELECT
                u.id AS seller_id,
                u.is_verified AS is_verified_seller,
                i.id AS item_id,
                i.name,
                i.description,
                i.category,
                i.images_qty
            FROM items AS i
            JOIN users AS u ON u.id = i.seller_id
            WHERE i.id = $1::INTEGER
        """
        try:
            if connection is not None:
                row = await connection.fetchrow(query, item_id)
            else:
                async with get_pg_connection() as own_connection:
                    row = await own_connection.fetchrow(query, item_id)
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError) as exc:
            raise RepositoryError("Failed to get item for prediction") from exc
        return dict(row) if row else None
