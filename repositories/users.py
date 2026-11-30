import asyncpg

from clients.postgres import get_pg_connection
from models.users import UserModel
from repositories.moderation import RepositoryError


class UserRepository:
    """Хранилище продавцов в PostgreSQL."""

    async def create(
        self,
        first_name: str,
        last_name: str,
        is_verified: bool = False,
        violations_qty: int = 0,
    ) -> UserModel:
        query = """
            INSERT INTO users (first_name, last_name, is_verified, violations_qty)
            VALUES ($1::TEXT, $2::TEXT, $3::BOOLEAN, $4::INTEGER)
            RETURNING *
        """
        try:
            async with get_pg_connection() as connection:
                row = await connection.fetchrow(
                    query, first_name, last_name, is_verified, violations_qty
                )
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError) as exc:
            raise RepositoryError("Failed to create user") from exc
        return UserModel(**dict(row))

    async def get(self, user_id: int) -> UserModel | None:
        query = "SELECT * FROM users WHERE id = $1::INTEGER"
        try:
            async with get_pg_connection() as connection:
                row = await connection.fetchrow(query, user_id)
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError) as exc:
            raise RepositoryError("Failed to get user") from exc
        return UserModel(**dict(row)) if row else None

    async def delete(self, user_id: int) -> None:
        query = "DELETE FROM users WHERE id = $1::INTEGER"
        try:
            async with get_pg_connection() as connection:
                await connection.execute(query, user_id)
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError) as exc:
            raise RepositoryError("Failed to delete user") from exc
