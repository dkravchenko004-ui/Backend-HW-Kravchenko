import pytest

from models.items import ItemModel
from models.users import UserModel
from repositories.items import SellerNotFoundError

pytestmark = [pytest.mark.integration, pytest.mark.anyio]


async def test_create_user(create_user, user_repository):
    user = await create_user(first_name="Анна", last_name="Смирнова", is_verified=True, violations_qty=2)

    assert isinstance(user, UserModel)
    assert user.id > 0
    assert (user.first_name, user.last_name, user.is_verified, user.violations_qty) == (
        "Анна",
        "Смирнова",
        True,
        2,
    )
    assert await user_repository.get(user.id) == user


async def test_get_missing_user_returns_none(create_user, user_repository):
    user = await create_user()
    await user_repository.delete(user.id)

    assert await user_repository.get(user.id) is None


async def test_create_item(create_user, item_repository):
    seller = await create_user()

    item = await item_repository.create(
        seller_id=seller.id,
        name="Ноутбук",
        description="Б/у",
        category=7,
        images_qty=0,
    )

    assert isinstance(item, ItemModel)
    assert item.id > 0
    assert (item.seller_id, item.name, item.description, item.category, item.images_qty) == (
        seller.id,
        "Ноутбук",
        "Б/у",
        7,
        0,
    )


async def test_create_item_for_missing_seller_raises(create_user, user_repository, item_repository):
    seller = await create_user()
    await user_repository.delete(seller.id)

    with pytest.raises(SellerNotFoundError):
        await item_repository.create(
            seller_id=seller.id,
            name="Ноутбук",
            description="",
            category=7,
            images_qty=1,
        )


async def test_get_for_prediction_joins_seller(create_item, item_repository):
    item = await create_item(is_verified=True, images_qty=4)

    row = await item_repository.get_for_prediction(item.id)

    assert row == {
        "seller_id": item.seller_id,
        "is_verified_seller": True,
        "item_id": item.id,
        "name": item.name,
        "description": item.description,
        "category": item.category,
        "images_qty": 4,
        "is_closed": False,
    }


async def test_get_for_prediction_missing_item_returns_none(missing_item_id, item_repository):
    assert await item_repository.get_for_prediction(missing_item_id) is None


async def test_deleting_user_deletes_items(create_item, user_repository, item_repository):
    item = await create_item()

    await user_repository.delete(item.seller_id)

    assert await item_repository.get_for_prediction(item.id) is None
