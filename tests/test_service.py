import pytest

from repositories.moderation import ModerationRepository, RepositoryError
from schemas.predict import PredictRequest
from services.moderation import ModerationService, ModerationServiceError


def _listing(**overrides) -> PredictRequest:
    data = {
        "seller_id": 1,
        "is_verified_seller": False,
        "item_id": 10,
        "name": "Телефон",
        "description": "Рабочий",
        "category": 2,
        "images_qty": 0,
    }
    data.update(overrides)
    return PredictRequest(**data)


@pytest.mark.parametrize(
    ("is_verified_seller", "images_qty", "expected"),
    [
        (True, 0, False),
        (True, 3, False),
        (False, 1, False),
        (False, 4, False),
        (False, 0, True),
    ],
)
def test_naive_moderation_rule(is_verified_seller, images_qty, expected):
    repository = ModerationRepository()
    service = ModerationService(repository)

    result = service.predict(
        _listing(is_verified_seller=is_verified_seller, images_qty=images_qty)
    )

    assert result is expected
    stored = repository.get_decision(10)
    assert stored is not None
    assert stored.has_violation is expected
    assert stored.seller_id == 1


def test_service_raises_when_repository_fails():
    class FailingRepository(ModerationRepository):
        def save_decision(self, item_id: int, seller_id: int, has_violation: bool) -> None:
            raise RepositoryError("storage unavailable")

    service = ModerationService(FailingRepository())

    with pytest.raises(ModerationServiceError):
        service.predict(_listing())
