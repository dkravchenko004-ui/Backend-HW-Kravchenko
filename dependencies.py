from functools import lru_cache

from repositories.moderation import ModerationRepository
from services.moderation import ModerationService


@lru_cache
def get_moderation_service() -> ModerationService:
    return ModerationService(ModerationRepository())
