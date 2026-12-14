from functools import lru_cache

from repositories.moderation import ModerationRepository
from services.async_moderation import AsyncModerationService
from services.listings import ListingService
from services.moderation import ModerationService


@lru_cache
def get_moderation_service() -> ModerationService:
    return ModerationService(ModerationRepository())


@lru_cache
def get_async_moderation_service() -> AsyncModerationService:
    return AsyncModerationService()


@lru_cache
def get_listing_service() -> ListingService:
    return ListingService(decisions=get_moderation_service()._repository)
