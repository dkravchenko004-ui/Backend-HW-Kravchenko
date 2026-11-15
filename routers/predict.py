from fastapi import APIRouter, Depends, HTTPException

from dependencies import get_moderation_service
from schemas.predict import PredictRequest
from services.moderation import ModerationService, ModerationServiceError

router = APIRouter(tags=["predict"])


@router.post(
    "/predict",
    summary="Предсказать наличие нарушения в объявлении",
    response_description="true — в объявлении есть нарушение, false — нарушения нет",
)
async def predict(
    listing: PredictRequest,
    service: ModerationService = Depends(get_moderation_service),
) -> bool:
    try:
        return service.predict(listing)
    except ModerationServiceError as exc:
        raise HTTPException(status_code=500, detail="Internal moderation error") from exc
