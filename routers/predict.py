from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query

from dependencies import get_moderation_service
from schemas.predict import PredictRequest
from services.moderation import ItemNotFoundError, ModerationService, ModerationServiceError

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


@router.post(
    "/simple_predict",
    summary="Предсказать нарушение по id объявления из БД",
    response_description="true — в объявлении есть нарушение, false — нарушения нет",
)
async def simple_predict(
    item_id: Annotated[int, Query(gt=0, description="Идентификатор объявления")],
    service: ModerationService = Depends(get_moderation_service),
) -> bool:
    try:
        return await service.simple_predict(item_id)
    except ItemNotFoundError as exc:
        raise HTTPException(status_code=404, detail="Item not found") from exc
    except ModerationServiceError as exc:
        raise HTTPException(status_code=500, detail="Internal moderation error") from exc
