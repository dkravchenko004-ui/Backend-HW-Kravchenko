from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Path, Query

from dependencies import get_async_moderation_service, get_listing_service, get_moderation_service
from schemas.predict import (
    AsyncPredictRequest,
    AsyncPredictResponse,
    ModerationResultResponse,
    PredictRequest,
)
from services.async_moderation import AsyncModerationService, TaskNotFoundError
from services.listings import ListingService
from services.audit import write_prediction_audit
from services.moderation import (
    ItemClosedError,
    ItemNotFoundError,
    ModelBusyError,
    ModelError,
    ModelTimeoutError,
    ModerationService,
    ModerationServiceError,
    predict_sync,
)

router = APIRouter(tags=["predict"])


@router.post(
    "/predict",
    summary="Предсказать наличие нарушения в объявлении",
    response_description="true — в объявлении есть нарушение, false — нарушения нет",
)
async def predict(
    listing: PredictRequest,
    background_tasks: BackgroundTasks,
    service: ModerationService = Depends(get_moderation_service),
) -> bool:
    try:
        predicted = await predict_sync(listing)
        result = service.predict(listing, predicted)
    except ModelBusyError as exc:
        raise HTTPException(
            status_code=503,
            detail="Model is busy. Retry later or use /async_predict.",
            headers={"Retry-After": "1"},
        ) from exc
    except ModelTimeoutError as exc:
        raise HTTPException(
            status_code=503,
            detail="Model timed out. Use /async_predict to get the result later.",
        ) from exc
    except ModelError as exc:
        raise HTTPException(status_code=500, detail="Model failed") from exc
    except ModerationServiceError as exc:
        raise HTTPException(status_code=500, detail="Internal moderation error") from exc
    background_tasks.add_task(write_prediction_audit, listing.item_id, result, "/predict")
    return result


@router.post(
    "/simple_predict",
    summary="Предсказать нарушение по id объявления из БД",
    response_description="true — в объявлении есть нарушение, false — нарушения нет",
)
async def simple_predict(
    item_id: Annotated[int, Query(gt=0, description="Идентификатор объявления")],
    background_tasks: BackgroundTasks,
    service: ModerationService = Depends(get_moderation_service),
) -> bool:
    try:
        result = await service.simple_predict(item_id)
    except ItemClosedError as exc:
        raise HTTPException(status_code=409, detail="Item is closed") from exc
    except ItemNotFoundError as exc:
        raise HTTPException(status_code=404, detail="Item not found") from exc
    except ModelBusyError as exc:
        raise HTTPException(
            status_code=503,
            detail="Model is busy. Retry later or use /async_predict.",
            headers={"Retry-After": "1"},
        ) from exc
    except ModelTimeoutError as exc:
        raise HTTPException(
            status_code=503,
            detail="Model timed out. Use /async_predict to get the result later.",
        ) from exc
    except ModelError as exc:
        raise HTTPException(status_code=500, detail="Model failed") from exc
    except ModerationServiceError as exc:
        raise HTTPException(status_code=500, detail="Internal moderation error") from exc
    background_tasks.add_task(write_prediction_audit, item_id, result, "/simple_predict")
    return result


@router.post(
    "/async_predict",
    summary="Поставить объявление в очередь на модерацию",
    response_description="Идентификатор созданной задачи",
)
async def async_predict(
    body: AsyncPredictRequest,
    service: AsyncModerationService = Depends(get_async_moderation_service),
) -> AsyncPredictResponse:
    try:
        task = await service.create_task(body.item_id)
    except ItemNotFoundError as exc:
        raise HTTPException(status_code=404, detail="Item not found") from exc
    except ItemClosedError as exc:
        raise HTTPException(status_code=409, detail="Item is closed") from exc
    except ModerationServiceError as exc:
        raise HTTPException(status_code=500, detail="Internal moderation error") from exc
    return AsyncPredictResponse(task_id=task.id, status=task.status)


@router.post(
    "/close",
    summary="Закрыть объявление и удалить результаты его предсказаний",
)
async def close_item(
    item_id: Annotated[int, Query(gt=0, description="Идентификатор объявления")],
    service: ListingService = Depends(get_listing_service),
) -> dict:
    try:
        await service.close(item_id)
    except ItemNotFoundError as exc:
        raise HTTPException(status_code=404, detail="Item not found") from exc
    return {"item_id": item_id, "is_closed": True}


@router.get(
    "/moderation_result/{task_id}",
    summary="Узнать результат асинхронной модерации",
)
async def moderation_result(
    task_id: Annotated[int, Path(gt=0, description="Идентификатор задачи")],
    service: AsyncModerationService = Depends(get_async_moderation_service),
) -> ModerationResultResponse:
    try:
        task = await service.get_result(task_id)
    except TaskNotFoundError as exc:
        raise HTTPException(status_code=404, detail="Task not found") from exc
    except ModerationServiceError as exc:
        raise HTTPException(status_code=500, detail="Internal moderation error") from exc
    return ModerationResultResponse(
        task_id=task.id,
        status=task.status,
        is_violation=task.is_violation,
        error_message=task.error_message,
    )
