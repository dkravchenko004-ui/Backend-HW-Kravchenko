from pydantic import BaseModel, ConfigDict, Field


class PredictRequest(BaseModel):
    """Входные данные объявления для проверки на нарушение."""

    model_config = ConfigDict(strict=True)

    seller_id: int = Field(gt=0, description="Идентификатор продавца")
    is_verified_seller: bool = Field(description="Подтверждён ли продавец")
    item_id: int = Field(gt=0, description="Идентификатор объявления")
    name: str = Field(min_length=1, description="Название объявления")
    description: str = Field(description="Описание объявления")
    category: int = Field(description="Категория объявления")
    images_qty: int = Field(ge=0, description="Количество изображений")


class AsyncPredictRequest(BaseModel):
    """Запрос на асинхронную модерацию объявления из БД."""

    model_config = ConfigDict(strict=True)

    item_id: int = Field(gt=0, description="Идентификатор объявления")


class AsyncPredictResponse(BaseModel):
    task_id: int = Field(description="Идентификатор задачи модерации")
    status: str = Field(description="Статус задачи: сразу после создания всегда pending")


class ModerationResultResponse(BaseModel):
    task_id: int = Field(description="Идентификатор задачи модерации")
    status: str = Field(description="pending, completed или failed")
    is_violation: bool | None = Field(description="Результат; null, пока задача не завершена")
    error_message: str | None = Field(description="Причина ошибки, если задача упала")
