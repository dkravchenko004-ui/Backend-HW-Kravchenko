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
