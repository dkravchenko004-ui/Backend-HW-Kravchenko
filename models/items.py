from dataclasses import dataclass


@dataclass(frozen=True)
class ItemModel:
    id: int
    seller_id: int
    name: str
    description: str
    category: int
    images_qty: int
    is_closed: bool = False
