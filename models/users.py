from dataclasses import dataclass


@dataclass(frozen=True)
class UserModel:
    id: int
    first_name: str
    last_name: str
    is_verified: bool
    violations_qty: int
