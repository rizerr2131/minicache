from __future__ import annotations

from typing import Any, Dict


class ValidationError(ValueError):
    pass


class BaseModel:
    """Very small subset of Pydantic's BaseModel."""

    def __init__(self, **data: Any) -> None:
        annotations: Dict[str, Any] = getattr(self, "__annotations__", {})
        for field in annotations:
            if field in data:
                value = data[field]
            elif hasattr(self.__class__, field):
                value = getattr(self.__class__, field)
            else:
                raise ValidationError(f"Missing field '{field}'")
            setattr(self, field, value)

        for key, value in data.items():
            if key not in annotations:
                setattr(self, key, value)

    def dict(self) -> Dict[str, Any]:
        annotations: Dict[str, Any] = getattr(self, "__annotations__", {})
        return {field: getattr(self, field) for field in annotations}

    # Compatibility alias with new Pydantic versions
    def model_dump(self) -> Dict[str, Any]:
        return self.dict()


__all__ = ["BaseModel", "ValidationError"]
