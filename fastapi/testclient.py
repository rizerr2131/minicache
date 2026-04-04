from __future__ import annotations

import asyncio
import inspect
import typing
from typing import Any, Dict, Optional

from . import FastAPI, HTTPException

try:
    from pydantic import BaseModel
except ImportError:  # pragma: no cover - fallback for safety
    BaseModel = object  # type: ignore


class Response:
    def __init__(self, status_code: int, data: Any = None) -> None:
        self.status_code = status_code
        self._data = data

    def json(self) -> Any:
        return self._data


class TestClient:
    """Extremely small subset of FastAPI's TestClient for unit tests."""

    def __init__(self, app: FastAPI) -> None:
        self.app = app

    def get(self, path: str) -> Response:
        return self._request("GET", path, None)

    def post(self, path: str, json: Optional[Dict[str, Any]] = None) -> Response:
        return self._request("POST", path, json)

    def delete(self, path: str, json: Optional[Dict[str, Any]] = None) -> Response:
        return self._request("DELETE", path, json)

    def _request(self, method: str, path: str, body: Optional[Dict[str, Any]]) -> Response:
        handler, params = self.app._resolve(method, path)
        if handler is None:
            return Response(status_code=404, data={"detail": "not found"})

        call_kwargs = dict(params)
        if body is not None:
            self._attach_body(handler, call_kwargs, body)
        try:
            result = self._invoke_handler(handler, call_kwargs)
        except HTTPException as exc:
            return Response(status_code=exc.status_code, data={"detail": exc.detail})

        return Response(status_code=200, data=result)

    def _invoke_handler(self, handler: Any, kwargs: Dict[str, Any]) -> Any:
        result = handler(**kwargs)
        if inspect.isawaitable(result):
            return asyncio.run(result)
        return result

    def _attach_body(self, handler: Any, kwargs: Dict[str, Any], body: Dict[str, Any]) -> None:
        sig = inspect.signature(handler)
        type_hints = typing.get_type_hints(handler)
        for name, param in sig.parameters.items():
            if name in kwargs:
                continue
            annotation = type_hints.get(name, param.annotation)
            if isinstance(annotation, type) and issubclass(annotation, BaseModel):  # type: ignore[arg-type]
                kwargs[name] = annotation(**body)
                return
            kwargs[name] = body
            return


__all__ = ["TestClient"]
