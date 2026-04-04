from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Dict, Iterable, List, Optional, Tuple


class HTTPException(Exception):
    """Minimal HTTP exception mirroring FastAPI's interface."""

    def __init__(self, status_code: int, detail: Any = None) -> None:
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


RouteHandler = Callable[..., Any]


@dataclass
class _Route:
    path: str
    method: str
    handler: RouteHandler
    segments: List[str]


class FastAPI:
    """Lightweight FastAPI-compatible router for test environments."""

    def __init__(self, title: str = "") -> None:
        self.title = title
        self._routes: List[_Route] = []
        self._event_handlers: Dict[str, List[Callable[[], Any]]] = {
            "startup": [],
            "shutdown": [],
        }

    def get(self, path: str) -> Callable[[RouteHandler], RouteHandler]:
        return self._route_decorator(path, "GET")

    def post(self, path: str) -> Callable[[RouteHandler], RouteHandler]:
        return self._route_decorator(path, "POST")

    def delete(self, path: str) -> Callable[[RouteHandler], RouteHandler]:
        return self._route_decorator(path, "DELETE")

    def on_event(self, event: str) -> Callable[[Callable], Callable]:
        if event not in self._event_handlers:
            raise ValueError(f"Unsupported event type: {event}")

        def decorator(func: Callable) -> Callable:
            self._event_handlers[event].append(func)
            return func

        return decorator

    def add_api_route(self, path: str, endpoint: RouteHandler, methods: Iterable[str]) -> None:
        for method in methods:
            self._routes.append(
                _Route(
                    path=path,
                    method=method.upper(),
                    handler=endpoint,
                    segments=self._tokenize(path),
                )
            )

    def _route_decorator(self, path: str, method: str) -> Callable[[RouteHandler], RouteHandler]:
        def wrapper(func: RouteHandler) -> RouteHandler:
            self.add_api_route(path, func, [method])
            return func

        return wrapper

    def _tokenize(self, path: str) -> List[str]:
        return [segment for segment in path.strip("/").split("/") if segment]

    # Interfaces consumed by TestClient
    def _resolve(self, method: str, path: str) -> Tuple[Optional[RouteHandler], Dict[str, str]]:
        target_segments = self._tokenize(path)
        for route in self._routes:
            if route.method != method.upper():
                continue
            params: Dict[str, str] = {}
            if self._match(route.segments, target_segments, params):
                return route.handler, params
        return None, {}

    def _match(self, route_segments: List[str], target_segments: List[str], params: Dict[str, str]) -> bool:
        if route_segments != target_segments:
            if len(route_segments) != len(target_segments):
                return False
        for route_segment, target_segment in zip(route_segments, target_segments):
            if route_segment.startswith("{") and route_segment.endswith("}"):
                params[route_segment[1:-1]] = target_segment
                continue
            if route_segment != target_segment:
                return False
        return True

    def _lifespan_handlers(self, event: str) -> List[Callable]:
        return list(self._event_handlers.get(event, []))


__all__ = ["FastAPI", "HTTPException"]
