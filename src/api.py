from __future__ import annotations

import asyncio
from contextlib import suppress
from typing import Any, Optional

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from .cache import MiniCache
from .cleaner import start_periodic_cleanup

app = FastAPI(title="MiniCache")
cache = MiniCache(capacity=256, default_ttl=60)
_cleanup_task: Optional[asyncio.Task] = None


class SetRequest(BaseModel):
    key: str
    value: Any
    ttl: Optional[float] = None


@app.on_event("startup")
async def _startup() -> None:
    global _cleanup_task
    _cleanup_task = start_periodic_cleanup(cache)


@app.on_event("shutdown")
async def _shutdown() -> None:
    if _cleanup_task:
        _cleanup_task.cancel()
        with suppress(asyncio.CancelledError):
            await _cleanup_task


@app.get("/cache/{key}")
def get_value(key: str) -> dict[str, Any]:
    value = cache.get(key)
    if value is None:
        raise HTTPException(status_code=404, detail="key not found")
    return {"key": key, "value": value}


@app.post("/cache")
def set_value(payload: SetRequest) -> dict[str, str]:
    cache.set(payload.key, payload.value, payload.ttl)
    return {"status": "stored"}


@app.get("/stats")
def stats() -> dict[str, int]:
    return cache.stats()
