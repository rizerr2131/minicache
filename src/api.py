from __future__ import annotations

import asyncio
from contextlib import suppress
from typing import Any, Optional

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from .cache import MiniCache
from .cleaner import start_periodic_cleanup

DEFAULT_CAPACITY = 50_000
DEFAULT_TTL_SECONDS = 300.0
DEFAULT_SHARDS = 16
DEFAULT_MAX_MEMORY_BYTES = 64 * 1024 * 1024
DEFAULT_HOT_TIER_RATIO = 0.25
DEFAULT_CLEANUP_INTERVAL_SECONDS = 1.0

app = FastAPI(title="MiniCache")
cache = MiniCache(
    capacity=DEFAULT_CAPACITY,
    default_ttl=DEFAULT_TTL_SECONDS,
    shards=DEFAULT_SHARDS,
    max_memory_bytes=DEFAULT_MAX_MEMORY_BYTES,
    hot_tier_ratio=DEFAULT_HOT_TIER_RATIO,
)
_cleanup_task: Optional[asyncio.Task] = None


class SetRequest(BaseModel):
    key: str
    value: Any
    ttl: Optional[float] = None
    if_not_exists: bool = False
    if_exists: bool = False
    keep_ttl: bool = False


class ExpireRequest(BaseModel):
    ttl: float


class BulkSetRequest(BaseModel):
    items: list[dict[str, Any]]


class MultiGetRequest(BaseModel):
    keys: list[str]


@app.on_event("startup")
async def _startup() -> None:
    global _cleanup_task
    _cleanup_task = start_periodic_cleanup(cache, interval=DEFAULT_CLEANUP_INTERVAL_SECONDS)


@app.on_event("shutdown")
async def _shutdown() -> None:
    if _cleanup_task:
        _cleanup_task.cancel()
        with suppress(asyncio.CancelledError):
            await _cleanup_task


@app.get("/health")
def health() -> dict[str, Any]:
    stats = cache.stats()
    return {
        "status": "ok",
        "keys": stats["keys"],
        "hot_keys": stats["hot_keys"],
        "warm_keys": stats["warm_keys"],
        "used_memory_bytes": stats["used_memory_bytes"],
    }


@app.get("/info")
def info() -> dict[str, Any]:
    return cache.info()


@app.get("/stats")
def stats() -> dict[str, int]:
    return cache.stats()


@app.post("/cache/bulk")
def bulk_set(payload: BulkSetRequest) -> dict[str, Any]:
    results = cache.set_many(payload.items)
    for result in results:
        if result["reason"] == "item_too_large":
            raise HTTPException(
                status_code=413,
                detail=f"key '{result['key']}' exceeds shard memory budget",
            )

    stored = sum(1 for result in results if result["stored"])
    return {"stored": stored, "attempted": len(payload.items), "results": results}


@app.post("/cache/mget")
def multi_get(payload: MultiGetRequest) -> dict[str, Any]:
    values = cache.mget(payload.keys)
    return {
        "values": values,
        "found": len(values),
        "requested": len(payload.keys),
    }


@app.get("/cache/{key}/ttl")
def get_ttl(key: str) -> dict[str, int]:
    return {"key": key, "ttl_seconds": cache.ttl(key)}


@app.get("/cache/{key}/exists")
def key_exists(key: str) -> dict[str, Any]:
    return {"key": key, "exists": cache.exists(key)}


@app.post("/cache/{key}/expire")
def expire_key(key: str, payload: ExpireRequest) -> dict[str, Any]:
    try:
        updated = cache.expire(key, payload.ttl)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"key": key, "updated": updated, "ttl_seconds": cache.ttl(key)}


@app.get("/cache/{key}")
def get_value(key: str) -> dict[str, Any]:
    result = cache.read(key)
    if not result.found:
        raise HTTPException(status_code=404, detail="key not found")
    return {
        "key": key,
        "value": result.value,
        "ttl_seconds": result.ttl_seconds,
        "tier": result.tier,
    }


@app.delete("/cache/{key}")
def delete_value(key: str) -> dict[str, Any]:
    return {"key": key, "deleted": cache.delete(key)}


@app.post("/cache")
def set_value(payload: SetRequest) -> dict[str, Any]:
    try:
        result = cache.set_command(
            payload.key,
            payload.value,
            ttl=payload.ttl,
            if_not_exists=payload.if_not_exists,
            if_exists=payload.if_exists,
            keep_ttl=payload.keep_ttl,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    if result.reason == "item_too_large":
        raise HTTPException(status_code=413, detail="item exceeds shard memory budget")

    return {
        "status": "stored" if result.stored else result.reason,
        "stored": result.stored,
        "reason": result.reason,
        "replaced": result.replaced,
        "ttl_seconds": result.ttl_seconds,
        "tier": result.tier,
    }
