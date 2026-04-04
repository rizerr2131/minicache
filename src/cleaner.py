from __future__ import annotations

import asyncio

from .cache import MiniCache


async def cleanup_loop(
    cache: MiniCache,
    interval: float = 1.0,
    *,
    max_items_per_shard: int = 256,
) -> None:
    try:
        while True:
            cache.cleanup(max_items_per_shard=max_items_per_shard)
            await asyncio.sleep(interval)
    except asyncio.CancelledError:
        raise


def start_periodic_cleanup(
    cache: MiniCache,
    interval: float = 1.0,
    *,
    max_items_per_shard: int = 256,
) -> asyncio.Task:
    loop = asyncio.get_running_loop()
    return loop.create_task(
        cleanup_loop(cache, interval=interval, max_items_per_shard=max_items_per_shard)
    )
