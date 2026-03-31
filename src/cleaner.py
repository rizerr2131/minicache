from __future__ import annotations

import asyncio
from typing import Optional

from .cache import MiniCache


async def cleanup_loop(cache: MiniCache, interval: float = 5.0) -> None:
    try:
        while True:
            cache.cleanup()
            await asyncio.sleep(interval)
    except asyncio.CancelledError:
        # Allow graceful shutdown when the hosting app stops
        raise


def start_periodic_cleanup(cache: MiniCache, interval: float = 5.0) -> asyncio.Task:
    loop = asyncio.get_running_loop()
    return loop.create_task(cleanup_loop(cache, interval))
