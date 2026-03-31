from __future__ import annotations

import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any, Dict, Optional


@dataclass
class _CacheEntry:
    value: Any
    expires_at: Optional[float]

    def expired(self) -> bool:
        return self.expires_at is not None and time.monotonic() >= self.expires_at


class MiniCache:
    """Least recently used cache with optional TTL."""

    def __init__(self, capacity: int = 128, default_ttl: Optional[float] = None) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be a positive integer")
        self.capacity = capacity
        self.default_ttl = default_ttl
        self._data: "OrderedDict[str, _CacheEntry]" = OrderedDict()
        self.hits = 0
        self.misses = 0

    def _now(self) -> float:
        return time.monotonic()

    def set(self, key: str, value: Any, ttl: Optional[float] = None) -> None:
        expires = self._compute_expiry(ttl)
        if key in self._data:
            self._data.pop(key)
        elif len(self._data) >= self.capacity:
            self._data.popitem(last=False)
        self._data[key] = _CacheEntry(value=value, expires_at=expires)

    def get(self, key: str) -> Any:
        entry = self._data.get(key)
        if entry is None:
            self.misses += 1
            return None
        if entry.expired():
            self._data.pop(key, None)
            self.misses += 1
            return None
        self._data.move_to_end(key)
        self.hits += 1
        return entry.value

    def cleanup(self) -> None:
        expired_keys = [k for k, v in self._data.items() if v.expired()]
        for key in expired_keys:
            self._data.pop(key, None)

    def stats(self) -> Dict[str, int]:
        return {"hits": self.hits, "misses": self.misses}

    def __len__(self) -> int:
        return len(self._data)

    def _compute_expiry(self, ttl: Optional[float]) -> Optional[float]:
        ttl_value = ttl if ttl is not None else self.default_ttl
        if ttl_value is None:
            return None
        return self._now() + ttl_value
