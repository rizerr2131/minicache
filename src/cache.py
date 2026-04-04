from __future__ import annotations

import hashlib
import heapq
import json
import math
import threading
import time
from collections import OrderedDict, defaultdict
from dataclasses import dataclass
from typing import Any, Dict, Iterable, Optional


@dataclass
class _CacheEntry:
    value: Any
    expires_at: Optional[float]
    size_bytes: int
    version: int

    def expired(self, now: float) -> bool:
        return self.expires_at is not None and now >= self.expires_at


@dataclass(frozen=True)
class CacheReadResult:
    found: bool
    value: Any = None
    ttl_seconds: Optional[int] = None
    tier: Optional[str] = None


@dataclass(frozen=True)
class SetResult:
    stored: bool
    reason: str
    replaced: bool
    ttl_seconds: Optional[int] = None
    tier: Optional[str] = None


class _CacheShard:
    """Single shard with independent locking, TTL cleanup, and hot/warm tiers."""

    def __init__(
        self,
        *,
        max_keys: int,
        default_ttl: Optional[float],
        max_memory_bytes: Optional[int],
        hot_target_keys: int,
        hot_target_memory_bytes: Optional[int],
    ) -> None:
        self.max_keys = max_keys
        self.default_ttl = default_ttl
        self.max_memory_bytes = max_memory_bytes
        self.hot_target_keys = min(max_keys, max(1, hot_target_keys))
        self.hot_target_memory_bytes = hot_target_memory_bytes

        self._lock = threading.RLock()
        self._hot_data: "OrderedDict[str, _CacheEntry]" = OrderedDict()
        self._warm_data: "OrderedDict[str, _CacheEntry]" = OrderedDict()
        self._expiry_heap: list[tuple[float, int, str]] = []
        self._version = 0

        self.hot_used_memory_bytes = 0
        self.warm_used_memory_bytes = 0

        self.hits = 0
        self.hot_hits = 0
        self.warm_hits = 0
        self.misses = 0
        self.sets = 0
        self.deletes = 0
        self.evictions = 0
        self.expired = 0
        self.rejected_writes = 0
        self.promotions = 0
        self.demotions = 0

    def read(self, key: str, *, touch_lru: bool, track_stats: bool) -> CacheReadResult:
        now = time.monotonic()
        with self._lock:
            result = self._read_locked(
                key,
                now=now,
                touch_lru=touch_lru,
                track_stats=track_stats,
                promote_on_read=touch_lru,
            )
            if result is None:
                return CacheReadResult(found=False)
            return result

    def read_many(
        self,
        keys: Iterable[str],
        *,
        touch_lru: bool,
        track_stats: bool,
    ) -> Dict[str, CacheReadResult]:
        now = time.monotonic()
        results: Dict[str, CacheReadResult] = {}
        with self._lock:
            for key in keys:
                result = self._read_locked(
                    key,
                    now=now,
                    touch_lru=touch_lru,
                    track_stats=track_stats,
                    promote_on_read=touch_lru,
                )
                if result is not None:
                    results[key] = result
        return results

    def set(
        self,
        key: str,
        value: Any,
        *,
        ttl: Optional[float],
        if_not_exists: bool,
        if_exists: bool,
        keep_ttl: bool,
    ) -> SetResult:
        return self.set_many(
            [
                {
                    "key": key,
                    "value": value,
                    "ttl": ttl,
                    "if_not_exists": if_not_exists,
                    "if_exists": if_exists,
                    "keep_ttl": keep_ttl,
                }
            ]
        )[key]

    def set_many(self, items: Iterable[dict[str, Any]]) -> Dict[str, SetResult]:
        now = time.monotonic()
        results: Dict[str, SetResult] = {}
        with self._lock:
            for item in items:
                key = item["key"]
                ttl = item.get("ttl")
                if ttl is not None and ttl <= 0:
                    raise ValueError("ttl must be positive")

                existing, _ = self._find_entry_locked(key)
                if existing is not None and existing.expired(now):
                    self._delete_locked(key, reason="expire")
                    existing = None
                if_not_exists = bool(item.get("if_not_exists", False))
                if_exists = bool(item.get("if_exists", False))
                keep_ttl = bool(item.get("keep_ttl", False))

                if if_not_exists and existing is not None:
                    self.rejected_writes += 1
                    results[key] = SetResult(
                        stored=False,
                        reason="condition_not_met",
                        replaced=False,
                        ttl_seconds=_ttl_seconds(existing.expires_at, now),
                        tier=self._tier_for_key(key),
                    )
                    continue
                if if_exists and existing is None:
                    self.rejected_writes += 1
                    results[key] = SetResult(
                        stored=False,
                        reason="condition_not_met",
                        replaced=False,
                    )
                    continue

                size_bytes = _estimate_item_size(key, item.get("value"))
                if self.max_memory_bytes is not None and size_bytes > self.max_memory_bytes:
                    self.rejected_writes += 1
                    results[key] = SetResult(
                        stored=False,
                        reason="item_too_large",
                        replaced=existing is not None,
                    )
                    continue

                expires_at = self._resolve_expiry(ttl, keep_ttl, existing, now)
                if existing is not None:
                    self._remove_key_locked(key)

                entry = _CacheEntry(
                    value=item.get("value"),
                    expires_at=expires_at,
                    size_bytes=size_bytes,
                    version=self._next_version_locked(),
                )

                preferred_tier = self._preferred_write_tier(size_bytes)
                self._insert_locked(key, entry, tier=preferred_tier)
                self.sets += 1
                self._rebalance_locked(now)

                final_tier = self._tier_for_key(key)
                results[key] = SetResult(
                    stored=final_tier is not None,
                    reason="stored",
                    replaced=existing is not None,
                    ttl_seconds=_ttl_seconds(expires_at, now),
                    tier=final_tier,
                )

        return results

    def delete(self, key: str) -> int:
        return self.delete_many([key])

    def delete_many(self, keys: Iterable[str]) -> int:
        now = time.monotonic()
        with self._lock:
            deleted = 0
            for key in keys:
                entry, _ = self._find_entry_locked(key)
                if entry is None:
                    continue
                if entry.expired(now):
                    self._delete_locked(key, reason="expire")
                    continue
                self._delete_locked(key, reason="delete")
                deleted += 1
            return deleted

    def expire(self, key: str, ttl: float) -> bool:
        if ttl <= 0:
            raise ValueError("ttl must be positive")

        now = time.monotonic()
        with self._lock:
            entry, _ = self._find_entry_locked(key)
            if entry is None:
                return False
            if entry.expired(now):
                self._delete_locked(key, reason="expire")
                return False

            entry.version = self._next_version_locked()
            entry.expires_at = now + ttl
            heapq.heappush(self._expiry_heap, (entry.expires_at, entry.version, key))
            return True

    def ttl(self, key: str) -> int:
        now = time.monotonic()
        with self._lock:
            entry, _ = self._find_entry_locked(key)
            if entry is None:
                return -2
            if entry.expired(now):
                self._delete_locked(key, reason="expire")
                return -2
            if entry.expires_at is None:
                return -1
            return _ttl_seconds(entry.expires_at, now) or 0

    def cleanup(self, max_items: Optional[int] = None) -> int:
        now = time.monotonic()
        with self._lock:
            return self._expire_due_locked(now=now, max_items=max_items)

    def clear(self, *, reset_stats: bool) -> None:
        with self._lock:
            self._hot_data.clear()
            self._warm_data.clear()
            self._expiry_heap.clear()
            self._version = 0
            self.hot_used_memory_bytes = 0
            self.warm_used_memory_bytes = 0
            if reset_stats:
                self.hits = 0
                self.hot_hits = 0
                self.warm_hits = 0
                self.misses = 0
                self.sets = 0
                self.deletes = 0
                self.evictions = 0
                self.expired = 0
                self.rejected_writes = 0
                self.promotions = 0
                self.demotions = 0

    def snapshot(self) -> Dict[str, int]:
        with self._lock:
            hot_expiring = sum(
                1 for entry in self._hot_data.values() if entry.expires_at is not None
            )
            warm_expiring = sum(
                1 for entry in self._warm_data.values() if entry.expires_at is not None
            )
            return {
                "keys": len(self._hot_data) + len(self._warm_data),
                "hot_keys": len(self._hot_data),
                "warm_keys": len(self._warm_data),
                "expiring_keys": hot_expiring + warm_expiring,
                "used_memory_bytes": self.hot_used_memory_bytes + self.warm_used_memory_bytes,
                "hot_used_memory_bytes": self.hot_used_memory_bytes,
                "warm_used_memory_bytes": self.warm_used_memory_bytes,
                "hits": self.hits,
                "hot_hits": self.hot_hits,
                "warm_hits": self.warm_hits,
                "misses": self.misses,
                "sets": self.sets,
                "deletes": self.deletes,
                "evictions": self.evictions,
                "expired": self.expired,
                "rejected_writes": self.rejected_writes,
                "promotions": self.promotions,
                "demotions": self.demotions,
                "hot_target_keys": self.hot_target_keys,
                "hot_target_memory_bytes": self.hot_target_memory_bytes or 0,
            }

    def _read_locked(
        self,
        key: str,
        *,
        now: float,
        touch_lru: bool,
        track_stats: bool,
        promote_on_read: bool,
    ) -> Optional[CacheReadResult]:
        entry, tier = self._find_entry_locked(key)
        if entry is None:
            if track_stats:
                self.misses += 1
            return None

        if entry.expired(now):
            self._delete_locked(key, reason="expire")
            if track_stats:
                self.misses += 1
            return None

        if track_stats:
            self.hits += 1
            if tier == "hot":
                self.hot_hits += 1
            else:
                self.warm_hits += 1

        if tier == "hot":
            if touch_lru:
                self._hot_data.move_to_end(key)
            final_tier = "hot"
        else:
            if touch_lru:
                self._warm_data.move_to_end(key)
            final_tier = self._promote_locked(key, now=now) if promote_on_read else "warm"

        return CacheReadResult(
            found=True,
            value=entry.value,
            ttl_seconds=_ttl_seconds(entry.expires_at, now),
            tier=final_tier,
        )

    def _resolve_expiry(
        self,
        ttl: Optional[float],
        keep_ttl: bool,
        existing: Optional[_CacheEntry],
        now: float,
    ) -> Optional[float]:
        if ttl is not None:
            return now + ttl
        if keep_ttl and existing is not None:
            return existing.expires_at
        if self.default_ttl is None:
            return None
        return now + self.default_ttl

    def _next_version_locked(self) -> int:
        self._version += 1
        return self._version

    def _expire_due_locked(self, *, now: float, max_items: Optional[int]) -> int:
        expired_count = 0
        while self._expiry_heap:
            if max_items is not None and expired_count >= max_items:
                break

            expires_at, version, key = self._expiry_heap[0]
            if expires_at > now:
                break

            heapq.heappop(self._expiry_heap)
            entry, _ = self._find_entry_locked(key)
            if entry is None:
                continue
            if entry.version != version or entry.expires_at != expires_at:
                continue

            self._delete_locked(key, reason="expire")
            expired_count += 1

        return expired_count

    def _rebalance_locked(self, now: float) -> None:
        self._expire_due_locked(now=now, max_items=None)

        while self._hot_over_target():
            key, _ = next(iter(self._hot_data.items()))
            self._demote_locked(key)

        while self._total_over_limit():
            if self._warm_data:
                key = next(iter(self._warm_data))
            else:
                key = next(iter(self._hot_data))
            self._delete_locked(key, reason="evict")

    def _hot_over_target(self) -> bool:
        if len(self._hot_data) > self.hot_target_keys:
            return True
        if (
            self.hot_target_memory_bytes is not None
            and self.hot_used_memory_bytes > self.hot_target_memory_bytes
        ):
            return True
        return False

    def _total_over_limit(self) -> bool:
        total_keys = len(self._hot_data) + len(self._warm_data)
        if total_keys > self.max_keys:
            return True
        if self.max_memory_bytes is not None:
            return self.used_memory_bytes > self.max_memory_bytes
        return False

    @property
    def used_memory_bytes(self) -> int:
        return self.hot_used_memory_bytes + self.warm_used_memory_bytes

    def _preferred_write_tier(self, size_bytes: int) -> str:
        if (
            self.hot_target_memory_bytes is not None
            and size_bytes > self.hot_target_memory_bytes
        ):
            return "warm"
        return "hot"

    def _promote_locked(self, key: str, *, now: float) -> str:
        entry = self._warm_data.pop(key, None)
        if entry is None:
            return "warm"

        self.warm_used_memory_bytes -= entry.size_bytes
        if (
            self.hot_target_memory_bytes is not None
            and entry.size_bytes > self.hot_target_memory_bytes
        ):
            self._warm_data[key] = entry
            self.warm_used_memory_bytes += entry.size_bytes
            self._warm_data.move_to_end(key)
            return "warm"

        self._hot_data[key] = entry
        self.hot_used_memory_bytes += entry.size_bytes
        self.promotions += 1
        self._rebalance_locked(now)
        return self._tier_for_key(key) or "warm"

    def _demote_locked(self, key: str) -> None:
        entry = self._hot_data.pop(key, None)
        if entry is None:
            return

        self.hot_used_memory_bytes -= entry.size_bytes
        self._warm_data[key] = entry
        self.warm_used_memory_bytes += entry.size_bytes
        self.demotions += 1

    def _delete_locked(self, key: str, *, reason: str) -> None:
        entry, _ = self._remove_key_locked(key)
        if entry is None:
            return

        if reason == "delete":
            self.deletes += 1
        elif reason == "evict":
            self.evictions += 1
        elif reason == "expire":
            self.expired += 1

    def _insert_locked(self, key: str, entry: _CacheEntry, *, tier: str) -> None:
        if tier == "warm":
            self._warm_data[key] = entry
            self.warm_used_memory_bytes += entry.size_bytes
        else:
            self._hot_data[key] = entry
            self.hot_used_memory_bytes += entry.size_bytes

        if entry.expires_at is not None:
            heapq.heappush(self._expiry_heap, (entry.expires_at, entry.version, key))

    def _remove_key_locked(self, key: str) -> tuple[Optional[_CacheEntry], Optional[str]]:
        entry = self._hot_data.pop(key, None)
        if entry is not None:
            self.hot_used_memory_bytes -= entry.size_bytes
            return entry, "hot"

        entry = self._warm_data.pop(key, None)
        if entry is not None:
            self.warm_used_memory_bytes -= entry.size_bytes
            return entry, "warm"
        return None, None

    def _find_entry_locked(self, key: str) -> tuple[Optional[_CacheEntry], Optional[str]]:
        entry = self._hot_data.get(key)
        if entry is not None:
            return entry, "hot"
        entry = self._warm_data.get(key)
        if entry is not None:
            return entry, "warm"
        return None, None

    def _tier_for_key(self, key: str) -> Optional[str]:
        if key in self._hot_data:
            return "hot"
        if key in self._warm_data:
            return "warm"
        return None


class MiniCache:
    """Thread-safe, sharded in-memory cache with tiered storage and batched operations."""

    def __init__(
        self,
        capacity: int = 128,
        default_ttl: Optional[float] = None,
        *,
        shards: int = 1,
        max_memory_bytes: Optional[int] = None,
        hot_tier_ratio: float = 0.25,
    ) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be a positive integer")
        if default_ttl is not None and default_ttl <= 0:
            raise ValueError("default_ttl must be positive")
        if shards <= 0:
            raise ValueError("shards must be a positive integer")
        if max_memory_bytes is not None and max_memory_bytes <= 0:
            raise ValueError("max_memory_bytes must be positive")
        if hot_tier_ratio <= 0 or hot_tier_ratio > 1:
            raise ValueError("hot_tier_ratio must be between 0 and 1")

        self.capacity = capacity
        self.default_ttl = default_ttl
        self.max_memory_bytes = max_memory_bytes
        self.hot_tier_ratio = hot_tier_ratio
        self.shard_count = self._resolve_shard_count(capacity, shards, max_memory_bytes)

        key_budgets = self._split_budget(capacity, self.shard_count)
        if max_memory_bytes is None:
            memory_budgets: list[Optional[int]] = [None] * self.shard_count
        else:
            memory_budgets = self._split_budget(max_memory_bytes, self.shard_count)

        self._shards = []
        for index in range(self.shard_count):
            shard_capacity = key_budgets[index]
            shard_memory = memory_budgets[index]
            hot_keys = self._hot_budget(shard_capacity, hot_tier_ratio)
            hot_memory = (
                None
                if shard_memory is None
                else self._hot_budget(shard_memory, hot_tier_ratio)
            )
            self._shards.append(
                _CacheShard(
                    max_keys=shard_capacity,
                    default_ttl=default_ttl,
                    max_memory_bytes=shard_memory,
                    hot_target_keys=hot_keys,
                    hot_target_memory_bytes=hot_memory,
                )
            )

    @property
    def hits(self) -> int:
        return self.stats()["hits"]

    @property
    def misses(self) -> int:
        return self.stats()["misses"]

    def set(
        self,
        key: str,
        value: Any,
        ttl: Optional[float] = None,
        *,
        if_not_exists: bool = False,
        if_exists: bool = False,
        keep_ttl: bool = False,
    ) -> bool:
        return self.set_command(
            key,
            value,
            ttl=ttl,
            if_not_exists=if_not_exists,
            if_exists=if_exists,
            keep_ttl=keep_ttl,
        ).stored

    def set_command(
        self,
        key: str,
        value: Any,
        ttl: Optional[float] = None,
        *,
        if_not_exists: bool = False,
        if_exists: bool = False,
        keep_ttl: bool = False,
    ) -> SetResult:
        shard = self._shard_for(key)
        return shard.set(
            key,
            value,
            ttl=ttl,
            if_not_exists=if_not_exists,
            if_exists=if_exists,
            keep_ttl=keep_ttl,
        )

    def set_many(self, items: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
        grouped: dict[int, list[dict[str, Any]]] = defaultdict(list)
        ordered_keys: list[str] = []
        for item in items:
            key = item["key"]
            grouped[self._shard_index(key)].append(item)
            ordered_keys.append(key)

        results_by_key: dict[str, SetResult] = {}
        for shard_index, shard_items in grouped.items():
            results_by_key.update(self._shards[shard_index].set_many(shard_items))

        results = []
        for key in ordered_keys:
            result = results_by_key[key]
            results.append(
                {
                    "key": key,
                    "stored": result.stored,
                    "reason": result.reason,
                    "replaced": result.replaced,
                    "ttl_seconds": result.ttl_seconds,
                    "tier": result.tier,
                }
            )
        return results

    def get(self, key: str) -> Any:
        result = self.read(key)
        if not result.found:
            return None
        return result.value

    def read(self, key: str) -> CacheReadResult:
        return self._shard_for(key).read(key, touch_lru=True, track_stats=True)

    def peek(self, key: str) -> CacheReadResult:
        return self._shard_for(key).read(key, touch_lru=False, track_stats=False)

    def mget(self, keys: Iterable[str]) -> Dict[str, Any]:
        grouped: dict[int, list[str]] = defaultdict(list)
        for key in keys:
            grouped[self._shard_index(key)].append(key)

        values: Dict[str, Any] = {}
        for shard_index, shard_keys in grouped.items():
            results = self._shards[shard_index].read_many(
                shard_keys,
                touch_lru=True,
                track_stats=True,
            )
            for key, result in results.items():
                values[key] = result.value
        return values

    def delete(self, *keys: str) -> int:
        grouped: dict[int, list[str]] = defaultdict(list)
        for key in keys:
            grouped[self._shard_index(key)].append(key)

        deleted = 0
        for shard_index, shard_keys in grouped.items():
            deleted += self._shards[shard_index].delete_many(shard_keys)
        return deleted

    def exists(self, key: str) -> bool:
        return self.peek(key).found

    def expire(self, key: str, ttl: float) -> bool:
        return self._shard_for(key).expire(key, ttl)

    def ttl(self, key: str) -> int:
        return self._shard_for(key).ttl(key)

    def cleanup(self, max_items_per_shard: Optional[int] = None) -> int:
        removed = 0
        for shard in self._shards:
            removed += shard.cleanup(max_items=max_items_per_shard)
        return removed

    def clear(self, *, reset_stats: bool = False) -> None:
        for shard in self._shards:
            shard.clear(reset_stats=reset_stats)

    def stats(self) -> Dict[str, int]:
        snapshots = [shard.snapshot() for shard in self._shards]
        return {
            "hits": sum(snapshot["hits"] for snapshot in snapshots),
            "hot_hits": sum(snapshot["hot_hits"] for snapshot in snapshots),
            "warm_hits": sum(snapshot["warm_hits"] for snapshot in snapshots),
            "misses": sum(snapshot["misses"] for snapshot in snapshots),
            "sets": sum(snapshot["sets"] for snapshot in snapshots),
            "deletes": sum(snapshot["deletes"] for snapshot in snapshots),
            "evictions": sum(snapshot["evictions"] for snapshot in snapshots),
            "expired": sum(snapshot["expired"] for snapshot in snapshots),
            "rejected_writes": sum(snapshot["rejected_writes"] for snapshot in snapshots),
            "promotions": sum(snapshot["promotions"] for snapshot in snapshots),
            "demotions": sum(snapshot["demotions"] for snapshot in snapshots),
            "keys": sum(snapshot["keys"] for snapshot in snapshots),
            "hot_keys": sum(snapshot["hot_keys"] for snapshot in snapshots),
            "warm_keys": sum(snapshot["warm_keys"] for snapshot in snapshots),
            "expiring_keys": sum(snapshot["expiring_keys"] for snapshot in snapshots),
            "capacity": self.capacity,
            "shards": self.shard_count,
            "used_memory_bytes": sum(snapshot["used_memory_bytes"] for snapshot in snapshots),
            "hot_used_memory_bytes": sum(
                snapshot["hot_used_memory_bytes"] for snapshot in snapshots
            ),
            "warm_used_memory_bytes": sum(
                snapshot["warm_used_memory_bytes"] for snapshot in snapshots
            ),
            "max_memory_bytes": self.max_memory_bytes or 0,
            "hot_target_keys": sum(snapshot["hot_target_keys"] for snapshot in snapshots),
            "hot_target_memory_bytes": sum(
                snapshot["hot_target_memory_bytes"] for snapshot in snapshots
            ),
        }

    def info(self) -> Dict[str, Any]:
        stats = self.stats()
        return {
            "config": {
                "capacity": self.capacity,
                "default_ttl": self.default_ttl,
                "shards": self.shard_count,
                "max_memory_bytes": self.max_memory_bytes,
                "eviction_policy": "segmented_lru",
                "hot_tier_ratio": self.hot_tier_ratio,
            },
            "stats": stats,
        }

    def __len__(self) -> int:
        return self.stats()["keys"]

    def _shard_for(self, key: str) -> _CacheShard:
        shard_index = self._shard_index(key)
        return self._shards[shard_index]

    def _shard_index(self, key: str) -> int:
        digest = hashlib.blake2b(key.encode("utf-8"), digest_size=8).digest()
        return int.from_bytes(digest, "big") % self.shard_count

    @staticmethod
    def _resolve_shard_count(
        capacity: int,
        shards: int,
        max_memory_bytes: Optional[int],
    ) -> int:
        shard_cap = capacity
        if max_memory_bytes is not None:
            shard_cap = min(shard_cap, max_memory_bytes)
        return max(1, min(shards, shard_cap))

    @staticmethod
    def _split_budget(total: int, parts: int) -> list[int]:
        base = total // parts
        remainder = total % parts
        return [base + (1 if index < remainder else 0) for index in range(parts)]

    @staticmethod
    def _hot_budget(total: int, ratio: float) -> int:
        if total <= 1:
            return total
        return max(1, min(total, math.ceil(total * ratio)))


def _estimate_item_size(key: str, value: Any) -> int:
    try:
        payload = json.dumps(value, separators=(",", ":"), sort_keys=True, default=repr)
    except TypeError:
        payload = repr(value)
    return len(key.encode("utf-8")) + len(payload.encode("utf-8"))


def _ttl_seconds(expires_at: Optional[float], now: float) -> Optional[int]:
    if expires_at is None:
        return None
    return max(0, math.ceil(expires_at - now))
