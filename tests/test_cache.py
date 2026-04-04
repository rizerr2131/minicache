import threading
import time

from src.cache import MiniCache


def test_cache_hits_misses_eviction_and_stats():
    cache = MiniCache(capacity=2)

    assert cache.get("missing") is None
    assert cache.stats()["misses"] == 1

    assert cache.set("a", 1)
    assert cache.set("b", 2)
    assert cache.get("a") == 1
    assert cache.stats()["hits"] == 1

    cache.set("c", 3)
    assert cache.get("b") is None
    assert cache.stats()["evictions"] == 1
    assert cache.stats()["warm_hits"] == 1


def test_tier_promotion_and_demotion():
    cache = MiniCache(capacity=4, shards=1, hot_tier_ratio=0.25)

    cache.set("a", 1)
    cache.set("b", 2)
    cache.set("c", 3)

    stats = cache.stats()
    assert stats["hot_keys"] == 1
    assert stats["warm_keys"] == 2
    assert cache.peek("a").tier == "warm"

    result = cache.read("a")
    assert result.found is True
    assert result.tier == "hot"

    stats = cache.stats()
    assert stats["promotions"] == 1
    assert stats["demotions"] >= 2


def test_cache_ttl_expiration_and_cleanup():
    cache = MiniCache(capacity=2)

    cache.set("temp", "value", ttl=0.05)
    assert cache.ttl("temp") >= 0

    time.sleep(0.06)
    assert cache.get("temp") is None
    cache.cleanup()
    assert len(cache) == 0
    assert cache.stats()["expired"] == 1


def test_conditional_set_and_keep_ttl():
    cache = MiniCache(capacity=8)

    initial = cache.set_command("session", "v1", ttl=0.2)
    assert initial.stored is True

    skipped = cache.set_command("session", "v2", if_not_exists=True)
    assert skipped.stored is False
    assert cache.get("session") == "v1"

    time.sleep(0.1)
    replaced = cache.set_command("session", "v3", keep_ttl=True)
    assert replaced.stored is True
    assert cache.get("session") == "v3"

    time.sleep(0.12)
    assert cache.get("session") is None


def test_parallel_access_across_shards():
    cache = MiniCache(capacity=512, shards=8)
    errors: list[str] = []

    def worker(worker_id: int) -> None:
        for index in range(50):
            key = f"{worker_id}:{index}"
            if not cache.set(key, index):
                errors.append(f"write failed for {key}")
                continue
            result = cache.read(key)
            if not result.found or result.value != index:
                errors.append(f"read mismatch for {key}")

    threads = [threading.Thread(target=worker, args=(worker_id,)) for worker_id in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert errors == []
    assert len(cache) == 200
    assert cache.stats()["hits"] == 200


def test_memory_budget_rejects_oversized_items():
    cache = MiniCache(capacity=4, max_memory_bytes=12)

    result = cache.set_command("k", "value-too-large")
    assert result.stored is False
    assert result.reason == "item_too_large"
    assert cache.exists("k") is False


def test_mget_batches_reads_by_shard_and_updates_stats():
    cache = MiniCache(capacity=4, shards=1, hot_tier_ratio=0.25)

    cache.set("a", 1)
    cache.set("b", 2)
    cache.set("c", 3)

    values = cache.mget(["a", "c", "missing"])
    assert values == {"a": 1, "c": 3}

    stats = cache.stats()
    assert stats["hits"] == 2
    assert stats["misses"] == 1
    assert stats["promotions"] >= 1
