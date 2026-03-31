import time

from src.cache import MiniCache


def test_cache_hits_misses_and_eviction():
    cache = MiniCache(capacity=2)
    assert cache.get("missing") is None
    assert cache.stats()["misses"] == 1

    cache.set("a", 1)
    cache.set("b", 2)
    assert cache.get("a") == 1
    assert cache.stats()["hits"] == 1

    cache.set("c", 3)  # evicts least recently used key (b)
    assert cache.get("b") is None


def test_cache_ttl_expiration():
    cache = MiniCache(capacity=2)
    cache.set("temp", "value", ttl=0.05)
    time.sleep(0.06)
    assert cache.get("temp") is None
    cache.cleanup()
    assert len(cache) == 0
