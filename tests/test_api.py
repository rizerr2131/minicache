import time

from fastapi.testclient import TestClient

from src.api import app, cache


client = TestClient(app)


def _reset_cache() -> None:
    cache.clear(reset_stats=True)


def test_set_get_and_ttl_endpoints():
    _reset_cache()

    response = client.post("/cache", json={"key": "foo", "value": "bar", "ttl": 1})
    assert response.status_code == 200
    assert response.json()["stored"] is True
    assert response.json()["tier"] == "hot"

    response = client.get("/cache/foo")
    assert response.status_code == 200
    assert response.json()["value"] == "bar"
    assert response.json()["ttl_seconds"] >= 0
    assert response.json()["tier"] == "hot"

    response = client.get("/cache/foo/ttl")
    assert response.status_code == 200
    assert response.json()["ttl_seconds"] >= 0

    response = client.get("/cache/foo/exists")
    assert response.status_code == 200
    assert response.json()["exists"] is True


def test_conditional_write_and_delete_endpoints():
    _reset_cache()

    response = client.post("/cache", json={"key": "foo", "value": "bar"})
    assert response.status_code == 200

    response = client.post(
        "/cache",
        json={"key": "foo", "value": "baz", "if_not_exists": True},
    )
    assert response.status_code == 200
    assert response.json()["stored"] is False
    assert response.json()["reason"] == "condition_not_met"

    response = client.delete("/cache/foo")
    assert response.status_code == 200
    assert response.json()["deleted"] == 1

    response = client.get("/cache/foo")
    assert response.status_code == 404


def test_bulk_mget_stats_and_info_endpoints():
    _reset_cache()

    response = client.post(
        "/cache/bulk",
        json={
            "items": [
                {"key": "a", "value": 1},
                {"key": "b", "value": None, "ttl": 5},
            ]
        },
    )
    assert response.status_code == 200
    assert response.json()["stored"] == 2

    response = client.post("/cache/mget", json={"keys": ["a", "b", "c"]})
    assert response.status_code == 200
    assert response.json()["values"] == {"a": 1, "b": None}

    response = client.get("/stats")
    assert response.status_code == 200
    assert response.json()["sets"] == 2
    assert response.json()["keys"] == 2
    assert response.json()["hits"] == 2
    assert response.json()["misses"] == 1

    response = client.get("/info")
    assert response.status_code == 200
    assert response.json()["config"]["eviction_policy"] == "segmented_lru"
    assert response.json()["config"]["hot_tier_ratio"] == 0.25


def test_expire_endpoint_and_health():
    _reset_cache()

    response = client.post("/cache", json={"key": "session", "value": "abc"})
    assert response.status_code == 200

    response = client.post("/cache/session/expire", json={"ttl": 0.05})
    assert response.status_code == 200
    assert response.json()["updated"] is True

    health = client.get("/health")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"
    assert health.json()["hot_keys"] >= 0
    assert health.json()["warm_keys"] >= 0

    time.sleep(0.06)
    response = client.get("/cache/session")
    assert response.status_code == 404
