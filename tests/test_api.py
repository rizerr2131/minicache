from fastapi.testclient import TestClient

from src.api import app


client = TestClient(app)


def test_set_and_get_entry():
    response = client.post("/cache", json={"key": "foo", "value": "bar", "ttl": 1})
    assert response.status_code == 200

    response = client.get("/cache/foo")
    assert response.status_code == 200
    assert response.json()["value"] == "bar"


def test_stats_endpoint():
    response = client.get("/stats")
    assert response.status_code == 200
    assert "hits" in response.json()
