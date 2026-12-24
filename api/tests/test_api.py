"""API tests with a fake in-memory Redis (no Docker needed).

Run from the repo root:  python -m pytest api/tests -q
Needs: pip install -r api/requirements.txt -r api/requirements-dev.txt
"""
import json
import os
import sys

import fakeredis
import jsonschema
import pytest
from fastapi.testclient import TestClient

ROOT = os.path.join(os.path.dirname(__file__), "..", "..")
sys.path.insert(0, os.path.join(ROOT, "api"))
from app.main import app, get_redis  # noqa: E402

with open(os.path.join(ROOT, "contracts", "api_response.schema.json"), encoding="utf-8") as f:
    VALIDATOR = jsonschema.Draft202012Validator(json.load(f))

SESSION = "e4186a81-a39a-4bea-9ab6-ca5476dd4cc6"
SNAPSHOT = {
    "session_id": SESSION,
    "items": [{"product_id": 100 + i, "score": 1.0 - i / 10} for i in range(10)],
    "model_version": "als_20261224_2105",
    "last_event_id": "tiny:56",
    "last_sent_at": 1796698637068,
    "written_at": 1796698637312,
}


@pytest.fixture
def fake():
    server = fakeredis.FakeServer()
    r = fakeredis.FakeRedis(server=server, decode_responses=True)
    r.set("rec:session:" + SESSION, json.dumps(SNAPSHOT))
    r.zadd("popular", {str(1000 + i): float(500 - i) for i in range(100)})
    r.set("model:version", "als_20261224_2105")
    app.dependency_overrides[get_redis] = lambda: r
    yield server
    app.dependency_overrides.clear()


@pytest.fixture
def client(fake):
    return TestClient(app, raise_server_exceptions=False)


def valid(body):
    errors = [e.message for e in VALIDATOR.iter_errors(body)]
    assert errors == [], errors
    return body


def test_found_session(client):
    resp = client.get("/recommendations/" + SESSION, params={"k": 3})
    assert resp.status_code == 200
    body = valid(resp.json())
    assert body["source"] == "session"
    assert body["k"] == 3
    assert [i["product_id"] for i in body["items"]] == [100, 101, 102]
    assert body["model_version"] == "als_20261224_2105"
    assert body["last_event_id"] == "tiny:56"
    assert body["written_at"] == 1796698637312
    assert body["delay_ms"] == 244          # written_at - last_sent_at


def test_k_above_snapshot_size_returns_at_most_ten(client):
    body = valid(client.get("/recommendations/" + SESSION, params={"k": 50}).json())
    assert body["k"] == 50 and len(body["items"]) == 10


def test_missing_session_falls_back_to_popular(client):
    resp = client.get("/recommendations/00000000-0000-0000-0000-000000000000")
    assert resp.status_code == 200
    body = valid(resp.json())
    assert body["source"] == "popular"
    assert body["k"] == 10 and len(body["items"]) == 10
    assert body["items"][0] == {"product_id": 1000, "score": 500.0}      # integer id, best first
    assert body["model_version"] is None and body["delay_ms"] is None


@pytest.mark.parametrize("k,status", [(1, 200), (100, 200), (0, 422), (101, 422), (-3, 422), ("abc", 422)])
def test_k_limits(client, k, status):
    resp = client.get("/recommendations/" + SESSION, params={"k": k})
    assert resp.status_code == status
    if status == 200:
        valid(resp.json())


@pytest.mark.parametrize("bad_id", ["a" * 65, "abc$def", "a b", "x:y"])
def test_malformed_session_id_is_422(client, bad_id):
    resp = client.get("/recommendations/" + bad_id)
    assert resp.status_code == 422
    assert "detail" in resp.json()


def test_health(client):
    resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok", "model_version": "als_20261224_2105"}


def test_redis_down_is_503(client, fake):
    fake.connected = False
    for path in ("/health", "/recommendations/" + SESSION):
        resp = client.get(path)
        assert resp.status_code == 503
        assert resp.json()["detail"].startswith("redis unavailable")


def test_corrupt_snapshot_is_clean_500(client):
    get_redis_fake = app.dependency_overrides[get_redis]()
    get_redis_fake.set("rec:session:broken", "{not json")
    resp = client.get("/recommendations/broken")
    assert resp.status_code == 500
    assert resp.json() == {"detail": "internal error"}      # no stack trace in the response
