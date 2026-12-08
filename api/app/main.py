"""Placeholder serving API. The serving owner replaces the ranking logic.

Reads the Redis keys defined in the shared contract:
  rec:session:{id}  ZSET  live recommendations written by Flink
  popular           ZSET  fallback written by the Spark batch job
"""
import os

import redis
from fastapi import FastAPI, HTTPException

r = redis.Redis(
    host=os.getenv("REDIS_HOST", "redis"),
    port=int(os.getenv("REDIS_PORT", "6379")),
    decode_responses=True,
)

app = FastAPI(title="recsys-api")


@app.get("/health")
def health():
    try:
        r.ping()
    except redis.RedisError as exc:
        raise HTTPException(status_code=503, detail=f"redis unavailable: {exc}")
    return {"status": "ok"}


@app.get("/recommend/{session_id}")
def recommend(session_id: str, k: int = 10):
    items = r.zrevrange(f"rec:session:{session_id}", 0, k - 1, withscores=True)
    source = "session"
    if not items:
        items = r.zrevrange("popular", 0, k - 1, withscores=True)
        source = "popular"
    return {
        "session_id": session_id,
        "source": source,
        "items": [{"product_id": pid, "score": score} for pid, score in items],
    }
