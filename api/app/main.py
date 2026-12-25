"""Serving API (owner: Member 4). Contract: docs/CONTRACT.md section 6, contracts/api_response.schema.json.

GET /health
    200 {"status": "ok", "model_version": "als_..." | null}   when Redis answers
    503 {"detail": "redis unavailable: ..."}                    when it does not
GET /recommendations/{session_id}?k=10
    rec:session:{session_id} exists  -> its first k items, "source": "session"
    otherwise (unknown or expired)   -> top k of `popular`, "source": "popular", snapshot fields null

Redis keys read (CONTRACT.md section 5):
    rec:session:{id}  JSON string written by Flink (Member 3)
    popular           sorted set, member = product_id, written by the batch loader (Member 2)
    model:version     string, written by the batch loader (only for /health)

Product details (CONTRACT.md 0.3): every item also carries name, brand, category and price, from
PRODUCT_META_PATH (a CSV export of gold/product_meta), loaded ONCE at startup into memory. REES46 has
no product name: `name` is a label built from brand, category and price by the data layer. A product
missing from the file (or a missing file) gets name "Product <id>" and null details.

Settings come from environment variables; the defaults equal the docker-compose values.
"""
import csv
import json
import logging
import os
import time
from contextlib import asynccontextmanager

import redis
from fastapi import Depends, FastAPI, Path, Query, Request
from fastapi.responses import JSONResponse

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_TIMEOUT_S = float(os.getenv("REDIS_TIMEOUT_S", "0.5"))      # per Redis call; fail fast, never hang
REDIS_MAX_CONNECTIONS = int(os.getenv("REDIS_MAX_CONNECTIONS", "50"))
PRODUCT_META_PATH = os.getenv("PRODUCT_META_PATH", "/app/product_meta/product_meta.csv")

POPULAR_KEY = "popular"
MODEL_VERSION_KEY = "model:version"
SESSION_ID_PATTERN = r"^[A-Za-z0-9_-]{1,64}$"   # REES46 user_session is a UUID; see docs/serving-questions.md
MAX_K = 100                                     # CONTRACT.md section 6

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("recsys-api")


def load_product_meta(path: str) -> dict:
    """product_id -> {name, brand, category, price} from the CSV export. Missing file -> {} (fallback labels)."""
    try:
        with open(path, newline="", encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
    except OSError as exc:
        log.warning("product metadata not loaded (%s): items get the label 'Product <id>'", exc)
        return {}
    products = {}
    for row in rows:
        try:
            products[int(row["product_id"])] = {
                "name": row["label"] or "Product %s" % row["product_id"],
                "brand": row["brand"] or None,
                "category": row["category_code"] or None,
                "price": float(row["price"]) if row["price"] else None,
            }
        except (KeyError, ValueError):
            continue                                   # skip a malformed row, never fail startup
    log.info("product metadata: %d products from %s", len(products), path)
    return products


def describe(product_id: int, score: float, products: dict) -> dict:
    """One response item: the contract fields plus the product details (or the fallback label)."""
    meta = products.get(product_id) or {"name": "Product %d" % product_id, "brand": None,
                                        "category": None, "price": None}
    return {"product_id": product_id, "score": score, **meta}


@asynccontextmanager
async def lifespan(app: FastAPI):
    # ONE connection pool for the whole process: requests borrow a connection and give it back,
    # instead of opening a new TCP connection to Redis on every request.
    pool = redis.ConnectionPool(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True,
                                socket_timeout=REDIS_TIMEOUT_S, socket_connect_timeout=REDIS_TIMEOUT_S,
                                max_connections=REDIS_MAX_CONNECTIONS)
    app.state.redis = redis.Redis(connection_pool=pool)
    log.info("redis pool for %s:%d (timeout %.1fs)", REDIS_HOST, REDIS_PORT, REDIS_TIMEOUT_S)
    app.state.products = load_product_meta(PRODUCT_META_PATH)     # once, kept in memory
    yield
    pool.disconnect()


app = FastAPI(title="recsys-api", lifespan=lifespan)
# No CORS middleware: the dashboard calls the API from its Python server, not from the browser.


def get_redis(request: Request) -> redis.Redis:
    """The shared client (tests replace this function with a fake Redis)."""
    return request.app.state.redis


def get_products(request: Request) -> dict:
    """The product metadata loaded at startup (tests replace this function)."""
    return getattr(request.app.state, "products", {})


@app.middleware("http")
async def log_requests(request: Request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    log.info("%s %s -> %d in %.1f ms", request.method, request.url.path, response.status_code,
             (time.perf_counter() - start) * 1000)
    return response


@app.exception_handler(redis.RedisError)
async def redis_down(request: Request, exc: redis.RedisError):
    log.warning("redis error on %s: %s", request.url.path, exc)
    return JSONResponse(status_code=503, content={"detail": "redis unavailable: %s" % exc})


@app.exception_handler(Exception)
async def unexpected(request: Request, exc: Exception):
    log.exception("unexpected error on %s", request.url.path)
    return JSONResponse(status_code=500, content={"detail": "internal error"})


@app.get("/health")
def health(r: redis.Redis = Depends(get_redis)):
    r.ping()                                    # a RedisError becomes 503 via redis_down()
    return {"status": "ok", "model_version": r.get(MODEL_VERSION_KEY)}


@app.get("/recommendations/{session_id}")
def recommendations(session_id: str = Path(..., pattern=SESSION_ID_PATTERN),
                    k: int = Query(10, ge=1, le=MAX_K),
                    r: redis.Redis = Depends(get_redis),
                    products: dict = Depends(get_products)):
    raw = r.get("rec:session:%s" % session_id)
    if raw is not None:
        snap = json.loads(raw)
        return {
            "session_id": session_id,
            "source": "session",
            "k": k,
            "items": [describe(int(i["product_id"]), float(i["score"]), products) for i in snap["items"][:k]],
            "model_version": snap["model_version"],
            "last_event_id": snap["last_event_id"],
            "written_at": int(snap["written_at"]),
            "delay_ms": int(snap["written_at"]) - int(snap["last_sent_at"]),
        }
    # fallback: unknown or expired session
    popular = r.zrevrange(POPULAR_KEY, 0, k - 1, withscores=True)
    return {
        "session_id": session_id,
        "source": "popular",
        "k": k,
        "items": [describe(int(member), float(score), products) for member, score in popular],
        "model_version": None,
        "last_event_id": None,
        "written_at": None,
        "delay_ms": None,
    }
