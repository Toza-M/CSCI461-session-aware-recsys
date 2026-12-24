"""Write FAKE rec:session:* snapshots (and a FAKE popular list if none exists) for API/dashboard work.

    !!!  FAKE DATA. NOT MODEL OUTPUT. NEVER REPORT NUMBERS COMPUTED ON IT.  !!!

Everything written here is recognisable, so it can never be mistaken for real data:
  session ids     fake-session-0001 ... (rec:session:fake-session-*)
  product ids     999000001 and up (REES46 ids are far below that)
  model_version   als_00000000_0000
  last_event_id   fake:<n>
`popular` is written ONLY if the key does not exist (the real list from Member 2's loader is never
overwritten). --clear removes rec:session:fake-session-* and removes `popular` only if every member
is a fake id.

Snapshots follow contracts/session_recommendation.schema.json (checked before writing if jsonschema
is installed) and get the contract TTL (1800 s, --ttl 0 = no expiry).

Usage (from the project folder, Redis running; pip install redis):
  python scripts/seed_fake_snapshots.py               # 100 sessions
  python scripts/seed_fake_snapshots.py --clear       # remove only what this script creates
"""
import argparse
import json
import os
import random
import sys
import time

import redis

FAKE_PREFIX = "fake-session-"
FAKE_PRODUCT_BASE = 999_000_000
FAKE_MODEL_VERSION = "als_00000000_0000"
HERE = os.path.dirname(os.path.abspath(__file__))


def is_fake_product(member) -> bool:
    return int(member) > FAKE_PRODUCT_BASE


def make_snapshot(i, rng, now_ms):
    products = rng.sample(range(FAKE_PRODUCT_BASE + 1, FAKE_PRODUCT_BASE + 500), 10)
    scores = sorted((round(rng.uniform(0.1, 1.0), 3) for _ in products), reverse=True)
    sent = now_ms - rng.randint(0, 600_000)
    return {
        "session_id": "%s%04d" % (FAKE_PREFIX, i),
        "items": [{"product_id": p, "score": s} for p, s in zip(products, scores)],
        "model_version": FAKE_MODEL_VERSION,
        "last_event_id": "fake:%d" % i,
        "last_sent_at": sent,
        "written_at": sent + rng.randint(50, 2000),      # fake delay 50..2000 ms
    }


def schema_validator():
    try:
        import jsonschema
    except ImportError:
        return None
    with open(os.path.join(HERE, "..", "contracts", "session_recommendation.schema.json"), encoding="utf-8") as f:
        return jsonschema.Draft202012Validator(json.load(f))


def clear(r):
    keys = list(r.scan_iter(match="rec:session:" + FAKE_PREFIX + "*", count=1000))
    if keys:
        r.delete(*keys)
    members = r.zrange("popular", 0, -1)
    popular_removed = bool(members) and all(is_fake_product(m) for m in members)
    if popular_removed:
        r.delete("popular")
    print("removed %d fake snapshots; fake popular removed: %s" % (len(keys), popular_removed))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--count", type=int, default=100)
    ap.add_argument("--ttl", type=int, default=1800, help="seconds (contract: 1800); 0 = no expiry")
    ap.add_argument("--clear", action="store_true", help="remove only what this script creates")
    ap.add_argument("--redis-host", default=os.getenv("REDIS_HOST", "127.0.0.1"))
    ap.add_argument("--redis-port", type=int, default=int(os.getenv("REDIS_PORT", "6379")))
    args = ap.parse_args()
    r = redis.Redis(host=args.redis_host, port=args.redis_port, decode_responses=True)

    if args.clear:
        clear(r)
        return 0

    print("!" * 78)
    print("!!!  WRITING FAKE DATA to Redis %s:%d: rec:session:%s*, model %s  !!!"
          % (args.redis_host, args.redis_port, FAKE_PREFIX, FAKE_MODEL_VERSION))
    print("!!!  Not model output. Remove with: python scripts/seed_fake_snapshots.py --clear  !!!")
    print("!" * 78)
    rng = random.Random(42)
    now_ms = int(time.time() * 1000)
    validator = schema_validator()
    pipe = r.pipeline(transaction=False)
    for i in range(1, args.count + 1):
        snap = make_snapshot(i, rng, now_ms)
        if validator is not None:
            errors = [e.message for e in validator.iter_errors(snap)]
            if errors:
                print("FAIL: snapshot %d is not contract-valid: %s" % (i, errors))
                return 1
        pipe.set("rec:session:" + snap["session_id"], json.dumps(snap), ex=args.ttl or None)
    pipe.execute()
    print("wrote %d fake snapshots (%s), TTL %s"
          % (args.count, "schema-checked" if validator else "jsonschema not installed, not checked",
             "%d s" % args.ttl if args.ttl else "none"))

    if r.exists("popular"):
        print("popular already exists (%d members): NOT touched" % r.zcard("popular"))
    else:
        r.zadd("popular", {str(FAKE_PRODUCT_BASE + i): float(1000 - i) for i in range(1, 101)})
        print("popular did not exist: wrote a FAKE popular list (100 fake ids)")
    print("example: curl http://127.0.0.1:8000/recommendations/%s0001" % FAKE_PREFIX)
    return 0


if __name__ == "__main__":
    sys.exit(main())
