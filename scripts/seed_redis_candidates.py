"""Fill Redis with TEST candidates so the Flink job can be tested before the real ALS output exists.

    !!!  THESE ARE TEST CANDIDATES, NOT THE MODEL.  !!!
    Member 2's ALS job and Redis loader replace every key written here. Do not report results
    computed on these candidates as model results.

Writes the keys of CONTRACT.md section 5 from a CSV sample (default data/sample/sample_oct.csv):
  popular                 sorted set: product_id -> sum of event weights, top candidates.popular_top_n
  cand:item:{product_id}  sorted set: product_id -> number of sessions that viewed both, top co_view_top_n
  cand:user:{user_id}     sorted set: a stand-in for ALS = co-view scores of the user's own October
                          items, top als_top_n. Only for users found in --users-from (open question Q2:
                          Redis memory), and only if the user is in the sample.
  model:version           TEST model version als_YYYYMMDD_HHMM (current UTC time). PROPOSED key, see
                          docs/stream-questions.md.
Each sorted set is written to a :tmp key and RENAMEd over the real key (atomic replace).

Usage (from the project folder, Redis running; pip install redis PyYAML):
  python scripts/seed_redis_candidates.py
  python scripts/seed_redis_candidates.py --users-from data/sample/tiny.csv data/sample/sample_nov_replay.csv
"""
import argparse
import csv
import sys
import time
from collections import Counter, defaultdict

import redis
import yaml


def read_events(path):
    """Yield (event_type, product_id, user_id, session) from a REES46 CSV (header row first)."""
    with open(path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            try:
                yield row["event_type"], int(row["product_id"]), int(row["user_id"]), row["user_session"]
            except (KeyError, ValueError):
                continue


def users_in(paths):
    users = set()
    for path in paths:
        users.update(u for _, _, u, _ in read_events(path))
    return users


def build(sample, weights, max_session_items):
    popularity = Counter()                           # product -> weighted events
    session_views = defaultdict(set)                 # session -> viewed products
    user_items = defaultdict(Counter)                # user -> product -> weight
    for event_type, product, user, session in read_events(sample):
        if event_type not in weights:
            continue
        w = weights[event_type]
        popularity[product] += w
        user_items[user][product] += w
        if event_type == "view":
            session_views[session].add(product)

    co_view = defaultdict(Counter)                   # product -> other product -> sessions
    for products in session_views.values():
        if 2 <= len(products) <= max_session_items:  # very long sessions (bots) are skipped
            for a in products:
                for b in products:
                    if a != b:
                        co_view[a][b] += 1
    return popularity, co_view, user_items


def write_zset(pipe, key, scores):
    """Replace a sorted set atomically: fill key:tmp, then RENAME it over key."""
    tmp = key + ":tmp"
    pipe.delete(tmp)
    pipe.zadd(tmp, {str(member): float(score) for member, score in scores})
    pipe.rename(tmp, key)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--sample", default="data/sample/sample_oct.csv")
    ap.add_argument("--users-from", nargs="*", default=["data/sample/tiny.csv"],
                    help="CSV files whose users get cand:user:* keys (default: %(default)s)")
    ap.add_argument("--model-config", default="config/model.yml")
    ap.add_argument("--redis-host", default="127.0.0.1")
    ap.add_argument("--redis-port", type=int, default=6379)
    ap.add_argument("--max-session-items", type=int, default=50)
    args = ap.parse_args()

    with open(args.model_config, encoding="utf-8") as f:
        model = yaml.safe_load(f)
    weights = {k: float(v) for k, v in model["event_weights"].items()}
    top = model["candidates"]

    print("!!! TEST CANDIDATES from %s (to be replaced by Member 2's ALS output) !!!" % args.sample)
    t0 = time.time()
    popularity, co_view, user_items = build(args.sample, weights, args.max_session_items)
    wanted_users = users_in(args.users_from) & set(user_items)

    r = redis.Redis(host=args.redis_host, port=args.redis_port)
    pipe = r.pipeline(transaction=False)
    n = 0

    write_zset(pipe, "popular", popularity.most_common(top["popular_top_n"]))
    for product, others in co_view.items():
        write_zset(pipe, "cand:item:%d" % product, others.most_common(top["co_view_top_n"]))
        n += 1
        if n % 2000 == 0:
            pipe.execute()
    for user in wanted_users:
        scores = Counter()
        for item, w in user_items[user].items():
            for other, c in co_view.get(item, {}).items():
                scores[other] += w * c
        if scores:
            write_zset(pipe, "cand:user:%d" % user, scores.most_common(top["als_top_n"]))
    version = time.strftime(model["model_version_format"], time.gmtime())
    pipe.set("model:version", version)
    pipe.execute()

    print("popular: %d items | cand:item:*: %d keys | cand:user:*: %d keys | model:version = %s (TEST)"
          % (min(len(popularity), top["popular_top_n"]), len(co_view), len(wanted_users), version))
    print("Redis keys now: %d, used memory: %s, took %.1f s"
          % (r.dbsize(), r.info("memory")["used_memory_human"], time.time() - t0))
    return 0


if __name__ == "__main__":
    sys.exit(main())
