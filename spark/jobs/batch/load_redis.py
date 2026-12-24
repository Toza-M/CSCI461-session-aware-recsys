"""Step 4 of the batch model: load the candidate Parquet into Redis (owner: Member 2).

Keys (CONTRACT.md section 5), all sorted sets with member = product_id and the score from the Parquet:
  cand:user:{user_id}      <- candidates/user      (ALS score)
  cand:item:{product_id}   <- candidates/item      (co-view score)
  popular                  <- candidates/popular   (popularity score)
  model:version            <- the model_version string, set LAST, when every set is in place
                              (Member 3's Flink job writes nothing until it exists)

Every set is written to <key>:tmp and RENAMEd over <key>: RENAME is atomic, so a reader sees the old
or the new list, never a half-written one, and running the loader twice gives the same result.
cand:user:* / cand:item:* keys of an older load that are not in the new set are deleted at the end
(for example the TEST keys of scripts/seed_redis_candidates.py).

The Spark executors write in parallel: one Redis connection per partition, commands sent in
pipelines of batch.redis_batch_size commands.

Usage (inside spark-master):
  spark-submit /opt/spark-apps/batch/load_redis.py [MODEL_VERSION]   (default: newest model)
"""
import os
import random
import sys
import time

import redis
from pyspark.sql import functions as F

from common import get_spark, hdfs, latest_model_version, load_config

REDIS_HOST = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT = int(os.environ.get("REDIS_PORT", "6379"))


def write_zset(pipe, key, members):
    """members: list of (product_id, score). Fill key:tmp, then RENAME it over key (3 commands)."""
    tmp = key + ":tmp"
    pipe.delete(tmp)
    pipe.zadd(tmp, {str(product): float(score) for product, score in members})
    pipe.rename(tmp, key)


def make_writer(prefix, host, port, batch_size):
    """Return a function for foreachPartition. Rows: (key_id, items=[(rank, product, score), ...])."""
    def write_partition(rows):
        r = redis.Redis(host=host, port=port)          # one connection per partition
        pipe = r.pipeline(transaction=False)
        pending = 0
        for row in rows:
            write_zset(pipe, "%s%d" % (prefix, row.key_id), [(x.product, x.score) for x in row.items])
            pending += 3
            if pending >= batch_size:
                pipe.execute()
                pending = 0
        pipe.execute()
        r.close()
    return write_partition


def grouped(df, key_col, product_col):
    """One row per key with its members: key_id, items (array of rank, product, score)."""
    return (df.groupBy(F.col(key_col).alias("key_id"))
            .agg(F.collect_list(F.struct("rank", F.col(product_col).alias("product"), "score")).alias("items")))


def delete_stale(r, prefix, keep_ids, batch_size):
    """Delete prefix* keys whose id is not in keep_ids (left from an older load)."""
    stale = []
    for key in r.scan_iter(match=prefix + "*", count=1000):
        tail = key.decode()[len(prefix):]
        if not tail.isdigit() or int(tail) not in keep_ids:
            stale.append(key)
    for i in range(0, len(stale), batch_size):
        r.delete(*stale[i:i + batch_size])
    return len(stale)


def count_keys(r, prefix):
    return sum(1 for _ in r.scan_iter(match=prefix + "*", count=1000))


def main(argv) -> int:
    cfg = load_config()
    spark = get_spark("batch-load-redis")
    version = argv[0] if argv else latest_model_version(spark, cfg)
    cands = hdfs(cfg["batch"]["models_path"]) + "/" + version + "/candidates"
    batch_size = cfg["batch"]["redis_batch_size"]
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT)
    print("model %s -> Redis %s:%d (pipelines of %d commands)" % (version, REDIS_HOST, REDIS_PORT, batch_size))
    start = time.time()

    users = spark.read.parquet(cands + "/user")
    items = spark.read.parquet(cands + "/item")
    popular = spark.read.parquet(cands + "/popular")

    # 1. popular: one small set, written from the driver
    pipe = r.pipeline(transaction=False)
    write_zset(pipe, "popular", [(p.product_id, p.score) for p in popular.collect()])
    pipe.execute()

    # 2. cand:item:* and cand:user:* in parallel on the executors
    item_groups = grouped(items, "product_id", "other_product_id").repartition(8)
    item_groups.foreachPartition(make_writer("cand:item:", REDIS_HOST, REDIS_PORT, batch_size))
    user_groups = grouped(users, "user_id", "product_id").repartition(8)
    user_groups.foreachPartition(make_writer("cand:user:", REDIS_HOST, REDIS_PORT, batch_size))

    # 3. remove keys of an older load that are not part of this one
    user_ids = {row.user_id for row in users.select("user_id").distinct().collect()}
    item_ids = {row.product_id for row in items.select("product_id").distinct().collect()}
    stale_users = delete_stale(r, "cand:user:", user_ids, batch_size)
    stale_items = delete_stale(r, "cand:item:", item_ids, batch_size)

    # 4. switch the model version last
    r.set("model:version", version)
    load_seconds = time.time() - start
    print("loaded in %.1fs; deleted stale keys: %d cand:user, %d cand:item" % (load_seconds, stale_users, stale_items))

    # 5. verification against the Parquet
    print("\n== Verify")
    n_user_keys, n_item_keys = count_keys(r, "cand:user:"), count_keys(r, "cand:item:")
    print("cand:user:* keys %d, users generated %d -> %s" % (n_user_keys, len(user_ids), n_user_keys == len(user_ids)))
    print("cand:item:* keys %d, items generated %d -> %s" % (n_item_keys, len(item_ids), n_item_keys == len(item_ids)))
    ok = n_user_keys == len(user_ids) and n_item_keys == len(item_ids)

    for user_id in random.Random(cfg["als"]["seed"]).sample(sorted(user_ids), 5):
        expected = [(str(x.product_id), x.score) for x in
                    users.where(F.col("user_id") == user_id).orderBy("rank").collect()]
        got = [(m.decode(), s) for m, s in r.zrevrange("cand:user:%d" % user_id, 0, -1, withscores=True)]
        same = got == expected
        ok = ok and same
        print("user %d: %d members, same items, scores and order as Parquet: %s" % (user_id, len(got), same))

    expected_pop = {str(p.product_id): p.score for p in popular.collect()}
    got_pop = r.zrevrange("popular", 0, -1, withscores=True)
    same_pop = {m.decode(): s for m, s in got_pop} == expected_pop
    ok = ok and same_pop
    print("popular: %d members, same items and scores as Parquet: %s; top 3: %s"
          % (len(got_pop), same_pop, [(m.decode(), s) for m, s in got_pop[:3]]))
    print("model:version = %s" % r.get("model:version").decode())
    mem = r.info("memory")
    print("Redis keys %d, used memory %s (maxmemory %s), evicted keys so far %d"
          % (r.dbsize(), mem["used_memory_human"], mem.get("maxmemory_human"), r.info("stats")["evicted_keys"]))
    print("verification: %s" % ("PASS" if ok else "FAIL"))
    spark.stop()
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
