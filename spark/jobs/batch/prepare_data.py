"""Step 1 of the batch model: clean events -> time-split implicit ratings (owner: Member 2).

Reads batch.events_path (Maya's silver/events_clean, which has event_time) and writes to
batch.work_path (overwritten on every run):
  interactions/split=<train|validation|test|train_validation>/
      user_id int, product_id int, weight double, rating double, n_events long, purchased boolean
      weight = sum of event_weights (config/model.yml) of the user's events on the item in that period
      rating = log1p(weight) or weight (als.rating_scale) - the value ALS learns from
  session_views/split=<...>/   user_session, product_id   (viewed products per session, for the co-view baseline)

The split is by DATE, never random (split.active in config/model.yml). train_validation = the
train and validation periods together, re-aggregated, for the final model. The test period is never
part of any training split.

Usage (inside spark-master):  spark-submit /opt/spark-apps/batch/prepare_data.py
"""
import sys

from pyspark.sql import functions as F

from common import SPLITS, active_split, get_spark, hdfs, load_config, print_table

INT_MAX = 2 ** 31 - 1


def main() -> int:
    cfg = load_config()
    dates = active_split(cfg)
    spark = get_spark("batch-prepare-data")
    work = hdfs(cfg["batch"]["work_path"])
    print("split '%s': train %s..%s | validation %s..%s | test %s..%s" % (
        dates["name"], dates["train_from"], dates["train_to"], dates["validation_from"],
        dates["validation_to"], dates["test_from"], dates["test_to"]))

    events = (spark.read.parquet(hdfs(cfg["batch"]["events_path"]))
              .select("event_time", "event_date", "event_type", "product_id", "user_id", "user_session"))

    # 1. Label every event with its period by DATE. Events outside all periods are dropped.
    def period(name):
        return F.col("event_date").between(F.lit(dates[name + "_from"]).cast("date"),
                                           F.lit(dates[name + "_to"]).cast("date"))
    split = (F.when(period("train"), "train").when(period("validation"), "validation")
             .when(period("test"), "test"))
    events = events.withColumn("split", split).where(F.col("split").isNotNull()).cache()

    # 2. ALS needs 32-bit integer ids. REES46 ids are 64-bit in the contract, so check they fit.
    ids = events.agg(F.min("user_id").alias("min_user"), F.max("user_id").alias("max_user"),
                     F.min("product_id").alias("min_item"), F.max("product_id").alias("max_item")).first()
    print("user_id %d..%d, product_id %d..%d, 32-bit limit %d" % (
        ids.min_user, ids.max_user, ids.min_item, ids.max_item, INT_MAX))
    if min(ids.min_user, ids.min_item) < 0 or max(ids.max_user, ids.max_item) > INT_MAX:
        print("FAIL: ids do not fit in a 32-bit int; an id mapping table is needed (see docs/batch-questions.md)")
        return 1
    print("ids fit in a 32-bit int: they are used directly, no mapping table")

    # 3. Event weight per event, from config/model.yml (never from code).
    weights = cfg["event_weights"]
    weight = F.lit(0.0)
    for event_type, w in weights.items():
        weight = F.when(F.col("event_type") == event_type, float(w)).otherwise(weight)
    events = events.withColumn("w", weight)

    # 4. One row per (period, user, item). train_validation = both periods summed together.
    def aggregate(df, split_name=None):
        keys = ["user_id", "product_id"] if split_name else ["split", "user_id", "product_id"]
        out = df.groupBy(*keys).agg(F.sum("w").alias("weight"), F.count("*").alias("n_events"),
                                    F.max(F.col("event_type") == "purchase").alias("purchased"))
        return out.withColumn("split", F.lit(split_name)) if split_name else out

    interactions = aggregate(events).unionByName(
        aggregate(events.where(F.col("split").isin("train", "validation")), "train_validation"))
    scale = cfg["als"]["rating_scale"]
    rating = F.log1p("weight") if scale == "log1p" else F.col("weight")
    interactions = (interactions
                    .withColumn("user_id", F.col("user_id").cast("int"))
                    .withColumn("product_id", F.col("product_id").cast("int"))
                    .withColumn("rating", rating.cast("double")))
    interactions.write.mode("overwrite").partitionBy("split").parquet(work + "/interactions")

    views = events.where(F.col("event_type") == "view").select("split", "user_session", "product_id").distinct()
    views = views.unionByName(views.where(F.col("split").isin("train", "validation"))
                              .select(F.lit("train_validation").alias("split"), "user_session", "product_id").distinct())
    views.write.mode("overwrite").partitionBy("split").parquet(work + "/session_views")

    # 5. Leakage check: periods in time order, nothing from the test period in a training split.
    print("\n== Leakage check")
    bounds = {r.split: r for r in events.groupBy("split").agg(
        F.min("event_time").alias("first"), F.max("event_time").alias("last")).collect()}
    for s in SPLITS:
        print("  %-10s first event %s   last event %s" % (s, bounds[s].first, bounds[s].last))
    ordered = bounds["train"].last < bounds["validation"].first and bounds["validation"].last < bounds["test"].first
    saved = spark.read.parquet(work + "/interactions")
    test_from = F.lit(dates["test_from"]).cast("date")
    leaked = events.where(F.col("split").isin("train", "validation") & (F.col("event_date") >= test_from)).count()
    print("  max(train) < min(validation) and max(validation) < min(test): %s" % ordered)
    print("  events on or after the test start (%s) inside train/validation: %d" % (dates["test_from"], leaked))
    if not ordered or leaked:
        print("FAIL: leakage")
        return 1

    # 6. Counts per split.
    print("\n== Counts per split (interactions = distinct user-item pairs)")
    ev = {r.split: r for r in events.groupBy("split").agg(F.count("*").alias("events")).collect()}
    users = {s: saved.where(F.col("split") == s).select("user_id").distinct() for s in SPLITS + ("train_validation",)}
    rows = []
    for s in SPLITS + ("train_validation",):
        part = saved.where(F.col("split") == s)
        stats = part.agg(F.count("*").alias("pairs"), F.countDistinct("user_id").alias("users"),
                         F.countDistinct("product_id").alias("items")).first()
        rows.append({"split": s, "events": ev[s].events if s in ev else ev["train"].events + ev["validation"].events,
                     "interactions": stats.pairs, "users": stats.users, "items": stats.items})
    print_table(rows, ["split", "events", "interactions", "users", "items"])
    for s, fit in (("validation", "train"), ("test", "train"), ("test", "train_validation")):
        n = users[s].count()
        known = users[s].join(users[fit], "user_id").count()
        print("  %-10s users also in %-16s: %d of %d (%.1f%%)" % (s, fit, known, n, 100.0 * known / max(n, 1)))
    print("\nwritten: %s/interactions and %s/session_views (rating_scale=%s)" % (work, work, scale))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
