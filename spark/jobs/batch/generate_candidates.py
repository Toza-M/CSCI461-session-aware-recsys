"""Step 3 of the batch model: candidate lists for Redis (owner: Member 2).

Writes Parquet under /recsys/models/als/<model_version>/candidates/ (overwritten on every run):
  user/     user_id, product_id, score, rank   top candidates.als_top_n per user from the ALS model
  item/     product_id, other_product_id, score, rank   top candidates.co_view_top_n per item (gold co_view)
  popular/  product_id, score, rank             top candidates.popular_top_n items (gold popularity)

Which users get a cand:user list: every user of the model's final training data (metadata.json
final_fit_on) with at least candidates.user_min_items distinct items. Users with one item get the
same items as their single view's co-view list anyway, and skipping them keeps Redis small (Q2).

Usage (inside spark-master):
  spark-submit /opt/spark-apps/batch/generate_candidates.py [MODEL_VERSION]   (default: newest model)
"""
import json
import sys

from pyspark.ml.recommendation import ALSModel
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import get_spark, hdfs, latest_model_version, load_config, read_text


def show(name, df, order):
    print("\n== %s: %d rows" % (name, df.count()))
    df.orderBy(*order).show(5, truncate=False)


def main(argv) -> int:
    cfg = load_config()
    spark = get_spark("batch-generate-candidates")
    version = argv[0] if argv else latest_model_version(spark, cfg)
    folder = hdfs(cfg["batch"]["models_path"]) + "/" + version
    meta = json.loads(read_text(spark, folder + "/metadata.json"))
    c = cfg["candidates"]
    print("model %s (fit on '%s', %s..%s)" % (version, meta["final_fit_on"], meta["train_from"], meta["train_to"]))

    # 1. users: in the model's training data with at least user_min_items distinct items
    inter = spark.read.parquet(hdfs(cfg["batch"]["work_path"]) + "/interactions")
    fit = inter.where(F.col("split") == meta["final_fit_on"])
    per_user = fit.groupBy("user_id").agg(F.countDistinct("product_id").alias("items"))
    users = per_user.where(F.col("items") >= c["user_min_items"]).select("user_id")
    print("users in training data: %d; with >= %d items (get cand:user): %d"
          % (per_user.count(), c["user_min_items"], users.count()))

    # 2. per-user top N from ALS; posexplode keeps the model's order (pos 0 = best)
    model = ALSModel.load(folder)
    recs = model.recommendForUserSubset(users, c["als_top_n"])
    user_cands = (recs.select("user_id", F.posexplode("recommendations").alias("pos", "rec"))
                  .select("user_id", F.col("rec.product_id").alias("product_id"),
                          F.col("rec.rating").cast("double").alias("score"), (F.col("pos") + 1).alias("rank")))

    # 3. per-item co-view and global popularity, straight from Maya's gold tables (CONTRACT.md section 3)
    item_cands = (spark.read.parquet(hdfs(cfg["batch"]["co_view_path"]))
                  .where(F.col("rank") <= c["co_view_top_n"])
                  .select("product_id", "other_product_id", F.col("score").cast("double"), "rank"))
    popular = (spark.read.parquet(hdfs(cfg["batch"]["popularity_path"]))
               .where(F.col("rank") <= c["popular_top_n"])
               .select("product_id", F.col("score").cast("double"), "rank"))

    out = folder + "/candidates"
    user_cands.write.mode("overwrite").parquet(out + "/user")
    item_cands.write.mode("overwrite").parquet(out + "/item")
    popular.write.mode("overwrite").parquet(out + "/popular")

    # 4. report from what was written
    u = spark.read.parquet(out + "/user")
    i = spark.read.parquet(out + "/item")
    p = spark.read.parquet(out + "/popular")
    show("candidates/user (%d users)" % u.select("user_id").distinct().count(), u, ["user_id", "rank"])
    show("candidates/item (%d items)" % i.select("product_id").distinct().count(), i, ["product_id", "rank"])
    show("candidates/popular", p, ["rank"])
    per = u.groupBy("user_id").count().agg(F.min("count").alias("min"), F.max("count").alias("max")).first()
    print("items per user: min %d, max %d" % (per["min"], per["max"]))
    # sanity: inside each user, rank 1 has the highest score
    w = Window.partitionBy("user_id").orderBy("rank")
    bad = u.withColumn("prev", F.lag("score").over(w)).where(F.col("score") > F.col("prev")).count()
    print("users whose scores rise with rank (should be 0): %d" % bad)
    print("\nwritten: %s/{user,item,popular}" % out)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
