"""Step 2 of the batch model: tune, train and evaluate ALS (owner: Member 2).

Reads the splits written by prepare_data.py (batch.work_path) and:
  1. trains every combination of als.grid on TRAIN and scores it on VALIDATION (HitRate@k, NDCG@k,
     coverage, training time); every run is logged to runs.csv
  2. picks the run with the best validation NDCG@k
  3. retrains it on als.final_fit_on (train or train_validation) - the test period is never used
  4. evaluates that one final model on TEST, once, next to two baselines (popularity, co-view)
  5. saves /recsys/models/als/<model_version>/: the Spark ALSModel, metadata.json (CONTRACT.md section 3),
     runs.csv (grid) and results.csv (test table)

Usage (inside spark-master):
  spark-submit /opt/spark-apps/batch/train_als.py
  spark-submit /opt/spark-apps/batch/train_als.py --single RANK REG ALPHA ITER
      one model on train, scored on validation, nothing saved (reproducibility check)
"""
import itertools
import json
import sys
import time

from pyspark.ml.recommendation import ALS
from pyspark.sql import functions as F

from common import (active_split, get_spark, hdfs, load_config, new_model_version, print_table,
                    to_csv, write_text)
from metrics import co_view_recs, evaluate, item_lists, popularity_recs


def make_als(cfg, rank, reg_param, alpha, max_iter):
    return ALS(userCol="user_id", itemCol="product_id", ratingCol="rating",
               implicitPrefs=True, coldStartStrategy="drop",
               nonnegative=cfg["als"]["nonnegative"], seed=cfg["als"]["seed"],
               rank=rank, regParam=reg_param, alpha=float(alpha), maxIter=max_iter)


def als_lists(model, users, n):
    """Top n items per user from the model, best first: DataFrame user_id, items."""
    recs = model.recommendForUserSubset(users, n)
    return recs.select("user_id", F.col("recommendations.product_id").alias("items"))


class Evaluator:
    """Scores ranked lists for the users of one evaluation period who also appear in the fit data."""

    def __init__(self, cfg, fit, period, views):
        ev = cfg["evaluation"]
        self.k = ev["k"]
        self.exclude = ev["exclude_train_items"]
        self.fit, self.period, self.views = fit, period, views
        self.catalogue = fit.select("product_id").distinct().count()
        self.known = period.select("user_id").distinct().join(fit.select("user_id").distinct(), "user_id").cache()
        self.co_view_per_item = cfg["candidates"]["co_view_top_n"]
        self.pool = ev["candidate_pool"]
        # item lists are the same for every run: build them once
        self.relevant = {False: item_lists(period).cache(), True: item_lists(period, purchased_only=True).cache()}
        self.seen = item_lists(fit).cache()

    def pool_size(self, exclude):
        # with exclusion, ask for more items so k are left after removing the user's training items
        return self.pool if exclude else self.k

    def score(self, recs, purchased_only=False, exclude=None):
        exclude = self.exclude if exclude is None else exclude
        seen = self.seen if exclude else None
        return evaluate(recs, self.relevant[purchased_only], self.k, self.catalogue, seen)

    def baselines(self, exclude):
        n = self.pool_size(exclude)
        return {"popularity": popularity_recs(self.fit, self.known, n).cache(),
                "co_view": co_view_recs(self.fit, self.views, self.known, n, self.co_view_per_item).cache()}


def split_df(inter, name):
    return inter.where(F.col("split") == name).drop("split")


def run_grid(cfg, spark, inter, views):
    train = split_df(inter, "train").cache()
    validation = split_df(inter, "validation")
    ev = Evaluator(cfg, train, validation, split_df(views, "train"))
    g = cfg["als"]["grid"]
    combos = list(itertools.product(g["rank"], g["reg_param"], g["alpha"], g["max_iter"]))
    print("\n== Grid search: %d runs, trained on train, scored on validation (k=%d, exclude_train_items=%s)"
          % (len(combos), ev.k, ev.exclude))
    print("train: %d interactions; validation users also in train: %d" % (train.count(), ev.known.count()))
    runs = []
    for i, (rank, reg, alpha, iters) in enumerate(combos, 1):
        start = time.time()
        model = make_als(cfg, rank, reg, alpha, iters).fit(train)
        model.userFactors.count()   # force training to finish before the clock stops
        seconds = time.time() - start
        m = ev.score(als_lists(model, ev.known, ev.pool_size(ev.exclude)))
        runs.append({"run": i, "rank": rank, "reg_param": reg, "alpha": alpha, "max_iter": iters,
                     "hit_rate": m["hit_rate"], "ndcg": m["ndcg"], "coverage": m["coverage"],
                     "users": m["users"], "train_seconds": round(seconds, 1)})
        print("  run %2d/%d rank=%-3d reg=%-5s alpha=%-3s iter=%d  HR@%d=%.4f NDCG@%d=%.4f cov=%.4f  %.1fs"
              % (i, len(combos), rank, reg, alpha, iters, ev.k, m["hit_rate"], ev.k, m["ndcg"], m["coverage"], seconds))
    base = []
    for name, recs in ev.baselines(ev.exclude).items():
        m = ev.score(recs)
        base.append({"model": name, "hit_rate": m["hit_rate"], "ndcg": m["ndcg"], "coverage": m["coverage"],
                     "users": m["users"]})
    train.unpersist()
    return runs, base


def main(argv) -> int:
    cfg = load_config()
    dates = active_split(cfg)
    spark = get_spark("batch-train-als")
    work = hdfs(cfg["batch"]["work_path"])
    spark.sparkContext.setCheckpointDir(work + "/checkpoints")   # keeps ALS lineage short
    inter = spark.read.parquet(work + "/interactions").select(
        "split", "user_id", "product_id", "weight", "rating", "purchased")
    views = spark.read.parquet(work + "/session_views")
    print("split '%s' | rating_scale=%s | seed=%s" % (dates["name"], cfg["als"]["rating_scale"], cfg["als"]["seed"]))

    if argv[:1] == ["--single"]:
        rank, reg, alpha, iters = int(argv[1]), float(argv[2]), float(argv[3]), int(argv[4])
        train = split_df(inter, "train").cache()
        ev = Evaluator(cfg, train, split_df(inter, "validation"), split_df(views, "train"))
        model = make_als(cfg, rank, reg, alpha, iters).fit(train)
        recs = als_lists(model, ev.known, ev.k).cache()
        m = ev.score(recs)
        print("single run rank=%d reg=%s alpha=%s iter=%d: HR@%d=%.6f NDCG@%d=%.6f coverage=%.6f users=%d"
              % (rank, reg, alpha, iters, ev.k, m["hit_rate"], ev.k, m["ndcg"], m["coverage"], m["users"]))
        for r in recs.orderBy("user_id").limit(3).collect():
            print("  user %d top 5: %s" % (r.user_id, list(r["items"][:5])))
        f = model.itemFactors.select(F.sum(F.aggregate("features", F.lit(0.0), lambda acc, x: acc + x)).alias("s")).first()
        print("  sum of all item factors: %.6f" % f.s)
        spark.stop()
        return 0

    # 1-2. grid search on train -> validation, best by validation NDCG
    runs, val_base = run_grid(cfg, spark, inter, views)
    run_cols = ["run", "rank", "reg_param", "alpha", "max_iter", "hit_rate", "ndcg", "coverage", "users", "train_seconds"]
    print("\n== Validation results (all %d runs, sorted by NDCG@%d)" % (len(runs), cfg["evaluation"]["k"]))
    print_table(sorted(runs, key=lambda r: -r["ndcg"]), run_cols)
    print("\nbaselines on validation (fit on train, same users):")
    print_table(val_base, ["model", "hit_rate", "ndcg", "coverage", "users"])
    best = max(runs, key=lambda r: (r["ndcg"], r["hit_rate"], -r["run"]))
    print("\nbest run: %d (rank=%d reg_param=%s alpha=%s max_iter=%d, validation NDCG=%.4f)"
          % (best["run"], best["rank"], best["reg_param"], best["alpha"], best["max_iter"], best["ndcg"]))

    # 3. final model on train or train+validation - never on test
    fit_name = cfg["als"]["final_fit_on"]
    fit = split_df(inter, fit_name).cache()
    test = split_df(inter, "test")
    start = time.time()
    model = make_als(cfg, best["rank"], best["reg_param"], best["alpha"], best["max_iter"]).fit(fit)
    model.userFactors.count()
    fit_seconds = time.time() - start
    print("final model fit on '%s' (%d interactions) in %.1fs" % (fit_name, fit.count(), fit_seconds))

    # 4. the one evaluation on test: ALS vs baselines on the same users
    ev = Evaluator(cfg, fit, test, split_df(views, fit_name))
    results = []
    for exclude in (ev.exclude, not ev.exclude):
        lists = {"als": als_lists(model, ev.known, ev.pool_size(exclude)).cache()}
        lists.update(ev.baselines(exclude))
        for relevant in ("all", "purchase"):
            for name, recs in lists.items():
                m = ev.score(recs, purchased_only=(relevant == "purchase"), exclude=exclude)
                results.append({"model": name, "relevant": relevant, "exclude_train_items": exclude,
                                "hit_rate": m["hit_rate"], "ndcg": m["ndcg"], "coverage": m["coverage"],
                                "users": m["users"], "test_users": m["eval_users"],
                                "cold_start_share": m["cold_start_share"]})
    res_cols = ["model", "relevant", "exclude_train_items", "hit_rate", "ndcg", "coverage", "users",
                "test_users", "cold_start_share"]
    k = cfg["evaluation"]["k"]
    print("\n== Test results (k=%d; first block = the default exclude_train_items=%s)" % (k, ev.exclude))
    print_table(results, res_cols)

    # 5. save model + metadata.json + run logs
    version = new_model_version(cfg)
    folder = hdfs(cfg["batch"]["models_path"]) + "/" + version
    model.write().overwrite().save(folder)
    train_to = dates["validation_to"] if fit_name == "train_validation" else dates["train_to"]
    default = [r for r in results if r["exclude_train_items"] == ev.exclude]
    metadata = {
        "model_version": version,
        "trained_at": int(time.time() * 1000),
        "train_from": dates["train_from"],
        "train_to": train_to,
        "rank": best["rank"], "reg_param": best["reg_param"], "alpha": best["alpha"], "max_iter": best["max_iter"],
        "metrics": {
            "k": k,
            "test_from": dates["test_from"], "test_to": dates["test_to"],
            "exclude_train_items": ev.exclude,
            "test_hit_rate": next(r["hit_rate"] for r in default if r["model"] == "als" and r["relevant"] == "all"),
            "test_ndcg": next(r["ndcg"] for r in default if r["model"] == "als" and r["relevant"] == "all"),
            "test_coverage": next(r["coverage"] for r in default if r["model"] == "als" and r["relevant"] == "all"),
            "validation_ndcg": best["ndcg"], "validation_hit_rate": best["hit_rate"],
            "test": results,
        },
        "split": dates["name"], "final_fit_on": fit_name,
        "validation_from": dates["validation_from"], "validation_to": dates["validation_to"],
        "rating_scale": cfg["als"]["rating_scale"], "nonnegative": cfg["als"]["nonnegative"],
        "seed": cfg["als"]["seed"], "event_weights": cfg["event_weights"], "grid_runs": len(runs),
        "fit_seconds": round(fit_seconds, 1),
    }
    write_text(spark, folder + "/metadata.json", json.dumps(metadata, indent=2))
    write_text(spark, folder + "/runs.csv", to_csv(runs, run_cols))
    write_text(spark, folder + "/results.csv", to_csv(results, res_cols))
    print("\nsaved model %s to %s (ALSModel + metadata.json, runs.csv, results.csv)" % (version, folder))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
