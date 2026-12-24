"""Ranking metrics and baselines for the recommender (owner: Member 2; importable by Member 4).

Pure-Python part (no Spark needed, unit-tested in tests/test_metrics.py):
    score_user(recommended, relevant, k, seen=None) -> (hit, ndcg, top_k) or None
    summarize(per_user, catalogue_size)              -> {"users", "hit_rate", "ndcg", "coverage"}

Definitions (k = evaluation.k in config/model.yml, 10):
    relevant  = the items the user interacted with in the evaluation period
                (or only the items they purchased, for the stricter number)
    HitRate@k = share of users with at least one relevant item in their top k
    NDCG@k    = DCG / ideal DCG, binary relevance: DCG = sum over hit positions i (1-based) of 1/log2(i+1);
                the ideal DCG puts min(|relevant|, k) hits at the top, so a perfect list scores 1.0
    coverage  = distinct items recommended to all evaluated users / distinct items in the training data
    seen      = when given (evaluation.exclude_train_items: true), items the user had in training are
                removed from BOTH the recommendations and the relevant set: only "new" items count.

Spark part (pyspark imported inside the functions, so the pure part runs anywhere):
    evaluate(recs, relevant, k, catalogue_size, seen=None) -> summary dict + skipped users
    popularity_recs(fit, users, n)  /  co_view_recs(fit, session_views, users, n, per_item)
"""
import math


def score_user(recommended, relevant, k, seen=None):
    """Score one user's ranked list. recommended: item ids, best first. relevant/seen: sets of item ids.

    Returns (hit, ndcg, top_k), or None when nothing is left to find (no relevant items after removing
    seen ones): such a user cannot be scored and is reported as skipped.
    """
    relevant = set(relevant)
    if seen:
        seen = set(seen)
        recommended = [i for i in recommended if i not in seen]
        relevant = relevant - seen
    if not relevant:
        return None
    top_k = list(recommended[:k])
    dcg = sum(1.0 / math.log2(pos + 2) for pos, item in enumerate(top_k) if item in relevant)
    ideal = sum(1.0 / math.log2(pos + 2) for pos in range(min(len(relevant), k)))
    hit = 1.0 if dcg > 0 else 0.0
    return hit, dcg / ideal, top_k


def summarize(per_user, catalogue_size):
    """per_user: list of score_user results (None already removed). Averages over users."""
    n = len(per_user)
    items = set()
    for _, _, top_k in per_user:
        items.update(top_k)
    return {
        "users": n,
        "hit_rate": sum(h for h, _, _ in per_user) / n if n else 0.0,
        "ndcg": sum(g for _, g, _ in per_user) / n if n else 0.0,
        "coverage": len(items) / catalogue_size if catalogue_size else 0.0,
    }


# ------------------------------------------------------------------------------------------ Spark

def evaluate(recs, relevant, k, catalogue_size, seen=None):
    """Score ranked lists against what users really did, on Spark.

    recs:     DataFrame user_id, items (array<int>, best first): only users the model knows
    relevant: DataFrame user_id, items (array<int>): every user active in the evaluation period
    seen:     optional DataFrame user_id, items (array<int>) of training items (exclusion mode)

    Users in `relevant` without recs are cold-start users: skipped and counted, never scored as zero.
    Returns the summarize() dict plus eval_users, cold_start_users, cold_start_share, no_new_items_users.
    """
    from pyspark.sql import functions as F

    eval_users = relevant.count()
    rel = relevant.withColumnRenamed("items", "relevant")
    joined = rel.join(recs.withColumnRenamed("items", "recommended"), "user_id")
    if seen is not None:
        joined = joined.join(seen.withColumnRenamed("items", "seen"), "user_id", "left")
    else:
        joined = joined.withColumn("seen", F.lit(None).cast("array<int>"))
    known = joined.count()

    scored = joined.rdd.map(lambda r: score_user(r.recommended, r.relevant, k, r.seen)).cache()
    scorable = scored.filter(lambda s: s is not None)
    totals = scorable.map(lambda s: (s[0], s[1], 1)).fold((0.0, 0.0, 0), lambda a, b: (a[0] + b[0], a[1] + b[1], a[2] + b[2]))
    n = totals[2]
    distinct_items = scorable.flatMap(lambda s: s[2]).distinct().count()
    scored.unpersist()
    return {
        "users": n,
        "hit_rate": totals[0] / n if n else 0.0,
        "ndcg": totals[1] / n if n else 0.0,
        "coverage": distinct_items / catalogue_size if catalogue_size else 0.0,
        "eval_users": eval_users,
        "cold_start_users": eval_users - known,
        "cold_start_share": (eval_users - known) / eval_users if eval_users else 0.0,
        "no_new_items_users": known - n,
    }


def item_lists(interactions, purchased_only=False):
    """interactions (user_id, product_id, purchased) -> DataFrame user_id, items (array<int>)."""
    from pyspark.sql import functions as F

    if purchased_only:
        interactions = interactions.where(F.col("purchased"))
    return interactions.groupBy("user_id").agg(F.collect_set("product_id").alias("items"))


def popularity_recs(fit, users, n):
    """Baseline 1: the same n most popular training items (by total weight) for every user."""
    from pyspark.sql import functions as F

    top = [r.product_id for r in fit.groupBy("product_id").agg(F.sum("weight").alias("w"))
           .orderBy(F.desc("w"), "product_id").limit(n).collect()]
    return users.select("user_id").withColumn("items", F.array(*[F.lit(int(i)) for i in top]))


def co_view_recs(fit, session_views, users, n, per_item):
    """Baseline 2 (item-to-item): items viewed in the same sessions as the user's training items.

    pair score = number of training sessions in which both items were viewed; each item keeps its
    per_item best partners (like gold co_view); a user's candidate score = sum of pair scores over the
    user's training items. The user's own training items are not recommended by this baseline.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    a, b = session_views.alias("a"), session_views.alias("b")
    pairs = (a.join(b, (F.col("a.user_session") == F.col("b.user_session")) & (F.col("a.product_id") != F.col("b.product_id")))
             .groupBy(F.col("a.product_id").alias("product_id"), F.col("b.product_id").alias("other"))
             .agg(F.count("*").alias("score")))
    best = Window.partitionBy("product_id").orderBy(F.desc("score"), "other")
    pairs = pairs.withColumn("r", F.row_number().over(best)).where(F.col("r") <= per_item).drop("r")

    owned = fit.join(users.select("user_id"), "user_id").select("user_id", "product_id")
    scores = (owned.join(pairs, "product_id")
              .join(owned.withColumnRenamed("product_id", "other"), ["user_id", "other"], "left_anti")
              .groupBy("user_id", "other").agg(F.sum("score").alias("score")))
    rank = Window.partitionBy("user_id").orderBy(F.desc("score"), "other")
    lists = (scores.withColumn("r", F.row_number().over(rank)).where(F.col("r") <= n)
             .groupBy("user_id").agg(F.sort_array(F.collect_list(F.struct("r", "other"))).alias("ranked"))
             .select("user_id", F.col("ranked.other").alias("items")))
    # a user with no co-viewed items gets an empty list (scored as a miss, not skipped as cold start)
    return (users.select("user_id").join(lists, "user_id", "left")
            .withColumn("items", F.coalesce("items", F.array().cast("array<int>"))))
