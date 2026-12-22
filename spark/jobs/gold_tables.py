"""Gold job: silver -> model inputs for the training window only (owner: Maya).

Reads /recsys/silver/events_clean, keeps only events whose event_date is inside
[--train-from, --train-to] (both inclusive) so no test-period data leaks into the model,
and writes three tables (CONTRACT.md section 3):

  /recsys/gold/user_item_interactions  user_id, product_id, weight
      weight = sum of event_weights (config/model.yml) over the user's events on the item.
  /recsys/gold/popularity              product_id, score, rank
      score = sum of event weights over all users; rank 1 = most popular.
  /recsys/gold/co_view                 product_id, other_product_id, score, rank
      score = number of sessions that viewed both products; top --co-view-top-n per product.

The training window is printed; Member 2 records the same window as train_from/train_to in
the model's metadata.json. No extra file is written into the table folders, because Spark
would try to read it as data.

Usage (inside spark-master):
  spark-submit /opt/spark-apps/gold_tables.py
  spark-submit /opt/spark-apps/gold_tables.py --train-from 2019-10-01 --train-to 2019-11-23
"""
import argparse
import sys

from datalayer_common import (DEFAULT_TRAIN_FROM, DEFAULT_TRAIN_TO, GOLD_CO_VIEW,
                              GOLD_INTERACTIONS, GOLD_POPULARITY, MODEL_CONFIG,
                              SILVER_EVENTS, get_spark, load_event_weights,
                              weight_case_sql)

INTERACTIONS_SQL = """
SELECT user_id, product_id, CAST(SUM({w}) AS DOUBLE) AS weight
FROM train_events
GROUP BY user_id, product_id
"""

POPULARITY_SQL = """
SELECT product_id, score,
       CAST(ROW_NUMBER() OVER (ORDER BY score DESC, product_id ASC) AS INT) AS rank
FROM (
  SELECT product_id, CAST(SUM({w}) AS DOUBLE) AS score
  FROM train_events
  GROUP BY product_id
) t
"""

# Distinct products viewed per session. Very long sessions (more than --max-session-items
# distinct products, usually bots or crawlers) are skipped: pairs grow with n^2.
SESSION_ITEMS_SQL = """
WITH viewed AS (
  SELECT DISTINCT user_session, product_id
  FROM train_events
  WHERE event_type = 'view'
),
sizes AS (
  SELECT user_session, COUNT(*) AS n_items FROM viewed GROUP BY user_session
)
SELECT v.user_session, v.product_id
FROM viewed v JOIN sizes s ON v.user_session = s.user_session
WHERE s.n_items BETWEEN 2 AND {max_items}
"""

CO_VIEW_SQL = """
WITH pairs AS (
  SELECT a.product_id AS product_id, b.product_id AS other_product_id,
         CAST(COUNT(*) AS DOUBLE) AS score
  FROM session_items a
  JOIN session_items b
    ON a.user_session = b.user_session AND a.product_id <> b.product_id
  GROUP BY a.product_id, b.product_id
),
ranked AS (
  SELECT product_id, other_product_id, score,
         CAST(ROW_NUMBER() OVER (PARTITION BY product_id
                                 ORDER BY score DESC, other_product_id ASC) AS INT) AS rank
  FROM pairs
)
SELECT product_id, other_product_id, score, rank
FROM ranked
WHERE rank <= {top_n}
"""


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--input", default=SILVER_EVENTS)
    p.add_argument("--train-from", default=DEFAULT_TRAIN_FROM, help="first training date, inclusive")
    p.add_argument("--train-to", default=DEFAULT_TRAIN_TO, help="last training date, inclusive")
    p.add_argument("--config", default=MODEL_CONFIG, help="model.yml with event_weights")
    p.add_argument("--co-view-top-n", type=int, default=50)
    p.add_argument("--max-session-items", type=int, default=50)
    p.add_argument("--interactions-out", default=GOLD_INTERACTIONS)
    p.add_argument("--popularity-out", default=GOLD_POPULARITY)
    p.add_argument("--co-view-out", default=GOLD_CO_VIEW)
    args = p.parse_args(argv)

    weights = load_event_weights(args.config)
    w = weight_case_sql(weights)
    print("event weights: %s" % weights)
    print("training window: %s .. %s (inclusive)" % (args.train_from, args.train_to))

    spark = get_spark("gold-tables")
    silver = spark.read.parquet(args.input)
    train = silver.where("event_date BETWEEN DATE'%s' AND DATE'%s'" % (args.train_from, args.train_to))
    train.createOrReplaceTempView("train_events")
    n_train = train.count()
    print("training events: %d" % n_train)
    if n_train == 0:
        print("FAIL: no silver events inside the training window")
        spark.stop()
        return 1

    spark.sql(INTERACTIONS_SQL.format(w=w)).write.mode("overwrite").parquet(args.interactions_out)
    spark.sql(POPULARITY_SQL.format(w=w)).write.mode("overwrite").parquet(args.popularity_out)

    spark.sql(SESSION_ITEMS_SQL.format(max_items=args.max_session_items)) \
         .createOrReplaceTempView("session_items")
    spark.sql(CO_VIEW_SQL.format(top_n=args.co_view_top_n)).write.mode("overwrite").parquet(args.co_view_out)

    for name, path in (("user_item_interactions", args.interactions_out),
                       ("popularity", args.popularity_out),
                       ("co_view", args.co_view_out)):
        df = spark.read.parquet(path)
        print("%-24s %10d rows  %s" % (name, df.count(), path))
    spark.read.parquet(args.popularity_out).orderBy("rank").show(10)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
