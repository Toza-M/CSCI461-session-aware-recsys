"""Silver job: bronze -> clean, typed events with Spark SQL (owner: Maya).

Reads /recsys/bronze/events and writes /recsys/silver/events_clean, partitioned by
event_date (CONTRACT.md section 3). Same columns as bronze minus source_file.

Cleaning rules (answer to CONTRACT.md open question Q5). Flink (Member 3) must apply the
same rules to live events, checked on one shared sample:
  1. event_time, event_type, product_id, user_id and user_session must be present.
  2. event_type (trimmed, lower case) must be view, cart or purchase.
  3. user_session must not be empty after trimming.
  4. price must be present and >= 0. Price 0 is KEPT (a view of a free/unpriced item is still
     a signal); negative prices are dropped. category_id may be NULL.
  5. Empty category_code / brand become NULL; brand is lower-cased.
  6. Exact duplicate rows (every column equal) are kept once.

Usage (inside spark-master):
  spark-submit /opt/spark-apps/silver_events.py
"""
import argparse
import sys

from datalayer_common import BRONZE_EVENTS, SILVER_EVENTS, get_spark

SILVER_SQL = """
WITH typed AS (
  SELECT
    event_time,
    lower(trim(event_type))                 AS event_type,
    product_id,
    category_id,
    nullif(trim(category_code), '')         AS category_code,
    nullif(lower(trim(brand)), '')          AS brand,
    price,
    user_id,
    trim(user_session)                      AS user_session,
    to_date(event_time)                     AS event_date
  FROM bronze
)
SELECT DISTINCT
  event_time, event_type, product_id, category_id, category_code, brand,
  price, user_id, user_session, event_date
FROM typed
WHERE event_time   IS NOT NULL
  AND event_type   IN ('view', 'cart', 'purchase')
  AND product_id   IS NOT NULL
  AND user_id      IS NOT NULL
  AND user_session IS NOT NULL AND user_session <> ''
  AND price        IS NOT NULL AND price >= 0
"""


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--input", default=BRONZE_EVENTS)
    p.add_argument("--output", default=SILVER_EVENTS)
    args = p.parse_args(argv)

    spark = get_spark("silver-events")
    bronze = spark.read.parquet(args.input)
    bronze.createOrReplaceTempView("bronze")

    silver = spark.sql(SILVER_SQL)
    (silver.repartition("event_date")
           .write.mode("overwrite")
           .partitionBy("event_date")
           .parquet(args.output))

    n_in = bronze.count()
    n_out = spark.read.parquet(args.output).count()
    print("bronze rows: %d, silver rows: %d, removed: %d (%.3f%%)"
          % (n_in, n_out, n_in - n_out, 100.0 * (n_in - n_out) / max(n_in, 1)))
    spark.stop()
    return 0 if n_out > 0 else 1


if __name__ == "__main__":
    sys.exit(main())
