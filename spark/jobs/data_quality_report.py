"""Data quality report for the bronze, silver and gold layers (owner: Maya).

Prints a Markdown report to stdout: row counts per layer and source file, missing values per
column, rows each silver rule removes, exact duplicates, price checks, event-type shares,
date coverage, session sizes and gold table sizes. Spark's own log goes to stderr, so the
report can be redirected straight into a file in the repository.

Usage (from the project folder on your laptop):
  docker compose exec -T spark-master /opt/spark/bin/spark-submit \
      /opt/spark-apps/data_quality_report.py > docs/data-quality-report.md
"""
import argparse
import datetime
import sys

from datalayer_common import (BRONZE_EVENTS, DEFAULT_TRAIN_FROM, DEFAULT_TRAIN_TO,
                              GOLD_CO_VIEW, GOLD_INTERACTIONS, GOLD_POPULARITY,
                              SILVER_EVENTS, get_spark, path_exists, to_markdown)

# ONE pass over bronze computes every missing-value count and every rule count.
# (A row can break several rules, so per-rule counts can add up to more than rows removed.)
RULES = [
    ("missing event_time (unparsed)", "event_time IS NULL"),
    ("event_type not view/cart/purchase",
     "event_type IS NULL OR lower(trim(event_type)) NOT IN ('view','cart','purchase')"),
    ("missing product_id", "product_id IS NULL"),
    ("missing user_id", "user_id IS NULL"),
    ("missing or empty user_session", "user_session IS NULL OR trim(user_session) = ''"),
    ("missing price", "price IS NULL"),
    ("negative price", "price < 0"),
]

BRONZE_COLUMNS = ["event_time", "event_type", "product_id", "category_id", "category_code",
                  "brand", "price", "user_id", "user_session"]


def section(title: str) -> None:
    print("\n## %s\n" % title)
    progress(title)


def progress(msg: str) -> None:
    """Show progress on the screen (stderr), while the report itself goes to stdout."""
    print("[report %s] %s" % (datetime.datetime.utcnow().strftime("%H:%M:%S"), msg),
          file=sys.stderr, flush=True)


def md_table(header, rows) -> str:
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    lines += ["| " + " | ".join(str(v) for v in r) + " |" for r in rows]
    return "\n".join(lines)


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--bronze", default=BRONZE_EVENTS)
    p.add_argument("--silver", default=SILVER_EVENTS)
    p.add_argument("--interactions", default=GOLD_INTERACTIONS)
    p.add_argument("--popularity", default=GOLD_POPULARITY)
    p.add_argument("--co-view", default=GOLD_CO_VIEW)
    args = p.parse_args(argv)

    spark = get_spark("data-quality-report")
    spark.sparkContext.setLogLevel("ERROR")
    bronze = spark.read.parquet(args.bronze)
    silver = spark.read.parquet(args.silver)
    bronze.createOrReplaceTempView("bronze")
    silver.createOrReplaceTempView("silver")

    progress("pass over bronze: row counts, missing values, rule checks")
    exprs = ["COUNT(*) AS n_rows"]
    exprs += ["COUNT_IF({c} IS NULL OR trim(CAST({c} AS STRING)) = '') AS miss_{c}".format(c=c)
              for c in BRONZE_COLUMNS]
    exprs += ["COUNT_IF(%s) AS rule_%d" % (cond, i) for i, (_, cond) in enumerate(RULES)]
    b = spark.sql("SELECT %s FROM bronze" % ", ".join(exprs)).first()
    n_bronze = b["n_rows"]
    progress("count silver")
    n_silver = silver.count()
    progress("exact duplicates in bronze")
    n_dupes = spark.sql("""
        SELECT COALESCE(SUM(n - 1), 0) AS d FROM (
          SELECT COUNT(*) AS n FROM bronze
          GROUP BY event_time, event_type, product_id, category_id, category_code, brand,
                   price, user_id, user_session
          HAVING COUNT(*) > 1) t""").first()["d"]

    print("# Data quality report")
    print()
    print("Generated %s UTC by `spark/jobs/data_quality_report.py`. Bronze: `%s`. Silver: `%s`."
          % (datetime.datetime.utcnow().strftime("%Y-%m-%d %H:%M"), args.bronze, args.silver))

    section("1. Row counts")
    print("| Layer | Rows |\n|---|---|")
    print("| bronze | %d |" % n_bronze)
    print("| silver | %d |" % n_silver)
    print("| removed by cleaning | %d (%.3f%%) |" % (n_bronze - n_silver, 100.0 * (n_bronze - n_silver) / max(n_bronze, 1)))
    print("| of which exact duplicates | %d |" % n_dupes)
    print()
    print(to_markdown(spark.sql(
        "SELECT source_file, COUNT(*) AS n_rows, MIN(event_time) AS first_event, MAX(event_time) AS last_event "
        "FROM bronze GROUP BY source_file ORDER BY source_file")))

    section("2. Missing values in bronze")
    print("`category_code` and `brand` are often empty in REES46 (about 32% and 14%). That is "
          "expected: they stay NULL in silver and rows are not removed for it.\n")
    print(md_table(["column_name", "n_missing", "pct_missing"],
                   [(c, b["miss_" + c], "%.3f" % (100.0 * b["miss_" + c] / max(n_bronze, 1)))
                    for c in BRONZE_COLUMNS]))

    section("3. Rows that break a silver rule (counted on bronze)")
    print("A row can break several rules, so these can add up to more than the rows removed.\n")
    print(md_table(["rule", "n_rows"], [(name, b["rule_%d" % i]) for i, (name, _) in enumerate(RULES)]))

    section("4. Price")
    print(to_markdown(spark.sql("""
        SELECT MIN(price) AS min_price, ROUND(PERCENTILE_APPROX(price, 0.5), 2) AS median_price,
               ROUND(AVG(price), 2) AS avg_price, MAX(price) AS max_price,
               COUNT_IF(price = 0) AS n_price_zero
        FROM silver""")))
    print("\nPrice 0 is kept in silver (see the cleaning rules in `silver_events.py`).")

    section("5. Event types in silver")
    print(to_markdown(spark.sql("""
        SELECT event_type, COUNT(*) AS n_events,
               ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 3) AS pct
        FROM silver GROUP BY event_type ORDER BY n_events DESC""")))

    section("6. Coverage")
    print(to_markdown(spark.sql("""
        SELECT MIN(event_date) AS first_date, MAX(event_date) AS last_date,
               APPROX_COUNT_DISTINCT(event_date) AS n_days,
               APPROX_COUNT_DISTINCT(user_id) AS approx_users,
               APPROX_COUNT_DISTINCT(user_session) AS approx_sessions,
               APPROX_COUNT_DISTINCT(product_id) AS approx_products,
               APPROX_COUNT_DISTINCT(category_id) AS approx_categories,
               APPROX_COUNT_DISTINCT(brand) AS approx_brands
        FROM silver""")))
    print("\n`approx_*` columns use Spark's APPROX_COUNT_DISTINCT (HyperLogLog, about 5% error at most, "
          "usually much less), because exact distinct counts on 110M rows are very slow here. "
          "The exact session count is in section 7.")
    print()
    print(to_markdown(spark.sql("""
        SELECT CASE WHEN event_date < DATE'{tf}' THEN 'before training'
                    WHEN event_date <= DATE'{tt}' THEN 'training ({tf} .. {tt})'
                    ELSE 'test (after {tt})' END AS period,
               COUNT(*) AS n_events, APPROX_COUNT_DISTINCT(user_session) AS approx_sessions
        FROM silver GROUP BY 1 ORDER BY 1""".format(tf=DEFAULT_TRAIN_FROM, tt=DEFAULT_TRAIN_TO))))

    section("7. Sessions")
    print(to_markdown(spark.sql("""
        WITH s AS (
          SELECT user_session, COUNT(*) AS n_events, CASE WHEN MIN(user_id) <> MAX(user_id) THEN 1 ELSE 0 END AS several_users,
                 (unix_timestamp(MAX(event_time)) - unix_timestamp(MIN(event_time))) / 60.0 AS minutes
          FROM silver GROUP BY user_session)
        SELECT COUNT(*) AS n_sessions,
               PERCENTILE_APPROX(n_events, 0.5) AS median_events,
               PERCENTILE_APPROX(n_events, 0.95) AS p95_events,
               MAX(n_events) AS max_events,
               ROUND(PERCENTILE_APPROX(minutes, 0.5), 1) AS median_minutes,
               COUNT_IF(n_events = 1) AS n_single_event_sessions,
               SUM(several_users) AS n_sessions_with_several_users
        FROM s""")))

    section("8. Gold tables")
    rows = []
    for name, path in (("user_item_interactions", args.interactions),
                       ("popularity", args.popularity),
                       ("co_view", args.co_view)):
        n = spark.read.parquet(path).count() if path_exists(spark, path) else None
        rows.append("| %s | %s | `%s` |" % (name, "not built yet" if n is None else n, path))
    print("| Table | Rows | Path |\n|---|---|---|")
    print("\n".join(rows))

    progress("done")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
