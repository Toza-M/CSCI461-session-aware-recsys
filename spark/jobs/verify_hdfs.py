"""HDFS round-trip check for Spark (used by scripts/verify_hdfs.sh).

Reads a REES46-format CSV from HDFS with an explicit schema, writes it as Parquet
partitioned by event_type, reads it back, compares row counts and runs a Spark SQL
aggregation. Exits non-zero on any failure.

Usage (inside spark-master):
  spark-submit /opt/spark-apps/verify_hdfs.py <input_csv> <output_dir>
"""
import sys

from pyspark.sql import SparkSession
from pyspark.sql.types import (DoubleType, LongType, StringType, StructField,
                               StructType, TimestampType)

REES46_SCHEMA = StructType([
    StructField("event_time", TimestampType()),
    StructField("event_type", StringType()),
    StructField("product_id", LongType()),
    StructField("category_id", LongType()),
    StructField("category_code", StringType()),
    StructField("brand", StringType()),
    StructField("price", DoubleType()),
    StructField("user_id", LongType()),
    StructField("user_session", StringType()),
])


def main(src: str, dst: str) -> int:
    spark = SparkSession.builder.appName("verify-hdfs").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    failures = []

    df = (spark.read
          .option("header", True)
          .option("mode", "FAILFAST")                          # malformed row -> error, not silent nulls
          .option("timestampFormat", "yyyy-MM-dd HH:mm:ss z")  # e.g. 2019-10-01 00:00:00 UTC
          .schema(REES46_SCHEMA)
          .csv(src))
    df.printSchema()
    df.show(5, truncate=False)
    n_csv = df.count()
    bad_ts = df.filter("event_time IS NULL").count()
    print(f"CSV rows: {n_csv}, rows with unparsed event_time: {bad_ts}")
    if n_csv == 0 or bad_ts:
        print("FAIL: spark csv-read (no rows; note Spark skips files named _* or .*)")
        spark.stop()
        return 1

    df.write.mode("overwrite").partitionBy("event_type").parquet(dst)
    back = spark.read.parquet(dst)
    n_parquet = back.count()
    print(f"Parquet rows read back: {n_parquet}")
    if n_parquet != n_csv:
        failures.append("parquet-roundtrip")

    back.createOrReplaceTempView("test_events")
    by_type = spark.sql(
        "SELECT event_type, COUNT(*) AS n FROM test_events GROUP BY event_type ORDER BY n DESC")
    by_type.show()
    if sum(r["n"] for r in by_type.collect()) != n_csv:
        failures.append("spark-sql")

    spark.stop()
    for name in ("csv-read", "parquet-roundtrip", "spark-sql"):
        print(f"{'FAIL' if name in failures else 'PASS'}: spark {name}")
    return 1 if failures else 0


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    sys.exit(main(sys.argv[1], sys.argv[2]))
