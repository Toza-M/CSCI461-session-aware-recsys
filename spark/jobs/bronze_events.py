"""Bronze job: raw REES46 CSV in HDFS -> Parquet, typed but NOT cleaned (owner: Maya).

Reads /recsys/raw/2019-*.csv with an explicit schema and writes /recsys/bronze/events,
partitioned by event_date (CONTRACT.md section 3). No rows are dropped or changed here:
values that do not parse become NULL and are counted later by data_quality_report.py.
Two columns are added: source_file (file name) and event_date (UTC date of event_time).

Usage (inside spark-master):
  spark-submit /opt/spark-apps/bronze_events.py
  spark-submit /opt/spark-apps/bronze_events.py --input hdfs://namenode:8020/recsys/raw/sample/sample_oct.csv
"""
import argparse
import sys

from pyspark.sql import functions as F

from datalayer_common import BRONZE_EVENTS, RAW_GLOB, REES46_SCHEMA, get_spark


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--input", default=RAW_GLOB, help="CSV file, folder or glob (default: %(default)s)")
    p.add_argument("--output", default=BRONZE_EVENTS, help="Parquet output (default: %(default)s)")
    args = p.parse_args(argv)

    spark = get_spark("bronze-events")
    raw = (spark.read
           .option("header", True)
           .option("mode", "PERMISSIVE")                        # keep every row; bad values -> NULL
           .option("timestampFormat", "yyyy-MM-dd HH:mm:ss z")  # 2019-10-01 00:00:00 UTC
           .schema(REES46_SCHEMA)
           .csv(args.input))

    bronze = (raw
              .withColumn("source_file", F.regexp_extract(F.input_file_name(), r"([^/]+)$", 1))
              .withColumn("event_date", F.to_date("event_time")))

    # One shuffle by date -> about one file per day instead of thousands of small files.
    (bronze.repartition("event_date")
           .write.mode("overwrite")
           .partitionBy("event_date")
           .parquet(args.output))

    written = spark.read.parquet(args.output)
    n = written.count()
    print("bronze rows written: %d -> %s" % (n, args.output))
    written.groupBy("source_file").count().orderBy("source_file").show(truncate=False)
    spark.stop()
    return 0 if n > 0 else 1


if __name__ == "__main__":
    sys.exit(main())
