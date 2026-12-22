"""Shared helpers for the HDFS data layer jobs (owner: Maya).

Used by bronze_events.py, silver_events.py, gold_tables.py, data_quality_report.py and
sql_analysis.py. Spark adds the folder of the submitted script to sys.path, so the jobs can
`import datalayer_common` when it sits next to them in spark/jobs/ (/opt/spark-apps/).
Only the driver imports it (the jobs use no Python UDFs), so no --py-files is needed.

Paths, columns and rules follow docs/CONTRACT.md section 3. Python 3.8 compatible
(the Spark image runs Python 3.8).
"""
import os
from typing import Dict

from pyspark.sql import SparkSession
from pyspark.sql.types import (DoubleType, LongType, StringType, StructField,
                               StructType, TimestampType)

HDFS_URI = os.environ.get("HDFS_URI", "hdfs://namenode:8020").rstrip("/")
MODEL_CONFIG = os.environ.get("MODEL_CONFIG", "/opt/recsys/config/model.yml")

RAW_GLOB = HDFS_URI + "/recsys/raw/2019-*.csv"
BRONZE_EVENTS = HDFS_URI + "/recsys/bronze/events"
SILVER_EVENTS = HDFS_URI + "/recsys/silver/events_clean"
GOLD_INTERACTIONS = HDFS_URI + "/recsys/gold/user_item_interactions"
GOLD_POPULARITY = HDFS_URI + "/recsys/gold/popularity"
GOLD_CO_VIEW = HDFS_URI + "/recsys/gold/co_view"

# Training window (CONTRACT.md open question Q4): train on 2019-10-01 .. 2019-11-23 inclusive,
# test/replay on 2019-11-24 .. 2019-11-30. Gold tables only ever see the training window.
DEFAULT_TRAIN_FROM = "2019-10-01"
DEFAULT_TRAIN_TO = "2019-11-23"

VALID_EVENT_TYPES = ("view", "cart", "purchase")

# The 9 REES46 columns, in file order. category_id has 19 digits -> LongType.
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


def get_spark(app_name: str) -> SparkSession:
    spark = (SparkSession.builder.appName(app_name)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.sources.partitionOverwriteMode", "static")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def load_event_weights(path: str = MODEL_CONFIG) -> Dict[str, float]:
    """Read event_weights from config/model.yml (never hard-code them, CONTRACT.md section 4).

    Uses PyYAML when installed; otherwise parses the simple `event_weights:` block by hand,
    because the Spark image does not ship PyYAML.
    """
    with open(path, encoding="utf-8") as f:
        text = f.read()
    try:
        import yaml  # type: ignore
        weights = yaml.safe_load(text)["event_weights"]
    except ImportError:
        weights = {}
        in_block = False
        for line in text.splitlines():
            stripped = line.split("#", 1)[0].rstrip()
            if not stripped:
                continue
            if stripped == "event_weights:":
                in_block = True
                continue
            if in_block:
                if not line.startswith((" ", "\t")):
                    break
                key, _, value = stripped.strip().partition(":")
                weights[key.strip()] = value.strip()
    weights = {k: float(v) for k, v in weights.items()}
    missing = set(VALID_EVENT_TYPES) - set(weights)
    if missing:
        raise ValueError("event_weights in %s is missing %s" % (path, sorted(missing)))
    return weights


def weight_case_sql(weights: Dict[str, float], column: str = "event_type") -> str:
    """SQL CASE expression mapping event_type to its weight, built from model.yml."""
    whens = " ".join("WHEN '%s' THEN %r" % (t, float(weights[t])) for t in VALID_EVENT_TYPES)
    return "CASE %s %s ELSE 0.0 END" % (column, whens)


def to_markdown(df, limit: int = 50) -> str:
    """Render the first `limit` rows of a Spark DataFrame as a Markdown table."""
    rows = df.limit(limit).collect()
    cols = df.columns

    def fmt(v):
        if v is None:
            return ""
        if isinstance(v, float):
            return "{:.4f}".format(v).rstrip("0").rstrip(".")
        return str(v).replace("|", "\\|")

    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    lines += ["| " + " | ".join(fmt(r[c]) for c in cols) + " |" for r in rows]
    return "\n".join(lines)


def path_exists(spark: SparkSession, path: str) -> bool:
    """True if `path` exists on its file system (HDFS or local)."""
    jvm = spark.sparkContext._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    fs = hpath.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    return fs.exists(hpath)
