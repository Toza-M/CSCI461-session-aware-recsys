"""Shared helpers for the batch model jobs (owner: Member 2).

Every setting comes from config/model.yml (path in $MODEL_CONFIG) and every HDFS path is relative
to $HDFS_URI (CONTRACT.md section 8), so the jobs contain no hosts, paths, dates or hyperparameters.
The jobs run inside spark-master: /opt/spark-apps/batch/<job>.py (spark/jobs/batch/ in the repo).
"""
import datetime
import os

import yaml
from pyspark.sql import SparkSession

HERE = os.path.dirname(os.path.abspath(__file__))
HDFS_URI = os.environ.get("HDFS_URI", "hdfs://namenode:8020").rstrip("/")
MODEL_CONFIG = os.environ.get("MODEL_CONFIG", "/opt/recsys/config/model.yml")
SPLITS = ("train", "validation", "test")


def load_config(path: str = MODEL_CONFIG) -> dict:
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)


def hdfs(path: str) -> str:
    """'/recsys/x' -> 'hdfs://namenode:8020/recsys/x'."""
    return HDFS_URI + path


def active_split(cfg: dict) -> dict:
    """The active set of split dates, e.g. {'name': 'sample', 'train_from': '2019-10-01', ...}."""
    name = cfg["split"]["active"]
    dates = dict(cfg["split"][name])
    dates["name"] = name
    order = [dates[k] for k in ("train_from", "train_to", "validation_from", "validation_to", "test_from", "test_to")]
    if order != sorted(order) or dates["train_to"] >= dates["validation_from"] or dates["validation_to"] >= dates["test_from"]:
        raise ValueError("split dates for %r must be in order and must not overlap: %s" % (name, dates))
    return dates


def get_spark(app_name: str) -> SparkSession:
    spark = (SparkSession.builder.appName(app_name)
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    # executors run some of our Python functions (metrics, Redis writes): ship the modules to them
    for module in ("common.py", "metrics.py"):
        if os.path.exists(os.path.join(HERE, module)):
            spark.sparkContext.addPyFile(os.path.join(HERE, module))
    return spark


def new_model_version(cfg: dict) -> str:
    """als_YYYYMMDD_HHMM from the UTC training time (CONTRACT.md section 9)."""
    return datetime.datetime.utcnow().strftime(cfg["model_version_format"])


# ---------------------------------------------------------------------------- small HDFS files

def _fs(spark, path):
    jvm = spark.sparkContext._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    return hpath.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()), hpath


def write_text(spark, path: str, text: str):
    """Write one small text file (metadata.json, runs.csv) to HDFS, replacing it."""
    fs, hpath = _fs(spark, path)
    out = fs.create(hpath, True)
    out.write(bytearray(text.encode("utf-8")))
    out.close()


def read_text(spark, path: str) -> str:
    fs, hpath = _fs(spark, path)
    stream = fs.open(hpath)
    reader = spark.sparkContext._jvm.java.io.BufferedReader(
        spark.sparkContext._jvm.java.io.InputStreamReader(stream, "UTF-8"))
    lines = []
    line = reader.readLine()
    while line is not None:
        lines.append(line)
        line = reader.readLine()
    reader.close()
    return "\n".join(lines)


def latest_model_version(spark, cfg: dict) -> str:
    """Newest als_* folder under batch.models_path (names sort by time)."""
    fs, hpath = _fs(spark, hdfs(cfg["batch"]["models_path"]))
    names = sorted(s.getPath().getName() for s in fs.listStatus(hpath) if s.getPath().getName().startswith("als_"))
    if not names:
        raise SystemExit("no model in %s: run train_als.py first" % cfg["batch"]["models_path"])
    return names[-1]


def to_csv(rows: list, columns: list) -> str:
    lines = [",".join(columns)]
    lines += [",".join(str(r[c]) for c in columns) for r in rows]
    return "\n".join(lines) + "\n"


def print_table(rows: list, columns: list):
    """Print a list of dicts as an aligned text table."""
    widths = {c: max([len(c)] + [len(_fmt(r[c])) for r in rows]) for c in columns}
    print("  ".join(c.ljust(widths[c]) for c in columns))
    for r in rows:
        print("  ".join(_fmt(r[c]).ljust(widths[c]) for c in columns))


def _fmt(v):
    return "%.4f" % v if isinstance(v, float) else str(v)
