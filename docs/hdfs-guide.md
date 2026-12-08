# HDFS guide for the team

HDFS is the project's shared storage. Spark jobs read from and write to it, and so does the
SQL layer. It runs inside the Docker Compose stack: one NameNode and one DataNode,
replication factor 1.

| What | Value |
|---|---|
| HDFS address (from any container) | `hdfs://namenode:8020` |
| NameNode UI | http://localhost:9870 (Datanodes tab, plus *Utilities > Browse the file system*) |
| DataNode UI | http://localhost:9864 |
| Spark master UI | http://localhost:8080 |
| Your local files, inside the namenode | `./data/raw` → `/ingest` (read-only) |

## Folder layout

`hdfs-init` creates these folders on every start. Anyone can write to them (permissions are
off for local development).

| Folder | What goes here | Written by |
|---|---|---|
| `/recsys/raw` | Original CSVs, exactly as downloaded (`2019-Oct.csv`, `2019-Nov.csv`). Never modify them. | Manual upload |
| `/recsys/bronze` | Raw data converted to Parquet with an explicit schema, no cleaning yet | Spark ingest job |
| `/recsys/silver` | Cleaned data: valid types, duplicates and bad rows removed, sessions built | Spark/SQL |
| `/recsys/gold` | Tables ready for features and models (user–item interactions, popularity, aggregates) | Spark/SQL |
| `/recsys/models` | Trained models (for example ALS) and their metadata | Spark ML |

The table names, columns and partitioning inside these folders (`bronze/events`,
`silver/events_clean`, `gold/user_item_interactions`, `gold/popularity`, `gold/co_view`,
`models/als/<model_version>/`) are defined in section 3 of [CONTRACT.md](CONTRACT.md).

Name output folders after the dataset, for example `/recsys/silver/events_clean`, and don't start
names with `_` or `.`. **Spark and Hadoop treat those files as hidden and skip them.**

## Upload a file

Put the file in `./data/raw/` on your laptop (git-ignores it), then:

```bash
docker compose exec namenode hdfs dfs -put -f /ingest/2019-Oct.csv /recsys/raw/
docker compose exec namenode hdfs dfs -ls -h /recsys/raw
```

The full files are large (about 5.7 GB and 9 GB), so each upload takes a few minutes.

Other useful commands:

```bash
docker compose exec namenode hdfs dfs -head /recsys/raw/2019-Oct.csv     # first 1 KB
docker compose exec namenode hdfs dfs -du -h /recsys                     # size per folder
docker compose exec namenode hdfs dfs -rm -r -skipTrash /recsys/silver/old_output
docker compose exec namenode hdfs fsck /recsys -files -blocks            # health of files
```

## Read and write from Spark

Put job files in `spark/jobs/` on your laptop. They show up in `spark-master` at
`/opt/spark-apps/`. Run them with:

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark-apps/my_job.py
```

For interactive work, use `docker compose exec spark-master /opt/spark/bin/pyspark`.
`fs.defaultFS` is already set to `hdfs://namenode:8020`, so `/recsys/...` works too, but
writing the full URI makes it clear where the data lives.

```python
from pyspark.sql import SparkSession
from pyspark.sql.types import (StructType, StructField, StringType, LongType,
                               DoubleType, TimestampType)

spark = SparkSession.builder.appName("my-job").getOrCreate()

schema = StructType([
    StructField("event_time", TimestampType()),
    StructField("event_type", StringType()),
    StructField("product_id", LongType()),
    StructField("category_id", LongType()),      # 19 digits: needs LongType, not int
    StructField("category_code", StringType()),
    StructField("brand", StringType()),
    StructField("price", DoubleType()),
    StructField("user_id", LongType()),
    StructField("user_session", StringType()),
])

# Read the raw CSV (an explicit schema is much faster than inferSchema on 14 GB)
events = (spark.read
          .option("header", True)
          .option("timestampFormat", "yyyy-MM-dd HH:mm:ss z")   # "2019-10-01 00:00:00 UTC"
          .schema(schema)
          .csv("hdfs://namenode:8020/recsys/raw/2019-Oct.csv"))

# Write Parquet to bronze
(events.write.mode("overwrite")
       .partitionBy("event_type")
       .parquet("hdfs://namenode:8020/recsys/bronze/events"))

# Read it back and query it with SQL
bronze = spark.read.parquet("hdfs://namenode:8020/recsys/bronze/events")
bronze.createOrReplaceTempView("events")
spark.sql("SELECT event_type, COUNT(*) AS n FROM events GROUP BY event_type").show()
```

[spark/jobs/verify_hdfs.py](../spark/jobs/verify_hdfs.py) is a complete working example of
this read, write and SQL flow.

## Check that HDFS works

```bash
bash scripts/verify_hdfs.sh
```

It checks health, the folder layout, an upload, and a Spark read, write and SQL round trip,
then prints PASS or FAIL for each check. The exit code is 0 only if everything passed. It
cleans up after itself, so you can run it any time.

> **Windows:** run it from Git Bash. The script handles the Git Bash path problem itself. If
> you type `docker compose exec ...` commands by hand in Git Bash, put `MSYS_NO_PATHCONV=1`
> before them.

## ⚠️ Don't delete the volumes

```bash
docker compose down        # OK: stops containers, HDFS data is kept
docker compose restart namenode datanode   # OK: data is kept
docker compose down -v     # NO: deletes the namenode-data and datanode-data volumes = ALL HDFS data
```

HDFS data lives in the Docker volumes `recsys_namenode-data` and `recsys_datanode-data`. If they
are wiped, every file under `/recsys` is gone and you have to upload and process the data again.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `Name node is in safe mode` | Wait about 30 s after startup, or run `docker compose exec namenode hdfs dfsadmin -safemode wait` |
| `Connection refused` to `namenode:8020` | Run `docker compose ps namenode datanode`. Both must be Up (healthy). |
| Spark reads 0 rows | Check the path, and make sure the file name doesn't start with `_` or `.` |
| `/ingest` is empty | The file must be in `./data/raw/` on your laptop, not in `./data/` |
