# Session-aware real-time recommender (CSCI461)

A Big Data course project that recommends products to a shopper **during their current session**.
Clickstream events (`view`, `cart`, `purchase`) are replayed into Kafka. Flink keeps per-session
state and writes live recommendations to Redis. Spark trains batch models on the full history in
HDFS and writes a popularity fallback. A FastAPI service serves recommendations, and a Streamlit
dashboard shows them.

**Dataset:** e-commerce behavior logs from a multi-category online store, Oct and Nov 2019
(`2019-Oct.csv`, `2019-Nov.csv`, about 14.7 GB in total). Columns:
`event_time, event_type, product_id, category_id, category_code, brand, price, user_id, user_session`.
Put the files in `data/raw/`. That folder is git-ignored, so **never commit data**.
No full files yet? Start with the shared session-based sample. See the [data guide](docs/data-guide.md).

## Architecture

```
data/raw CSV ──► Kafka (shop-events) ──► Flink (session state) ──► Redis rec:session:{id}
      │                                                                   ▲
      └──► HDFS /recsys/{raw,bronze,silver,gold,models} ──► Spark ──► Redis popular
                                                                          │
                                         FastAPI /recommend ◄─────────────┘ ──► Streamlit
```

## Quick start

Requirements: Docker Desktop with **at least 10 GB of memory** (Settings > Resources).

```bash
docker compose up -d --build      # first build takes about 5 min (PyFlink)
docker compose ps -a              # everything Up; hdfs-init and kafka-init show Exited (0)
```

To start it layer by layer (easier to debug):

```bash
docker compose up -d namenode datanode hdfs-init
docker compose up -d kafka kafka-init redis
docker compose up -d --build flink-jobmanager flink-taskmanager
docker compose up -d --build spark-master spark-worker
docker compose up -d --build api dashboard
```

To stop it: `docker compose down`. This keeps your data.
**Don't run `docker compose down -v`.** It deletes the HDFS, Kafka and Redis volumes.

To check that HDFS works (health, folders, upload, Spark read/write): `bash scripts/verify_hdfs.sh`.
To check that Kafka works (broker, topic, key→partition order, restart): `bash scripts/verify_kafka.sh`.
To send events into Kafka: `docker compose run --rm replayer --input /data/sample/tiny.csv --mode rate --rate 100` (see the [replayer README](replayer/README.md)).

## Guides

- **[CONTRACT](docs/CONTRACT.md): the shared formats between team members (start here).**
- [Data guide](docs/data-guide.md): the REES46 dataset, column meanings, the shared sample (download, generate, validate, load into HDFS).
- [HDFS guide](docs/hdfs-guide.md): folder layout, uploading data, reading and writing from Spark, troubleshooting.
- [Data layer guide](docs/data-layer.md): bronze, silver and gold Spark jobs, cleaning rules, data quality report (`bash scripts/run_data_layer.sh sample`).
- [Kafka guide](docs/kafka-guide.md): the event contract (topic, key, JSON schema), bootstrap addresses, producing and consuming, retention.
- [Replayer](replayer/README.md): sends CSV events to Kafka as live traffic (rate, fast and realtime modes, resume after a crash).

## Services and URLs

All ports are bound to `127.0.0.1` (local development only).

| Service | Version | URL / address |
|---|---|---|
| HDFS NameNode UI | Hadoop 3.4.1 | http://localhost:9870 |
| HDFS (from containers) | | `hdfs://namenode:8020` |
| Kafka (from containers) | 3.9.0, KRaft | `kafka:9092` |
| Kafka (from your laptop) | | `127.0.0.1:9094` (not `localhost`, see the [Kafka guide](docs/kafka-guide.md#bootstrap-addresses)) |
| Kafka topic | | `shop-events`, 4 partitions, 7-day retention |
| Redis | 7.4 | `localhost:6379` |
| Flink UI | 1.20.0 + PyFlink | http://localhost:8081 (1 TaskManager, 4 slots) |
| Spark master UI | 3.5.3 | http://localhost:8080 (worker UI on 8082, driver UI on 4040) |
| API | FastAPI | http://localhost:8000/health, http://localhost:8000/docs |
| Dashboard | Streamlit | http://localhost:8501 |

## Repository layout

```
api/          FastAPI serving app (reads Redis)
replayer/     CSV -> Kafka replayer (compose profile "replay": docker compose run --rm replayer ...)
dashboard/    Streamlit app (calls the API)
flink/        Flink image (PyFlink + Kafka connector); put streaming jobs in flink/jobs/
spark/        Spark image (numpy, pandas, pyarrow, redis); put batch jobs in spark/jobs/
config/       Hadoop and Spark config (core-site.xml, hdfs-site.xml, spark-defaults.conf)
scripts/      helper scripts (verify_hdfs.sh, verify_kafka.sh, kafka_smoke_test.py,
              make_sample.py, validate_sample.py)
docs/         guides for teammates
data/         local datasets (git-ignored); data/raw is mounted read-only in the namenode at /ingest
              and data/ in Spark at /local-data. Only data/sample/tiny.csv is committed.
```

## Shared contracts

**[docs/CONTRACT.md](docs/CONTRACT.md) is the single source of truth** for every format the team
hands over: the Kafka event, HDFS tables, event weights, Redis keys, the API response, ports and
environment variables. Machine-readable schemas are in `contracts/`, and the shared tunable values
are in `config/model.yml`. Check them with `python scripts/validate_contract.py` (needs
`requirements-dev.txt` in a virtualenv). In short:

- **Kafka topic** `shop-events`: one JSON event per message, keyed by `user_session`.
- **HDFS**: `/recsys/{raw,bronze,silver,gold,models}`, with the proposed table names in CONTRACT.md section 3.
- **Redis**: `cand:user:{user_id}`, `cand:item:{product_id}`, `popular` (sorted sets, batch) and
  `rec:session:{session_id}` (JSON snapshot with a 30-minute TTL, written by Flink).
- **Delay** = `written_at − last_sent_at` of a `rec:session:*` snapshot, in milliseconds.

## Useful commands

```bash
# HDFS
docker compose exec namenode hdfs dfs -ls /recsys

# Kafka: list topics, then read messages
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic shop-events --from-beginning --max-messages 5

# Redis
docker compose exec redis redis-cli ping

# Spark shell (uses the cluster at spark://spark-master:7077)
docker compose exec spark-master /opt/spark/bin/spark-shell
docker compose exec spark-master /opt/spark/bin/pyspark

# Submit a PySpark job placed in spark/jobs/
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark-apps/<job>.py

# Submit a PyFlink job placed in flink/jobs/
docker compose exec flink-jobmanager flink run -py /opt/flink/jobs/<job>.py
```

> **Windows and Git Bash:** add `MSYS_NO_PATHCONV=1` before `docker compose exec ...`. Otherwise
> paths like `/opt/kafka/...` are rewritten into Windows paths and the command fails.
> PowerShell doesn't have this problem.
