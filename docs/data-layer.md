# Data layer guide: bronze, silver and gold (owner: Maya)

This is the batch data layer in HDFS. It turns the raw REES46 CSV files into clean Parquet
tables and the training-period gold tables used by the ALS model (Member 2) and the Redis
loader. Table names, columns and paths follow [CONTRACT.md](CONTRACT.md) section 3.

```text
/recsys/raw/*.csv ─► bronze_events.py ─► /recsys/bronze/events          (typed, not cleaned)
                     silver_events.py ─► /recsys/silver/events_clean    (cleaned, Spark SQL)
                     gold_tables.py   ─► /recsys/gold/user_item_interactions
                                         /recsys/gold/popularity
                                         /recsys/gold/co_view            (training window only)
                     data_quality_report.py ─► docs/data-quality-report.md
                     sql_analysis.py        ─► docs/sql-analysis.md
```

All jobs are in `spark/jobs/` (inside the containers: `/opt/spark-apps/`). They share
`datalayer_common.py` (schema, paths, the `model.yml` reader).

## Run everything

Start the stack (`docker compose up -d`), then from the project folder:

```bash
bash scripts/run_data_layer.sh tiny     # quick test on the committed tiny.csv (about a minute)
bash scripts/run_data_layer.sh sample   # 1% October sample, data/sample/sample_oct.csv
bash scripts/run_data_layer.sh full     # 2019-Oct.csv and 2019-Nov.csv from data/raw/
```

Each step overwrites its output, so re-running is safe. On Windows, run it from Git Bash.

Run one job by hand:

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark-apps/bronze_events.py
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark-apps/silver_events.py
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark-apps/gold_tables.py --train-from 2019-10-01 --train-to 2019-11-23
```

Every job has `--help`.

## Tables

| Table | Partitioned by | Columns |
|---|---|---|
| `/recsys/bronze/events` | `event_date` | 9 REES46 columns (typed), `source_file`, `event_date` |
| `/recsys/silver/events_clean` | `event_date` | 9 REES46 columns (cleaned), `event_date` |
| `/recsys/gold/user_item_interactions` | – | `user_id`, `product_id`, `weight` = sum of event weights |
| `/recsys/gold/popularity` | – | `product_id`, `score` = sum of event weights, `rank` (1 = most popular) |
| `/recsys/gold/co_view` | – | `product_id`, `other_product_id`, `score` = sessions that viewed both, `rank` 1..50 |

Event weights come only from `config/model.yml` (`event_weights`), never from code.

## Bronze: no cleaning

Bronze reads the CSV with an explicit schema in `PERMISSIVE` mode, so **no row is dropped**.
A value that does not parse becomes NULL, and the data quality report counts it.

## Silver: cleaning rules (answer to CONTRACT.md Q5)

Flink (Member 3) applies the same rules to live events, and we check both on one shared sample.

1. `event_time`, `event_type`, `product_id`, `user_id` and `user_session` must be present.
2. `event_type` (trimmed, lower case) must be `view`, `cart` or `purchase`.
3. `user_session` must not be empty.
4. `price` must be present and `>= 0`. **Price 0 is kept**, because a view is still a signal
   (the Kafka event schema also allows `price` 0). Negative prices are dropped.
5. Empty `category_code` and `brand` become NULL, and `brand` is lower case. A missing
   category or brand is **not** a reason to drop a row.
6. Exact duplicate rows are kept once.

## Gold: training window only (no data leakage)

`gold_tables.py` uses only silver events with `event_date` from `--train-from` to `--train-to`
(both inclusive; default 2019-10-01 to 2019-11-23, CONTRACT.md Q4). The test week
2019-11-24 to 2019-11-30 is what the replayer sends, so it never reaches the gold tables.
Member 2 writes the same window into the model's `metadata.json`.

For `co_view`, only `view` events count, and sessions with more than 50 distinct products
(`--max-session-items`, usually bots) are skipped, because pairs grow with n².

## Test locally without Docker

You can run the jobs with a local PySpark 3.5 (Python 3.8 to 3.11, Java 17) on the tiny
sample. Point `HDFS_URI` to a local folder:

```bash
cd spark/jobs
export HDFS_URI=file:///tmp/recsys MODEL_CONFIG=../../config/model.yml
python bronze_events.py --input ../../data/sample/tiny.csv
python silver_events.py && python gold_tables.py
python data_quality_report.py > /tmp/dq.md
```
