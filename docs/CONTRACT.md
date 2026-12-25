# CONTRACT: formats the team hands to each other

**Contract version 0.3 (2026-12-25). Status: draft.** This file is the single source of truth.

> **Change in 0.3 (additive, nothing removed):** every API item now also carries `name`, `brand`,
> `category` and `price` next to `product_id` and `score` (section 6), and there is a new gold
> table `/recsys/gold/product_meta` (section 3). REES46 has **no product name column**, so `name`
> is a label built from brand, category and price, e.g. `"Samsung · smartphone · $345"`. Clients
> that read only `product_id` and `score` keep working.
If code and this file disagree, this file wins until a PR changes it (see section 9).
Machine-readable schemas are in [`contracts/`](../contracts/), and shared tunable values are in
[`config/model.yml`](../config/model.yml). Check everything with
`python scripts/validate_contract.py` (see [Validation](#validation)).

Items marked **PROPOSED** still need their owner's confirmation. The other items are already
implemented and tested (Tasks 1–5).

| Member | Owns |
|---|---|
| Maya | HDFS data layer and SQL (bronze, silver and gold tables) |
| Member 1 | Infrastructure, Kafka, replayer |
| Member 2 | ALS model, candidate generation, Redis batch loader, `config/model.yml` |
| Member 3 | Flink streaming job (session state, `rec:session:*`) |
| Member 4 | FastAPI, Streamlit dashboard, evaluation (delay and accuracy) |

**Terms:** `session_id` always means the REES46 `user_session` value. `product_id` and `user_id`
are 64-bit integers everywhere. All times are UTC.

## 1. Overview

```text
 STREAM (live)                                                              SERVE
 data/raw CSV ─► replayer ─► Kafka shop-events ─► Flink ─► Redis rec:session:{id} ─► API ─► dashboard
 (Member 1)      (Member 1)  (Member 1)           (Member 3)        ▲                (Member 4) (Member 4)
                                                     │ reads        │ reads
 BATCH                                               ▼              │
 data/raw CSV ─► HDFS raw ─► Spark: bronze ─► silver ─► gold ─► ALS ─► Redis cand:user:*, cand:item:*, popular
                 (Member 1)  (Maya)                            (Member 2)  (Member 2 loader)
```

- The replayer turns CSV rows into Kafka events (section 2).
- Flink keeps per-session state, reads the batch candidates from Redis, scores them with the
  weights in `config/model.yml`, and writes one snapshot per session (section 5).
- Spark builds the HDFS tables (section 3) and the ALS model, and a loader writes the candidate
  keys (section 5).
- The API reads Redis and falls back to `popular` (section 6).

## 2. Kafka event

**Owner:** Member 1 (replayer). **Consumer:** Member 3 (Flink). **Status:** implemented and
tested. **Schema:** [`contracts/event.schema.json`](../contracts/event.schema.json).

| | |
|---|---|
| Topic | `shop-events` (created by `kafka-init`) |
| Partitions | 4, replication factor 1 |
| Key | `user_session`, UTF-8. All events of a session go to one partition, in order. |
| Value | Compact UTF-8 JSON, exactly the 12 fields below (no extra fields) |
| Record timestamp | Default (send time). Never `event_time`, because retention would delete the messages. |
| Retention | 7 days (`retention.ms=604800000`) |

| Field | JSON type | Rule |
|---|---|---|
| `event_id` | string | `<source file name without .csv/.csv.gz>:<data row number>`, row 1 = first row after the header, for example `tiny:56`. **Stable per source row:** a re-sent row has the same id, so Flink de-duplicates on it. Not comparable across different source files. |
| `event_time` | string | Original REES46 value, `YYYY-MM-DD HH:MM:SS UTC` |
| `event_ts` | integer | `event_time` as epoch **milliseconds** (UTC). Use it for event time and watermarks. |
| `event_type` | string | `view`, `cart` or `purchase` |
| `product_id` | integer | |
| `category_id` | integer | 19 digits: 64-bit integer (`BIGINT`/`long`), never a float |
| `category_code` | string or `null` | `null` when empty in the CSV (about 32% of rows) |
| `brand` | string or `null` | `null` when empty in the CSV (about 14% of rows) |
| `price` | number | |
| `user_id` | integer | |
| `user_session` | string | Non-empty. Rows with an empty session are not sent. |
| `sent_at` | integer | Epoch **milliseconds**, set by the replayer immediately before sending |

A real message (key `e4186a81-a39a-4bea-9ab6-ca5476dd4cc6`), also in
[`contracts/examples/event.valid.json`](../contracts/examples/event.valid.json):

```json
{"event_id":"tiny:56","event_time":"2019-10-01 20:58:28 UTC","event_ts":1569963508000,"event_type":"view","product_id":12800524,"category_id":2053013552788144369,"category_code":null,"brand":null,"price":6.97,"user_id":520206624,"user_session":"e4186a81-a39a-4bea-9ab6-ca5476dd4cc6","sent_at":1796698637068}
```

Details, CLI usage and the Flink SQL table: [kafka-guide.md](kafka-guide.md) and
[replayer/README.md](../replayer/README.md).

## 3. HDFS layout

**Owner:** Maya (except `raw`, which is Member 1, and `models`, which is Member 2). **Base URI:**
`hdfs://namenode:8020` (env `HDFS_URI`). **Format:** Parquet (Snappy) for everything except `raw`.
Timestamps are Spark `TIMESTAMP` in UTC (`spark.sql.session.timeZone=UTC` is already set). Folder
names are snake_case and never start with `_` or `.` (Spark skips those as hidden).

| Path | Format | Partitioned by | Columns (type) | Written by | Read by | Status |
|---|---|---|---|---|---|---|
| `/recsys/raw/2019-Oct.csv`, `/recsys/raw/2019-Nov.csv` | CSV with header | – | The 9 REES46 columns as text | Member 1 (upload) | Maya | in use |
| `/recsys/raw/sample/sample_oct.csv` | CSV with header | – | Same as above (1% of October sessions) | Member 1 | everyone (development) | in use |
| `/recsys/bronze/events` | Parquet | `event_date` | `event_time` timestamp, `event_type` string, `product_id` bigint, `category_id` bigint, `category_code` string (null), `brand` string (null), `price` double, `user_id` bigint, `user_session` string, `source_file` string, `event_date` date | Maya | Maya | **confirmed by Maya, implemented** (`spark/jobs/bronze_events.py`) |
| `/recsys/silver/events_clean` | Parquet | `event_date` | Same columns as bronze minus `source_file`. Rows without `user_session` and exact duplicates are removed. | Maya | Member 2, Maya (SQL) | **confirmed by Maya, implemented** (`spark/jobs/silver_events.py`, rules in [data-layer.md](data-layer.md)) |
| `/recsys/gold/user_item_interactions` | Parquet | – | `user_id` bigint, `product_id` bigint, `weight` double (sum of `event_weights` from `config/model.yml` over the training window) | Maya | Member 2 (ALS) | **confirmed by Maya, implemented** (`spark/jobs/gold_tables.py`) |
| `/recsys/gold/popularity` | Parquet | – | `product_id` bigint, `score` double (sum of event weights), `rank` int (1 = most popular) | Maya | Member 2 (loader to `popular`) | **confirmed by Maya, implemented** |
| `/recsys/gold/co_view` | Parquet | – | `product_id` bigint, `other_product_id` bigint, `score` double (number of sessions that viewed both), `rank` int (1..50 per `product_id`) | Maya | Member 2 (loader to `cand:item:*`) | **confirmed by Maya, implemented** (view events only; sessions with more than 50 distinct products skipped) |
| `/recsys/gold/product_meta` | Parquet | – | `product_id` bigint, `brand` string (null), `category_code` string (null), `price` double (null; latest seen price), `label` string. Built from all days in `silver/events_clean` (latest price = price of the most recent event): describing a product is not a training signal, so this is no leakage; the model inputs keep their training window. Label rule in section 6. Exported to `data/product_meta/product_meta.csv` (git-ignored) for the API. | Maya (job written by Member 4, `spark/jobs/product_meta.py`) | Member 4 (API) | **PROPOSED (0.3), Maya to confirm** |
| `/recsys/models/als/<model_version>/` | Spark `ALSModel.save()` plus `metadata.json` | – | `metadata.json`: `model_version`, `trained_at` (epoch ms), `train_from`, `train_to` (dates), `rank`, `reg_param`, `alpha`, `max_iter`, and the evaluation metrics | Member 2 | Member 2 (loader), Member 4 (report) | **PROPOSED, owner to confirm** |

`<model_version>` follows section 9, for example `/recsys/models/als/als_20261208_1430/`.
Tables are rebuilt with `mode("overwrite")`, never appended to, so re-running a job gives the same
result.

## 4. Event weights

**Owner:** Member 2. **Status: PROPOSED, owner to confirm.**

| event_type | weight |
|---|---|
| `view` | 1 |
| `cart` | 3 |
| `purchase` | 5 |

These starting values live **only** in [`config/model.yml`](../config/model.yml) (`event_weights`).
Every job (the gold tables, ALS and Flink scoring) reads that file through the path in the
`MODEL_CONFIG` environment variable. It is mounted read-only at `/opt/recsys/config/model.yml` in the
spark-* and flink-* containers. **Never copy the numbers into code.** To change a weight, edit
`config/model.yml` in a PR.

## 5. Redis keys

**Owners:** Member 2 (batch keys), Member 3 (stream keys). **Consumer:** Member 4 (API).
**Address:** `redis:6379` (env `REDIS_HOST`, `REDIS_PORT`). **Status of every format: PROPOSED,
owners to confirm.**

Sorted-set members are `product_id` written as a decimal string (Redis stores strings).
Consumers convert them back to integers.

| Key | Type | Content | TTL | Written by |
|---|---|---|---|---|
| `cand:user:{user_id}` | sorted set | member = `product_id`, score = ALS score; top 100 (`candidates.als_top_n`) | none | Member 2 loader |
| `cand:item:{product_id}` | sorted set | member = similar `product_id`, score = co-view score (`gold/co_view.score`); top 50 (`candidates.co_view_top_n`) | none | Member 2 loader |
| `popular` | sorted set | member = `product_id`, score = `gold/popularity.score`; top 100 (`candidates.popular_top_n`) | none | Member 2 loader |
| `rec:session:{session_id}` | **string (JSON)** | Snapshot, schema [`contracts/session_recommendation.schema.json`](../contracts/session_recommendation.schema.json) | **1800 s** (`session.ttl_seconds`) | Member 3 (Flink) |

**Batch keys** are replaced atomically. Write to a temporary key (for example `popular:tmp`), then
`RENAME` it over the real key. Readers never see a half-written set.

**`rec:session:{session_id}`** is written with `SET rec:session:{id} <json> EX 1800`. Every write
is a **full snapshot**, never an append or a partial update. The content (`items`,
`model_version`, `last_event_id`, `last_sent_at`) depends only on the session's events and the
loaded model. So writing it again for the same input gives the same snapshot, and a replayed
duplicate event (same `event_id`) changes nothing except `written_at`. Example
([`session_recommendation.valid.json`](../contracts/examples/session_recommendation.valid.json)):

```json
{
  "session_id": "e4186a81-a39a-4bea-9ab6-ca5476dd4cc6",
  "items": [{"product_id": 12800524, "score": 0.912}, {"product_id": 12800519, "score": 0.874}],
  "model_version": "als_20261208_1430",
  "last_event_id": "tiny:56",
  "last_sent_at": 1796698637068,
  "written_at": 1796698637312
}
```

| Field | Rule |
|---|---|
| `items` | At most 10 (`session.recommendations_top_k`), best first (score descending), no duplicate `product_id` |
| `model_version` | Version of the ALS model whose candidates were used (section 9 format) |
| `last_event_id` | `event_id` of the newest event of this session included in the snapshot |
| `last_sent_at` | That event's `sent_at`, copied unchanged from Kafka |
| `written_at` | Epoch ms, the Flink task's wall clock immediately before the Redis `SET` |

### Delay (what the paper reports)

> **delay_ms = `written_at` − `last_sent_at`** (milliseconds), per `rec:session:*` snapshot.

It measures the time from the replayer handing the newest event to Kafka until the updated
recommendation is written to Redis, covering Kafka, Flink processing, candidate lookup and
scoring. It does **not** include the API read. Both clocks are on the same machine (the replayer
runs on the laptop or in Docker on the same host). Member 4 reads both fields from Redis, or
`delay_ms` from the API (section 6), and reports the distribution (see open question Q8).

### Candidate score

For each candidate item of a session (the union of `cand:user:{user_id}`, `cand:item:*` of the
session's recent items, and `popular`):

```text
score = 0.35 * als + 0.35 * session_similarity + 0.20 * co_view + 0.10 * popularity
```

Each component is scaled to [0, 1] by dividing by its maximum within the session's candidate
list, and is 0 when the item has no such score. The four weights live in `config/model.yml`
(`score_weights`) as tunable values. Only Flink computes this score (Member 3). How
`session_similarity` is computed is open question Q3.

## 6. API

**Owner:** Member 4. **Consumers:** dashboard, evaluation. **Base URL:** `http://api:8000` in
containers (env `API_URL`), `http://127.0.0.1:8000` from the laptop. **Status: PROPOSED, owner to
confirm.** The current placeholder code differs (Q1).

**`GET /health`** → `200 {"status": "ok"}` when Redis answers, `503 {"detail": "redis unavailable: …"}`
otherwise. The current code already does this.

**`GET /recommendations/{session_id}?k=10`**: `k` is an integer from 1 to 100, default 10. An
invalid `k` returns `422` (FastAPI validation). Schema:
[`contracts/api_response.schema.json`](../contracts/api_response.schema.json).

1. If `rec:session:{session_id}` exists, return its first `k` items with `"source": "session"`.
   The snapshot holds at most 10 items, so `k > 10` returns at most 10.
2. Otherwise (unknown or expired session), return the top `k` of `popular` with
   `"source": "popular"`, and set the four snapshot fields to `null`.

The response is `200` in both cases. `product_id` is an **integer**.

**Item fields (0.3).** Each item is `{product_id, score, name, brand, category, price}`.
`product_id` and `score` are unchanged. The other four come from `product_meta.csv`, which the API
reads once at startup (env `PRODUCT_META_PATH`, default `/app/product_meta/product_meta.csv`,
mounted read-only):

| Field | Type | Meaning |
|---|---|---|
| `name` | string | Label: `Brand · last part of category_code · $latest price`, e.g. `Samsung · smartphone · $345`. No brand → category and price only. No brand and no category → `Product <id>`. Not a real product name: REES46 has none, and we do not invent one. |
| `brand` | string or null | REES46 `brand` as recorded (lower case) |
| `category` | string or null | REES46 `category_code`, e.g. `electronics.smartphone` |
| `price` | number or null | Latest price seen for the product |

If the file is missing or a product is not in it, the item gets `"name": "Product <id>"` and
`null` for the other three. The API still answers `200`.

Session found:

```json
{
  "session_id": "e4186a81-a39a-4bea-9ab6-ca5476dd4cc6",
  "source": "session",
  "items": [
    {"product_id": 12800524, "score": 0.912, "name": "Samsung · smartphone · $345", "brand": "samsung", "category": "electronics.smartphone", "price": 345.0},
    {"product_id": 12800006, "score": 0.874, "name": "Product 12800006", "brand": null, "category": null, "price": null}
  ],
  "model_version": "als_20261208_1430",
  "last_event_id": "tiny:56",
  "written_at": 1796698637312,
  "delay_ms": 244
}
```

Session not found (fallback):

```json
{
  "session_id": "00000000-0000-0000-0000-000000000000",
  "source": "popular",
  "k": 1,
  "items": [
    {"product_id": 1004767, "score": 31857.0, "name": "Samsung · smartphone · $254.82", "brand": "samsung", "category": "electronics.smartphone", "price": 254.82}
  ],
  "model_version": null,
  "last_event_id": null,
  "written_at": null,
  "delay_ms": null
}
```

`delay_ms` = the snapshot's `written_at − last_sent_at` (section 5).

## 7. Ports and addresses

Taken from `docker-compose.yml`. Every published port is bound to `127.0.0.1` (local development
only). `validate_contract.py` checks this table against the compose file.

| Service | Compose service | From your laptop | From containers |
|---|---|---|---|
| Kafka broker | kafka | `127.0.0.1:9094` | `kafka:9092` |
| HDFS NameNode RPC | namenode | `127.0.0.1:8020` | `hdfs://namenode:8020` |
| HDFS NameNode UI | namenode | `http://127.0.0.1:9870` | `namenode:9870` |
| HDFS DataNode UI | datanode | `http://127.0.0.1:9864` | `datanode:9864` |
| Spark master RPC | spark-master | `127.0.0.1:7077` | `spark://spark-master:7077` |
| Spark master UI | spark-master | `http://127.0.0.1:8080` | `spark-master:8080` |
| Spark driver UI (while a job runs) | spark-master | `http://127.0.0.1:4040` | `spark-master:4040` |
| Spark worker UI | spark-worker | `http://127.0.0.1:8082` | `spark-worker:8081` |
| Flink UI and REST | flink-jobmanager | `http://127.0.0.1:8081` | `flink-jobmanager:8081` |
| Redis | redis | `127.0.0.1:6379` | `redis:6379` |
| API | api | `http://127.0.0.1:8000` | `api:8000` |
| Dashboard | dashboard | `http://127.0.0.1:8501` | `dashboard:8501` |

From the laptop, use `127.0.0.1` and not `localhost` for Kafka. `localhost` can resolve to IPv6
`::1`, where nothing listens (see kafka-guide).

## 8. Environment variables and config files

**Rule: nothing is hard-coded.** Code reads addresses, topics and paths from these variables, and
tunable numbers from `config/model.yml`. A default in code is allowed only if it equals the value
below, so the code also works outside Docker.

| Variable | Value in compose | Set for | Used by |
|---|---|---|---|
| `KAFKA_BOOTSTRAP` | `kafka:9092` (laptop: `127.0.0.1:9094`) | replayer, flink-*, spark-* | replayer (Member 1), Flink job (Member 3) |
| `KAFKA_TOPIC` | `shop-events` | flink-*, spark-* | Flink job (Member 3) |
| `REDIS_HOST` | `redis` | api, flink-*, spark-* | API (Member 4), Flink (Member 3), Redis loader (Member 2) |
| `REDIS_PORT` | `6379` | api, flink-*, spark-* | same as `REDIS_HOST` |
| `HDFS_URI` | `hdfs://namenode:8020` | flink-*, spark-* | Spark jobs (Maya, Member 2) |
| `MODEL_CONFIG` | `/opt/recsys/config/model.yml` | flink-*, spark-* | Spark jobs (Member 2, Maya), Flink (Member 3) |
| `API_URL` | `http://api:8000` | dashboard | dashboard (Member 4) |
| `PRODUCT_META_PATH` | `/app/product_meta/product_meta.csv` (mounted read-only from `./data/product_meta`) | api | API (Member 4), contract 0.3 |

The spark-* and flink-* values come from one YAML anchor (`x-recsys-env`) in `docker-compose.yml`.

| Config file | Mounted at | Read by |
|---|---|---|
| `config/model.yml` | `/opt/recsys/config/model.yml` (spark-*, flink-*) | Spark and Flink jobs (sections 4–5) |
| `config/spark-defaults.conf` | `/opt/spark/conf/spark-defaults.conf` | Spark (master, HDFS, UTC time zone) |
| `config/core-site.xml`, `config/hdfs-site.xml` | `/opt/hadoop/etc/hadoop/` (namenode, datanode) | HDFS |

No secrets anywhere. The stack is local development only.

## 9. Naming and versioning rules

- **Names:** snake_case for JSON fields, Parquet columns, HDFS folders and config keys. Redis keys
  are lower case with `:` separators (`rec:session:{session_id}`).
- **Time:** always UTC. In JSON, Redis and the API, times are integer epoch **milliseconds**
  with names ending in `_ts` (event time) or `_at` (wall clock: `sent_at`, `written_at`,
  `trained_at`). In Parquet they are `TIMESTAMP` (UTC). `event_time` keeps the original string only
  in Kafka.
- **IDs:** `product_id`, `user_id` and `category_id` are 64-bit integers. `session_id` = `user_session`
  (string). `event_id` follows section 2.
- **`model_version`:** `als_YYYYMMDD_HHMM`, the UTC time the model was trained, for example
  `als_20261208_1430` (`model_version_format` in `config/model.yml`). The same string names the
  HDFS model folder, appears in every `rec:session:*` snapshot and in the API response.
- **Changing the contract:** open a PR that edits `docs/CONTRACT.md` and, where affected,
  `contracts/*.schema.json`, the examples and `config/model.yml`. Bump the contract version at the
  top, add a line to the [Changelog](#changelog), and **tag the owners of every affected section**.
  `python scripts/validate_contract.py` must pass. Merge only after those owners approve. Breaking
  changes (renamed or removed fields, type changes) get a "⚠️ CHANGE" note, as in kafka-guide.md.

## 10. Open questions

| # | Question | Owner |
|---|---|---|
| Q1 | **The current API code does not match section 6.** `api/app/main.py` serves `GET /recommend/{session_id}` (the contract has `/recommendations/{session_id}`), reads `rec:session:*` as a **sorted set** with `zrevrange` (the contract has a JSON string, so this would fail with Redis `WRONGTYPE`), returns `product_id` as a **string**, and has no `k`, `model_version`, `last_event_id`, `written_at` or `delay_ms`. `dashboard/app.py` also calls `/recommend`. Adopt the contract or propose a change. | Member 4 |
| Q2 | **Redis memory.** Redis runs with `--maxmemory 1gb --maxmemory-policy allkeys-lru`. October has about 3 M users, so `cand:user:*` × 100 for every user needs many GB, and LRU would **silently evict** keys, including `popular` and live `rec:session:*`. Options: load `cand:user:*` only for users of the test period, lower `als_top_n`, or raise `maxmemory` (compose, Member 1). | Member 2 (with Member 1) |
| Q3 | How is `session_similarity` computed: ALS item-factor cosine with the session's items, or co-view? Is per-list max-scaling (section 5) right? | Member 2, Member 3 |
| Q4 | Train and test split. Proposal: train on 2019-10-01 to 2019-11-23 and test (replay) on 2019-11-24 to 2019-11-30, which is the window of `sample_nov_replay.csv`. Confirm, and record it in the model `metadata.json`. | Member 2, Member 4 |
| Q5 | ~~Bronze/silver partitioning and silver cleaning rules.~~ **Answered (0.2):** both partitioned by `event_date`. Silver drops rows with a missing time, type, product, user or session, an unknown `event_type`, or a missing or negative price; keeps `price = 0`; removes exact duplicates. Full rules: [data-layer.md](data-layer.md). Flink must apply the same rules (Member 3). | Maya |
| Q6 | What does Flink write before any ALS model is loaded (no `model_version`)? Proposal: write nothing, so the API falls back to `popular`. | Member 3 |
| Q7 | How long does Flink keep `event_id`s for de-duplication? Proposal: as long as the session state (30 min idle). | Member 3 |
| Q8 | How the paper reports delay (p50, p95, p99, max) and over which replay (rate and speedup). | Member 4 |

## Validation

```bash
python -m venv .venv && .venv/bin/pip install -r requirements-dev.txt     # Windows: .venv\Scripts\pip
python scripts/validate_contract.py                                        # schemas, examples, ports
python scripts/validate_contract.py --kafka-topic <test-topic>             # + every message on a topic
```

## Changelog

| Version | Date | Change |
|---|---|---|
| 0.1 | 2026-12-08 | First draft (Task 6): Kafka event as implemented, PROPOSED HDFS tables, weights, Redis keys, API |
| 0.2 | 2026-12-21 | Maya: bronze, silver and gold tables confirmed and implemented; Q5 answered (silver cleaning rules). No breaking change. |
| 0.3 | 2026-12-25 | Member 4: API items gain `name`, `brand`, `category`, `price` (label from brand/category/price; REES46 has no name column); new PROPOSED gold table `product_meta`; env `PRODUCT_META_PATH`. Additive: no field removed or renamed. |
