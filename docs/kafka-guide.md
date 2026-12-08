# Kafka guide: the shared event contract

The authoritative definition is section 2 of [CONTRACT.md](CONTRACT.md), with the schema in
[`contracts/event.schema.json`](../contracts/event.schema.json). This guide explains how to use it.

> **⚠️ CHANGE (Task 5, replayer): schema update for Flink (Member 3)**
>
> 1. **New field `event_ts`** (integer): `event_time` as epoch **milliseconds** (UTC). Use it for
>    Flink event time and watermarks, instead of parsing the `event_time` string.
> 2. **`event_id` format changed** from `"2019-Oct:000000001"` to **`"<file name>:<row number>"`**
>    with no zero padding, for example `"2019-Oct:1"`, `"sample_oct:42"` or `"tiny:56"`. The file
>    name is without `.csv`/`.csv.gz`. An event_id is stable for a given input file (a re-sent row
>    gets the same id, so de-duplicate on it), but it is **not** comparable across files: the
>    same event replayed from `sample_oct.csv` and from `2019-Oct.csv` gets different ids.
>
> Unchanged: the topic, the key (`user_session`), the 9 CSV columns and their types, and `sent_at`.
> The Flink SQL table below now includes `event_ts` and a watermark.

Kafka carries the live clickstream. **The replayer** (Member 1) reads the REES46 CSVs and
produces one message per event. **Flink** (Member 3) consumes them to build per-session
recommendations. This page is the contract between the two. If you change anything here,
tell both sides.

## Topic

| | |
|---|---|
| Topic | `shop-events` |
| Partitions | 4 (replication factor 1, single broker, KRaft mode) |
| Message key | `user_session`, UTF-8 string |
| Message value | UTF-8 JSON, one event (schema below) |
| Retention | 7 days (`retention.ms=604800000`), no size limit |

**Why the key matters:** Kafka sends every message with the same key to the same partition, and
it keeps the order inside a partition. Keying by `user_session` means all events of one session
reach Flink **in the order they were sent**. `scripts/verify_kafka.sh` checks this guarantee.
Rows with an empty `user_session` must be dropped by the replayer, because without a key their
events would be spread over random partitions.

`kafka-init` creates the topic on every `docker compose up`, and it does nothing if the topic
already exists.

## Bootstrap addresses

| Where your code runs | Bootstrap server |
|---|---|
| In a container on the compose network (Flink, Spark, api, ...) | `kafka:9092` |
| On your laptop (replayer during development, scripts, notebooks) | `127.0.0.1:9094` |

Use **`127.0.0.1:9094`, not `localhost:9094`**, from your laptop. On Windows and macOS,
`localhost` resolves to IPv6 `::1` first, but the port is only published on IPv4 127.0.0.1, so
some clients (for example kafka-python) time out. The broker advertises `127.0.0.1:9094` for the
same reason.

## Event schema (message value)

| Field | JSON type | Example | Notes |
|---|---|---|---|
| `event_id` | string | `"tiny:56"` | `<file name without .csv/.csv.gz>:<data row number>` (row 1 = first row after the header). Same file and row means the same id on every replay, so Flink can de-duplicate on it. |
| `event_time` | string | `"2019-10-01 00:00:00 UTC"` | Original time from the CSV, unchanged |
| `event_ts` | integer | `1569888000000` | `event_time` as epoch **milliseconds** (UTC). Use it for event time and watermarks. |
| `event_type` | string | `"view"` | One of `view`, `cart`, `purchase` |
| `product_id` | integer | `3900821` | |
| `category_id` | integer | `2053013552326770905` | 19 digits: parse as a **64-bit integer** (`BIGINT` / `long`), never as a float |
| `category_code` | string or `null` | `"appliances.environment.water_heater"` | `null` when empty in the CSV |
| `brand` | string or `null` | `"aqua"` | `null` when empty in the CSV |
| `price` | number | `33.2` | |
| `user_id` | integer | `554748717` | |
| `user_session` | string | `"9333dfbd-b87a-4708-9857-6336556b0fcc"` | Also the message key |
| `sent_at` | integer | `1796692800123` | Epoch **milliseconds**, set by the replayer right before sending. Flink copies it into `rec:session:*` as `last_sent_at`. Delay = `written_at − last_sent_at` (see [CONTRACT.md](CONTRACT.md) section 5). |

**Record timestamp:** leave the Kafka record timestamp at its default (the send time). **Don't set
it to `event_time`.** Retention is measured from the record timestamp, so 2019 timestamps would
look about 7 years old, and Kafka would delete those messages within minutes.

### Example message

A real message produced by the replayer from `data/sample/tiny.csv`, row 56.

Key: `e4186a81-a39a-4bea-9ab6-ca5476dd4cc6`

```json
{
  "event_id": "tiny:56",
  "event_time": "2019-10-01 20:58:28 UTC",
  "event_ts": 1569963508000,
  "event_type": "view",
  "product_id": 12800524,
  "category_id": 2053013552788144369,
  "category_code": null,
  "brand": null,
  "price": 6.97,
  "user_id": 520206624,
  "user_session": "e4186a81-a39a-4bea-9ab6-ca5476dd4cc6",
  "sent_at": 1796698637068
}
```

(The replayer sends it on one line, with the fields in this order. It's pretty-printed here only for reading.)

## Producing and consuming

### Command line (inside the kafka container, uses `kafka:9092`)

```bash
# describe the topic
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --describe --topic shop-events

# produce keyed messages: type  key|json  then Ctrl+D (Ctrl+Z, Enter on Windows)
docker compose exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 \
  --topic shop-events-test --property parse.key=true --property key.separator='|'

# read from the beginning, showing partition and key
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
  --topic shop-events --from-beginning --max-messages 10 \
  --property print.key=true --property print.partition=true

# consumer groups and lag
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
  --describe --group <group-id>
```

The separator is `|` because the JSON contains `:` characters. In Git Bash, put
`MSYS_NO_PATHCONV=1` before these commands.

### The replayer (the real producer)

Real events come from the replayer, which follows this contract exactly. See
[replayer/README.md](../replayer/README.md).

```bash
docker compose run --rm replayer --input /data/sample/tiny.csv --mode rate --rate 100
```

[scripts/kafka_smoke_test.py](../scripts/kafka_smoke_test.py) is a minimal Python producer
and consumer example for laptop experiments (uses `127.0.0.1:9094`).

### Flink SQL (inside the stack, uses `kafka:9092`)

The Kafka connector jar is already in the Flink image.

```sql
CREATE TABLE shop_events (
  event_id      STRING,
  event_time    STRING,
  event_ts      BIGINT,
  event_type    STRING,
  product_id    BIGINT,
  category_id   BIGINT,
  category_code STRING,
  brand         STRING,
  price         DOUBLE,
  user_id       BIGINT,
  user_session  STRING,
  sent_at       BIGINT,
  ts AS TO_TIMESTAMP_LTZ(event_ts, 3),                -- event time from event_ts
  WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'shop-events',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-session-recs',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);
```

Give every application its own consumer group id (for example `flink-session-recs`). Two
applications sharing a group would split the messages between them.

## Testing without touching real data

Never send test messages to `shop-events`, because Flink would treat them as real events. Use
`shop-events-test` instead.

```bash
bash scripts/verify_kafka.sh                     # broker, topic, keys/partitions, restart (restarts kafka!)
python scripts/kafka_smoke_test.py --count 100000   # from your laptop: connect + throughput (needs kafka-python)
```

`kafka_smoke_test.py` needs the test topic. `verify_kafka.sh` deletes it when it finishes, so
create it first:
`docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic shop-events-test --partitions 4 --replication-factor 1`

As a rough reference, the replayer in `fast` mode sends about 46,000 events/s from Docker and
about 55,000 events/s from a laptop. kafka-python in the smoke test reaches about 27,000 msg/s.

## Retention and replays

Messages stay in `shop-events` for **7 days after they're sent**, so a replay can be re-read
(for example after restarting Flink from `earliest-offset`) for a week. A normal accelerated
replay takes hours, which is well inside that window. A replay longer than 7 days (for example
at real-time speed) would lose its oldest events. In that case, raise `retention.ms` in the
`kafka-init` command in `docker-compose.yml` (30 days = `2592000000`).

To start a fresh replay on an empty topic, delete the topic and let kafka-init recreate it:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic shop-events
docker compose up -d kafka-init
```

## ⚠️ Don't delete the volumes

Kafka data lives in the Docker volume `recsys_kafka-data`, so messages survive
`docker compose restart kafka` and `docker compose down`.

```bash
docker compose down        # OK: data is kept
docker compose down -v     # NO: deletes kafka-data (all messages) AND the HDFS and Redis volumes
```
