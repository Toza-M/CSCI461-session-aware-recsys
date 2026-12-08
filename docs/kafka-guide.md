# Kafka guide: the shared event contract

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
| `event_id` | string | `"2019-Oct:000000001"` | Unique, assigned by the replayer as `<file>:<row number>`, so a re-replay produces the same ids (Flink can deduplicate) |
| `event_time` | string | `"2019-10-01 00:00:00 UTC"` | Original time from the CSV, unchanged |
| `event_type` | string | `"view"` | One of `view`, `cart`, `purchase` |
| `product_id` | integer | `3900821` | |
| `category_id` | integer | `2053013552326770905` | 19 digits: parse as a **64-bit integer** (`BIGINT` / `long`), never as a float |
| `category_code` | string or `null` | `"appliances.environment.water_heater"` | `null` when empty in the CSV |
| `brand` | string or `null` | `"aqua"` | `null` when empty in the CSV |
| `price` | number | `33.2` | |
| `user_id` | integer | `554748717` | |
| `user_session` | string | `"9333dfbd-b87a-4708-9857-6336556b0fcc"` | Also the message key |
| `sent_at` | integer | `1796692800123` | Epoch **milliseconds**, set by the replayer right before sending. Flink uses `now - sent_at` to measure end-to-end delay. |

**Record timestamp:** leave the Kafka record timestamp at its default (the send time). **Don't set
it to `event_time`.** Retention is measured from the record timestamp, so 2019 timestamps would
look about 7 years old, and Kafka would delete those messages within minutes.

### Example message

Key: `9333dfbd-b87a-4708-9857-6336556b0fcc`

```json
{
  "event_id": "2019-Oct:000000004",
  "event_time": "2019-10-01 00:01:00 UTC",
  "event_type": "cart",
  "product_id": 3900821,
  "category_id": 2053013552326770905,
  "category_code": "appliances.environment.water_heater",
  "brand": "aqua",
  "price": 33.2,
  "user_id": 554748717,
  "user_session": "9333dfbd-b87a-4708-9857-6336556b0fcc",
  "sent_at": 1796692800123
}
```

(The replayer sends it on one line. It's pretty-printed here only for reading.)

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

### Python on your laptop (uses `127.0.0.1:9094`)

```python
import json, time
from kafka import KafkaProducer          # pip install kafka-python (in a virtualenv)

producer = KafkaProducer(bootstrap_servers="127.0.0.1:9094", linger_ms=5)
event = {...}                           # the 9 CSV columns + event_id
event["sent_at"] = int(time.time() * 1000)
producer.send("shop-events",
              key=event["user_session"].encode(),
              value=json.dumps(event, separators=(",", ":")).encode())
producer.flush()
```

[scripts/kafka_smoke_test.py](../scripts/kafka_smoke_test.py) is a complete working
producer and consumer example.

### Flink SQL (inside the stack, uses `kafka:9092`)

The Kafka connector jar is already in the Flink image.

```sql
CREATE TABLE shop_events (
  event_id      STRING,
  event_time    STRING,
  event_type    STRING,
  product_id    BIGINT,
  category_id   BIGINT,
  category_code STRING,
  brand         STRING,
  price         DOUBLE,
  user_id       BIGINT,
  user_session  STRING,
  sent_at       BIGINT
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

As a rough reference, one Python producer on a laptop sends about 27,000 msg/s.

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
