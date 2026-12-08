# Replayer: REES46 CSV → Kafka

The replayer reads a REES46 CSV (`.csv` or `.csv.gz`) line by line and sends every event to the
Kafka topic `shop-events`, as if customers were shopping live. Flink (Member 3) consumes the
stream, and the evaluation (Member 4) measures delay from each event's `sent_at`. The message
format is the contract in [docs/kafka-guide.md](../docs/kafka-guide.md).

- **Key** = `user_session`, so all events of a session go to one partition, in order.
- **Value** = compact JSON with the 9 CSV columns (integers as integers, `price` as a number,
  empty `category_code` and `brand` as `null`, `event_time` unchanged), plus:
  - `event_ts`: `event_time` as epoch milliseconds (UTC)
  - `event_id`: `<file name>:<row number>`, for example `tiny:56`. It is stable, so a re-sent
    row gets the same id and Flink can de-duplicate on it.
  - `sent_at`: epoch milliseconds, set right before the message is handed to Kafka
- **Safety:** one idempotent producer (`enable.idempotence=true`, `acks=all`). A delivery callback
  counts failures. It flushes on exit, on Ctrl+C and on SIGTERM, then prints a final `SUMMARY` line.
  Malformed rows are logged, counted and skipped, and never stop the replay.

## Run it

Inside Docker (the `replayer` service has the `replay` profile, so `docker compose up` doesn't
start it). `./data` is mounted read-only at `/data`.

```bash
docker compose run --rm replayer --input /data/sample/tiny.csv --mode rate --rate 100
```

From your laptop (Python 3.9+, in a virtualenv):

```bash
pip install -r replayer/requirements.txt
python replayer/replay.py --input data/sample/tiny.csv --mode rate --rate 100 --bootstrap 127.0.0.1:9094
```

## Arguments

| Argument | Default | Meaning |
|---|---|---|
| `--input` | (required) | CSV or CSV.GZ with the REES46 header |
| `--topic` | `shop-events` | Target topic. Use a test topic for experiments. |
| `--bootstrap` | `kafka:9092` (env `KAFKA_BOOTSTRAP`) | Use `127.0.0.1:9094` from your laptop |
| `--mode` | `rate` | `rate`: fixed events per second. `fast`: as fast as possible (load tests). `realtime`: keep the real gaps between events, divided by `--speedup`. |
| `--rate` | `100` | Events per second in `rate` mode |
| `--speedup` | `60` | `realtime` mode: data seconds per wall-clock second (60 means one minute of data per second, 1 means true real time) |
| `--start` | none | First `event_time` to send, **inclusive**, for example `2019-11-24` or `"2019-11-24 06:00:00"` |
| `--end` | none | `event_time` to stop at, **exclusive**, for example `2019-12-01` for "until the end of Nov 30". The replayer stops reading as soon as it passes `--end`. |
| `--max-events` | `0` (no limit) | Stop after N sent events |
| `--skip-rows` | `0` | Skip the first N data rows (to resume, use the value from the `SUMMARY` line) |
| `--run-id` | timestamp | Label shown in every log line |
| `--unsorted-input` | off | Don't stop early at `--end` (only needed for a file that isn't sorted by time) |

### Logs and the summary line

The replayer logs progress every 10,000 events. When it stops (end of input, end of window,
`--max-events`, Ctrl+C or SIGTERM), it flushes and prints:

```
SUMMARY run=demo reason='SIGINT' sent=718 delivered=718 failed=0 unflushed=0 malformed=0
        out_of_window=0 elapsed=7.2s avg_rate=100/s last_row=718 resume_with='--skip-rows 718'
```

To continue exactly where it stopped, run the same command again with `--skip-rows 718`. No row
is lost or sent twice. If some deliveries failed, `resume_with` points before the first failed
row. Re-sent rows keep their `event_id`, so Flink drops the duplicates. The exit code is 0 only
if every message was delivered.

## Three examples

**1. Smoke test** (a few seconds, safe: uses a test topic)

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --create --if-not-exists --topic shop-events-replay-test --partitions 4 --replication-factor 1
docker compose run --rm replayer --input /data/sample/tiny.csv --mode fast --topic shop-events-replay-test
```

**2. Live demo at a steady rate** (the October sample at 200 events/s, about 35 minutes)

```bash
docker compose run --rm replayer --input /data/sample/sample_oct.csv --mode rate --rate 200 --run-id demo
```

**3. Replay the Nov 24–30 test period in realtime with speedup** (full November file, 7 days of
data at 60× is about 2.8 hours and about 11.75 M events)

```bash
# from your laptop (recommended for the full file, see "Performance" below)
python replayer/replay.py --input data/raw/2019-Nov.csv --start 2019-11-24 --end 2019-12-01 \
  --mode realtime --speedup 60 --bootstrap 127.0.0.1:9094 --run-id nov-test

# or in Docker
docker compose run --rm replayer --input /data/raw/2019-Nov.csv --start 2019-11-24 --end 2019-12-01 \
  --mode realtime --speedup 60 --run-id nov-test
```

Without the full file, use `data/sample/sample_nov_replay.csv` (1% of the sessions in the same
window), which takes the same time but carries 116 k events.

## Performance (measured on the dev laptop)

| Test | Result |
|---|---|
| `rate` 1,000/s for 30 s (`sample_oct.csv`) | 30,000 sent in 30.0 s = 1,000/s |
| `fast`, `sample_oct.csv` (419,570 events), in Docker | about 45,800 events/s |
| `fast`, same file, from the laptop | about 55,500 events/s |
| `realtime --speedup 600`, one hour of Nov 24 data | 6.0 s |
| Skipping to Nov 24 in the full 9 GB November file | 27 s from the laptop, **about 300 s in Docker** |

On Windows, Docker Desktop reads bind-mounted files (`./data` → `/data`) about 10× slower than
the local disk. That doesn't matter for the samples, but for the full monthly files, run the
replayer from your laptop with `--bootstrap 127.0.0.1:9094`.

## Tests

```bash
python -m pytest replayer/tests          # unit tests, no Kafka needed (or: python replayer/tests/test_replay.py)

# end-to-end: replay into a test topic, then check every message against the CSV
python replayer/tests/e2e_check.py --topic shop-events-replay-test --input data/sample/tiny.csv
```

`e2e_check.py` checks the message count, unique `event_id`s, `sent_at` order, one partition per
session with the source order kept, and that each message matches its CSV row. It needs
`confluent-kafka` on your laptop.

**Never replay test data into `shop-events`.** Flink would treat it as real traffic. When you're
done, delete the test topic:
`docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic shop-events-replay-test`
