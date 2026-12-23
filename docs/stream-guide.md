# Stream guide: the Flink job (owner: Member 3)

The Flink job turns the live clickstream into a recommendation per shopping session. For every
event it updates the session, scores candidate products and writes the session's top 10 to Redis,
where the API reads it. Formats follow [CONTRACT.md](CONTRACT.md) sections 2, 4 and 5. Open points
are in [stream-questions.md](stream-questions.md).

| File | What it is |
|---|---|
| `flink/jobs/stream_job.py` | The Flink job: connects the steps below |
| `flink/jobs/recsys_logic.py` | All the logic in plain Python (validation, session rules, scoring, snapshot) |
| `flink/jobs/tests/` | Unit tests of the logic (no Docker needed) |
| `scripts/seed_redis_candidates.py` | Fills Redis with **TEST** candidates until Member 2's ALS output exists |
| `scripts/check_stream_snapshots.py` | Checks the snapshots against a replayed CSV; can save and compare runs |
| `scripts/stream_metrics.py` | Prints the job's state and counters (same numbers as the Flink UI) |
| `scripts/measure_delay.py` | Delay `written_at − last_sent_at`: average, p50, p95, p99, max |

## What the job does, step by step

```text
Kafka shop-events ─► 1 Kafka SQL table ─► 2 parse + validate ─► 3 key by session ─► 4 SessionRecommender ─► 5 Redis writer
                       event time from        │ bad message:                         state, de-dup,        SET rec:session:{id}
                       event_ts, watermark    ▼ logged + counted                     Redis reads, score      EX 1800
                       per partition                                                       │ late event: logged + counted
```

1. **Read Kafka.** A Flink SQL table reads `shop-events` (consumer group `flink-recsys`). Each
   message stays one raw string; the table only reads `event_ts` from it to set the **event time**
   and the **watermark** (event time minus 5 s), separately for each of the 4 partitions.
2. **Parse and validate.** The JSON is checked against the contract and Maya's silver rules
   (missing fields, unknown `event_type`, missing or negative price). A bad message goes to a side
   output: it is logged (`MALFORMED ...` in the TaskManager log) and counted, and the job goes on.
3. **Key by `user_session`.** All events of a session go to the same task, in order.
4. **SessionRecommender**, once per event:
   - **Which session?** (`session_decision`, event time only): more than 30 min after the last
     event starts a new session; an event of a session that is already over is **late**
     (dropped, logged as `LATE ...`, counted). Example: the same file replayed a second time.
   - **De-duplication:** an `event_id` already seen in this session is dropped and counted.
   - **Update the session state** (below) and move the **cleanup timer** to 30 min (event time)
     after the newest event. When the watermark passes it, the state is deleted.
   - **Read the candidates** from Redis in one round trip, **score** them and emit the snapshot.
5. **Redis writer:** sets `written_at` (wall clock) and writes the snapshot with one
   `SET rec:session:{session_id} <json> EX 1800`.

## State kept per session

| Field | Content | Size limit |
|---|---|---|
| `seen_ids` | recent `event_id`s, for de-duplication | 100 (`DEDUP_MAX_IDS`) |
| `history` | recent `(product_id, event_type)` | 20 (`HISTORY_SIZE`) |
| `purchased` | products bought in this session (never recommended back) | 20 |
| `started_ts`, `last_event_ts` | first and newest event time | |
| `last_event_id`, `last_sent_at` | copied into the snapshot | |
| `timer_ts` | the cleanup timer that is set | |

The whole state is one Python object per session, saved in every checkpoint.

## Redis

**Reads** (one pipeline per event): `model:version` (PROPOSED, see S1), `cand:user:{user_id}`,
`cand:item:{product_id}` for the 5 most recent distinct items of the session, and `popular`.

**Score** of each candidate (contract section 5, weights from `config/model.yml` `score_weights`):

```text
score = 0.35*als + 0.35*session_similarity + 0.20*co_view + 0.10*popularity
```

Each part is divided by its maximum among the session's candidates (so it is 0..1), and is 0 if
the item has no such score. `co_view` sums the `cand:item` lists of the recent items, each scaled
to 0..1 and weighted by the item's event weight × 0.8^k (k = 0 for the newest item).
`session_similarity` is 0 until open question Q3/S3 is answered. Purchased items, and (by default)
viewed items, are removed; the top 10 are kept, ties broken by `product_id`.

**Writes:** `rec:session:{session_id}`, a full JSON snapshot:

```json
{"session_id":"45e189a6-40d7-49cd-b99a-e05d59b0d060","items":[{"product_id":3600975,"score":0.55},{"product_id":3600986,"score":0.55}],"model_version":"als_20261223_0945","last_event_id":"tiny:1629","last_sent_at":1798019168329,"written_at":1798019471763}
```

The content depends only on the session's events and the loaded candidates, so writing it again
for the same input gives the same value (only `written_at` changes). If `model:version` is
missing, nothing is written (contract Q6) and the API falls back to `popular`.

## Settings

Shared numbers come from `config/model.yml` (`event_weights`, `score_weights`,
`session.recommendations_top_k`, `session.ttl_seconds`). Everything else is an environment
variable, read when the job is submitted:

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BOOTSTRAP`, `KAFKA_TOPIC` | `kafka:9092`, `shop-events` | from compose (contract section 8) |
| `REDIS_HOST`, `REDIS_PORT` | `redis`, `6379` | from compose |
| `MODEL_CONFIG` | `/opt/recsys/config/model.yml` | from compose |
| `KAFKA_GROUP_ID` | `flink-recsys` | consumer group |
| `KAFKA_START` | `committed` | `committed` (continue; a new group starts at the beginning), `earliest`, `latest` |
| `MODEL_VERSION_KEY` | `model:version` | Redis key with the model version |
| `WATERMARK_DELAY_MS` | `5000` | allowed out-of-orderness |
| `WATERMARK_IDLE_MS` | `30000` | a partition without data for this long does not hold the watermark back |
| `SESSION_GAP_MS` | `1800000` | pause (event time) that ends a session |
| `HISTORY_SIZE` | `20` | events kept per session |
| `DEDUP_MAX_IDS` | `100` | `event_id`s kept per session |
| `CO_VIEW_ITEMS` | `5` | recent items whose `cand:item` list is read |
| `RECENCY_DECAY` | `0.8` | weight of the k-th most recent item = 0.8^k |
| `FILTER_VIEWED` | `true` | never recommend an item already viewed in the session |
| `PARALLELISM` | `2` | parallel tasks (the TaskManager has 4 slots) |
| `CHECKPOINT_INTERVAL_MS` | `30000` | checkpoint every 30 s |
| `CHECKPOINT_DIR` | `file:///opt/flink/checkpoints` | the `flink-checkpoints` volume |
| `RESTART_ATTEMPTS`, `RESTART_DELAY_MS` | `20`, `10000` | fixed-delay restart strategy |
| `REDIS_RETRIES`, `REDIS_RETRY_DELAY_MS` | `3`, `500` | retries before the task fails |
| `PYTHON_BUNDLE_SIZE`, `PYTHON_BUNDLE_TIME_MS` | `500`, `50` | PyFlink buffering (lower = less delay) |

Override one at submit time with `-e`, for example
`docker compose exec -e PARALLELISM=4 flink-jobmanager flink run -d -py /opt/flink/jobs/stream_job.py`.

## Run it

From the project folder (Git Bash: put `MSYS_NO_PATHCONV=1` before `docker compose exec` commands).

```bash
docker compose up -d                                   # the whole stack
pip install redis PyYAML jsonschema                    # once, in your virtualenv (laptop scripts)
python scripts/seed_redis_candidates.py --users-from data/sample/tiny.csv data/sample/sample_nov_replay.csv   # TEST candidates
docker compose exec flink-jobmanager flink run -d -py /opt/flink/jobs/stream_job.py                       # submit
docker compose run --rm replayer --input /data/sample/tiny.csv --mode rate --rate 100                     # send events
python scripts/check_stream_snapshots.py --input data/sample/tiny.csv                                     # check
python scripts/stream_metrics.py                                                                          # counters
python scripts/measure_delay.py                                                                           # delay
```

**Stop:** `docker compose exec flink-jobmanager flink list` shows the job id, then
`docker compose exec flink-jobmanager flink cancel <job-id>`. The last checkpoint is kept.

**Restart where it stopped:** the consumer group remembers its Kafka position, so submitting again
continues from there, but the session state starts empty. To also keep the state, start from the
retained checkpoint (tested):

```bash
docker compose exec flink-jobmanager bash -c "ls -d /opt/flink/checkpoints/<old-job-id>/chk-*"
docker compose exec flink-jobmanager flink run -d -s file:///opt/flink/checkpoints/<old-job-id>/chk-<n> -py /opt/flink/jobs/stream_job.py
```

**Start fresh** (ignore old messages): submit with `-e KAFKA_START=latest`, then replay.

## Reading the Flink UI (http://localhost:8081)

- **Running Jobs → session-recommender**: the state should be RUNNING. The graph has two boxes:
  the Kafka source with parsing, and `session-recommender` with the Redis writer.
- **Records Sent / Received** on the edge between them = events that passed validation.
- **Checkpoints** tab: completed, failed and restored counts, and the size of the state.
- **Exceptions** tab: why the job restarted (for example a TaskManager that died).
- **Watermarks** tab of `session-recommender`: the current event time (a 2019 date). A date in
  2026 would mean the Kafka send time is used by mistake.
- **Metrics** of `session-recommender`: `accepted_events`, `duplicate_events`,
  `late_events_dropped`, `skipped_no_model_version`, `snapshots_written`; of the source:
  `malformed_events`. `python scripts/stream_metrics.py` prints them all. (`sessions_closed`
  is counted inside the timer, and PyFlink 1.20 often does not report it; it can stay 0.)
- **Task Managers → Stdout / Logs**: the `MALFORMED` and `LATE` lines.

## Measured results (laptop, Docker Desktop, TEST candidates)

| Test | Result |
|---|---|
| Unit tests | 16 passed |
| `tiny.csv` (1,852 events, 438 sessions) | 438 snapshots, all valid, no purchased item recommended back |
| `sample_nov_replay.csv` rows 1–20,000 at 500/s | 4,718 sessions, 4,718 snapshots, same checks pass |
| Same file replayed a second time | snapshots identical; all 1,852 events counted as late (sessions closed) |
| Two replayers send rows 1–12,000 at the same time | 12,000 accepted, 12,000 duplicates; 2,764 snapshots identical to a single replay |
| TaskManager killed 31 s into a replay, restarted 10 s later | restored from checkpoint 1; 2,764 snapshots identical to an uninterrupted run |
| Delay at 100 events/s (3,000 events) | avg 294 ms, p50 300, p95 380, max 447 |
| Delay at 1,000 events/s (30,000 events) | avg 2,351 ms, p95 3,901, max 4,681 (parallelism 2 cannot keep up); parallelism 4: avg 630 ms, p95 1,214 |

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| No `rec:session:*` keys, `skipped_no_model_version` grows | `model:version` is missing: run the seed script (test) or Member 2's loader |
| Delay of several seconds at low rates | PyFlink bundles too large: keep `PYTHON_BUNDLE_TIME_MS=50` |
| Delay grows during a fast replay | the job cannot keep up: `PARALLELISM=4` or a slower replay |
| TaskManager exits with `OutOfMemoryError: Metaspace` | many resubmissions: `docker compose restart flink-taskmanager` |
| Watermark shows a 2026 date | event time comes from the Kafka send time; the SQL table must define `event_time` from `event_ts` |
| Many `LATE` lines | events older than a finished session, e.g. a file replayed twice: expected |
