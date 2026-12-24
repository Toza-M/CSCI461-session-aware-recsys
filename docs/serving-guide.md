# Serving guide (Member 4): API, dashboard, evaluation

For teammates: how to call the API, open the dashboard, run every evaluation script, and where the
results go. Concepts: [SERVING_STUDY_NOTES.md](SERVING_STUDY_NOTES.md). Open points and proposed
contract changes: [serving-questions.md](serving-questions.md). Contract: [CONTRACT.md](CONTRACT.md)
sections 5-7.

## Start

```bash
docker compose up -d --build api dashboard     # needs redis (started automatically)
docker compose up -d                           # the whole stack, for live data and the system tests
```

| What | From the laptop | From containers |
|---|---|---|
| API | http://127.0.0.1:8000 (docs: http://127.0.0.1:8000/docs) | `http://api:8000` |
| Dashboard | http://127.0.0.1:8501 | – |

## API

| Endpoint | Answer |
|---|---|
| `GET /health` | `200 {"status": "ok", "model_version": "als_20261224_2105"}`; `503 {"detail": "redis unavailable: ..."}` |
| `GET /recommendations/{session_id}?k=10` | `200`, contract JSON; `source` = `session` or `popular` (fallback); `k` 1-100 else `422`; malformed id `422` |

```bash
$ curl -s "http://127.0.0.1:8000/recommendations/17df37eb-b13c-4adb-8855-aa103e0b2f91?k=3"     # a session Flink wrote
{"session_id":"17df37eb-...","source":"session","k":3,"items":[{"product_id":...,"score":...},...],
 "model_version":"als_20261224_2105","last_event_id":"sample_nov_replay:752","written_at":...,"delay_ms":876}

$ curl -s "http://127.0.0.1:8000/recommendations/00000000-0000-0000-0000-000000000000?k=3"     # unknown -> popular
{"session_id":"00000000-0000-0000-0000-000000000000","source":"popular","k":3,
 "items":[{"product_id":1004856,"score":6398.0},{"product_id":1004767,"score":5271.0},{"product_id":1005115,"score":3861.0}],
 "model_version":null,"last_event_id":null,"written_at":null,"delay_ms":null}

$ curl -s http://127.0.0.1:8000/health
{"status":"ok","model_version":"als_20261224_2105"}
```

Settings (environment variables, defaults = compose values): `REDIS_HOST` (redis), `REDIS_PORT`
(6379), `REDIS_TIMEOUT_S` (0.5), `REDIS_MAX_CONNECTIONS` (50). Every request is logged with its
time: `docker compose logs -f api`.

Tests (no Docker needed):

```bash
pip install -r api/requirements.txt -r api/requirements-dev.txt
python -m pytest api/tests -q          # 16 tests: found, fallback, k limits, bad ids, Redis down, corrupt snapshot, schema
```

**Fake data** for working without the stream job (clearly marked: `fake-session-*` ids, product ids
above 999,000,000, model `als_00000000_0000`; `popular` is only written if missing):

```bash
python scripts/seed_fake_snapshots.py            # 100 fake snapshots, prints a loud warning
python scripts/seed_fake_snapshots.py --clear    # removes only what it created
```

## Dashboard (http://127.0.0.1:8501)

- **Live**: pick a recent session (a few ids from one Redis `SCAN`) or type one. It shows the 10
  items with scores, whether they are personalised (session) or the popular fallback, the
  `model_version`, the last event and the **delay** of that snapshot. "Auto-refresh every 3 s"
  makes it change while the replayer runs. Fake snapshots are labelled.
- **System**: API health and model version; Redis keys, memory and evictions; the Flink job state,
  events processed, snapshots written and Kafka consumer lag (Flink REST API,
  `http://flink-jobmanager:8081`). Refreshes every 5 s. An unreachable source shows a message.
- **Results**: the CSV tables and PNG charts from `evaluation/results/` (mounted read-only into the
  container), or "Not generated yet".

Settings: `API_URL` (compose: `http://api:8000`), `REDIS_HOST`, `REDIS_PORT`, `FLINK_URL`
(default `http://flink-jobmanager:8081`), `RESULTS_DIR` (default `/app/results`).

## Evaluation scripts

All are run from the project folder in a virtualenv (`pip install redis PyYAML matplotlib`). They
write into `evaluation/results/`. Details and results: [evaluation/README.md](../evaluation/README.md).

```bash
# offline model comparison (Redis + HDFS running), ~25 s
python evaluation/model_comparison.py
python evaluation/model_comparison.py --ablation           # which part of the hybrid helps, ~50 s

# delay and throughput (whole stack running), ~45 min with the defaults
python scripts/run_delay_throughput_test.py                # rates 100 500 1000 2000 + fast, 3 repeats, 30,000 events
python scripts/run_delay_throughput_test.py --rates 500 --repeats 1 --events 5000 --no-fast   # quick check

# API load test (API running, a real session in Redis), ~3 min
python scripts/load_test_api.py                            # 1, 10, 50 clients x found/popular x 30 s
```

| File | Written by |
|---|---|
| `model_comparison.csv`, `model_comparison.png`, `hybrid_ablation.csv` | `evaluation/model_comparison.py` |
| `delay_throughput.csv` (median per rate), `delay_throughput_runs.csv` (every run), `delay_vs_rate.png`, `throughput_vs_rate.png` | `scripts/run_delay_throughput_test.py` |
| `api_latency.csv` | `scripts/load_test_api.py` |
| `test_conditions.md` | by hand: machine, Docker, parallelism, data for every number |

**Careful:** `run_delay_throughput_test.py` cancels the running Flink job, restarts the
TaskManager and deletes all `rec:session:*` snapshots before each run (and the fake ones at the
start). Do not run it while someone is using the live system.
