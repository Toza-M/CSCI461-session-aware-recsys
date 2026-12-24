# Test conditions

Every number in this folder was measured under these conditions. Numbers without them are not
usable in the paper.

## Machine (all tests, 2026-12-24/25)

| | |
|---|---|
| Laptop | Intel Core Ultra 9 285H (16 cores), 31.4 GB RAM, Windows 11 Home |
| Docker | Docker Desktop 29.9.2, WSL2 kernel 6.6.87.2; VM sees 16 CPUs and 15.3 GB memory |
| Cluster | single machine: 1 HDFS NameNode + **1 DataNode**, 1 Kafka broker (KRaft, topic `shop-events` with 4 partitions), Redis 7.4 (`maxmemory 1gb`), Flink 1.20 (1 JobManager, 1 TaskManager with 4 slots and 1536 MB), Spark 3.5.3 standalone (1 worker, 4 cores, 4 GB) |
| Other load | the whole stack running (HDFS, Spark, Kafka, Flink, Redis, API, dashboard); no other benchmark at the same time |

## Offline model comparison (`model_comparison.csv`, `hybrid_ablation.csv`)

| | |
|---|---|
| Data | **1 % October sample** (`data/sample/sample_oct.csv`, 419,285 events), cleaned with the silver rules |
| Split | `split.active: sample`: training window 2019-10-01 .. 10-28, **test 2019-10-29 .. 10-31** |
| Test sessions | 5,052 sessions with >= 2 events, all events inside the test days (23 sessions crossing the test start dropped); 27,517 prediction steps, 15,348 with a new next product |
| Candidates | Redis, loaded by Member 2's jobs: ALS model `als_20261224_2105` (rank 64, trained on Oct 1-28), gold `co_view` / `popularity` rebuilt for Oct 1-28 (`gold_tables.py --train-to 2019-10-28`) |
| Hybrid | `flink/jobs/recsys_logic.recommend()` with the production settings (`filter_viewed=true`, 5 recent items, decay 0.8, `score_weights` 0.35/0.35/0.20/0.10, session_similarity = 0) |
| k | 10 |

## Delay and throughput (`delay_throughput.csv`, `delay_throughput_runs.csv`, charts)

| | |
|---|---|
| Input | the first **30,000 events** of `data/sample/sample_nov_replay.csv` (7,204 sessions), the same events in every run |
| Replayer | Member 1's replayer in Docker (`docker compose run replayer`), `--mode rate --rate R` or `--mode fast` |
| Flink job | Member 3's `stream_job.py`, **parallelism 2** (job default), `KAFKA_START=latest`, bundle 500 records / 50 ms, checkpoints every 30 s; fresh job and restarted TaskManager for every run; Redis candidates of model `als_20261224_2105` |
| Rates | 100, 500, 1000, 2000 events/s and "fast" (replayer as fast as possible, ~43,000/s) |
| Repeats | **3 per rate, the median is reported** (single runs in `delay_throughput_runs.csv`) |
| Delay | `written_at - last_sent_at` of each session's last snapshot (`scripts/measure_delay.py`), one value per session: 7,204 values per run |
| Throughput | 30,000 / (first send until the newest `written_at`). `flink_in_rate_max` is Flink's `numRecordsInPerSecond`; Flink averages it over 60 s, so it understates short bursts. Do not use it. |
| Behind | catch-up (newest `written_at` - newest `sent_at`) > 2 s |
| Run time | 2026-12-24 21:50 to 22:22 UTC (32 min) |

## API latency (`api_latency.csv`)

| | |
|---|---|
| API | 1 uvicorn worker (Dockerfile default), Redis pool of up to 50 connections, Redis on the same Docker network |
| Load generator | `scripts/load_test_api.py` on the **same laptop** (Windows Python 3.13, threads, one keep-alive connection per client), so it competes with the API for CPU |
| Cases | `found` = an existing session snapshot (10 items), `popular` = unknown session (fallback, 10 items); 1, 10, 50 parallel clients, 30 s each, k=10 |
| Run time | 2026-12-24 after the delay test (no stream load at the same time) |
