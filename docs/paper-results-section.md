# Results (draft paper section, Member 4)

All numbers come from `evaluation/results/`, measured on one laptop (Intel Core Ultra 9 285H, 16
cores, 31 GB RAM; Docker Desktop with 16 CPUs and 15 GB). Full conditions are in
`evaluation/results/test_conditions.md`.

## Recommendation quality

We evaluate next-item prediction on the test days of the 1 % October sample (29–31 October;
5,052 sessions, 27,517 prediction steps). All candidates were built from 1–28 October only. Four
checks in the evaluation code confirm this before anything is scored: the ALS model's training
end date; that `popular` scores equal the training-only popularity; that 50 random co-view lists
equal the training-only co-view counts; and that every evaluated event lies in the test period.
Each session is replayed event by event. After each event, every method recommends 10 products
using only the session so far, and we check whether the next product is among them. We report the
result for every next product (*all*) and for products not yet seen in the session (*new*). The
hybrid is evaluated with the same code that runs in the Flink job.

**Table 1.** Next-item prediction, k = 10 (`model_comparison.csv`, Figure 1 `model_comparison.png`).

| Method | HR@10 all | NDCG@10 all | HR@10 new | NDCG@10 new | Coverage |
|---|---|---|---|---|---|
| Popularity | 0.049 | 0.026 | 0.029 | 0.014 | 0.0002 |
| ALS per user | 0.001 | 0.001 | 0.001 | 0.001 | 0.012 |
| Co-view of last item | 0.132 | 0.073 | **0.187** | **0.102** | 0.352 |
| Hybrid (production) | 0.100 | 0.055 | 0.178 | 0.099 | 0.301 |
| Hybrid, viewed items allowed | **0.152** | **0.078** | 0.169 | 0.093 | 0.298 |

Using the session clearly helps. The session-based methods hit the next product three to six
times more often than popularity, and ALS alone almost never does: only 3.4 % of test sessions
belong to a user who has an ALS list. However, the production hybrid does **not** beat co-view of
the last item. An ablation with the same scoring code (`hybrid_ablation.csv`) explains why.

- **The filter on viewed items.** 44 % of next products are re-views, which the filtered hybrid
  cannot hit. With the filter off, the hybrid is the best method on *all*.
- **The popularity and ALS weights.** Without the popularity weight, the hybrid reaches HR@10 =
  0.195 on *new*, above co-view (0.187). For users with an ALS list, the ALS weight lowers the
  hybrid's HR@10 from 0.081 to 0.031.

The score weights are therefore the first thing to tune.

## Delay and throughput

We replay the same 30,000 events (7,204 sessions) of the November replay sample at fixed rates,
with a fresh Flink job (parallelism 2) for every run. Each rate runs three times and we report the
median. Delay is `written_at − last_sent_at`, measured on each session's last snapshot.

**Table 2.** Streaming delay and throughput (`delay_throughput.csv`; Figures 2 and 3,
`delay_vs_rate.png`, `throughput_vs_rate.png`).

| Rate (events/s) | Processed (events/s) | p50 (ms) | p95 (ms) | p99 (ms) | Catch-up (s) |
|---|---|---|---|---|---|
| 100 | 100 | 217 | 290 | 324 | 0.2 |
| 500 | 498 | 391 | 642 | 799 | 0.3 |
| 1000 | 832 | 4,224 | 6,825 | 7,479 | 6.1 |
| 2000 | 894 | 11,018 | 17,955 | 18,847 | 18.5 |
| As fast as possible (≈ 43,000) | 1,032 | 14,337 | 26,442 | 28,352 | 28.4 |

Up to 500 events/s the job keeps up: recommendations are updated within about 0.4 s (p50) and
0.8 s (p99) of the event being sent. At 1000 events/s and above, all runs fall behind. The job
processes at most about 830–1,030 events/s, so a queue builds up and the delay grows to seconds.
On this laptop, with parallelism 2, the saturation point therefore lies **between 500 and 1000
events/s**. This is a property of this setup, not a general limit.

## Serving latency

**Table 3.** API latency for 10 recommendations (`api_latency.csv`; 30 s per cell, 0 errors).

| Clients | Session found: req/s, p50 / p99 (ms) | Popular fallback: req/s, p50 / p99 (ms) |
|---|---|---|
| 1 | 808, 1.2 / 2.3 | 712, 1.3 / 2.6 |
| 10 | 1,216, 7.8 / 17.1 | 1,056, 9.0 / 18.9 |
| 50 | 1,213, 39.6 / 67.8 | 1,108, 43.6 / 73.5 |

One API process answers in about 1 ms without load and serves about 1,200 requests per second.
More clients add only queueing time. The API read is small compared with the streaming delay.

## Limitations

Everything ran on a single laptop with one HDFS DataNode, one Kafka broker and one Flink
TaskManager, so the throughput numbers describe this machine, not a cluster. The quality results
use a 1 % sample that was drawn by session, which leaves most users with very short histories and
weakens ALS. Full-data results may differ. Users were simulated by replaying recorded events
instead of real visitors, and the load generator shared the CPU with the system it measured.
Each rate was measured three times, which limits how precisely the saturation point is known.
