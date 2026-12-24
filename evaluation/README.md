# Evaluation (Member 4)

Everything here writes into `evaluation/results/` (small CSV and PNG files, committed; the
dashboard's Results tab shows them). Test conditions for every number: `results/test_conditions.md`.

| Script | What it measures | Output | Time (laptop, sample) |
|---|---|---|---|
| `evaluation/model_comparison.py` | Offline next-item accuracy on the test period | `model_comparison.csv`, `model_comparison.png` | ~25 s |
| `evaluation/model_comparison.py --ablation` | Which part of the hybrid helps (investigation) | `hybrid_ablation.csv` | ~50 s |
| `scripts/run_delay_throughput_test.py` | Stream delay and throughput per replay rate | `delay_throughput.csv`, `delay_vs_rate.png`, `throughput_vs_rate.png` | ~1 h |
| `scripts/load_test_api.py` | API requests/s and latency | `api_latency.csv` | ~4 min |

## Offline model comparison

```bash
pip install redis PyYAML matplotlib            # once, in your virtualenv
python evaluation/model_comparison.py           # needs Redis (candidates) and HDFS (model metadata) running
python evaluation/model_comparison.py --max-sessions 500   # quick check
python evaluation/model_comparison.py --ablation           # investigation
```

**Inputs:** `data/sample/sample_oct.csv` (events, cleaned with the silver rules); the Redis
candidates `popular`, `cand:item:*`, `cand:user:*` loaded by Member 2; the model's `metadata.json`
(WebHDFS on `127.0.0.1:9870`).

**Config values used** (`config/model.yml`): `split.active` and its dates (test = what is
evaluated, train..validation_to = the training window), `evaluation.k` (10), `event_weights`,
`score_weights`, `session.recommendations_top_k`. The hybrid uses the stream job's own defaults
(`recsys_logic.load_settings`, for example `filter_viewed = true`, 5 recent items, decay 0.8).

**Protocol:** each test session is replayed event by event; after event *i* each method
recommends 10 items from events 1..*i* only, and the target is the product of event *i*+1.
`all` counts every next product, `new` only next products not seen earlier in the session.
Metrics are `score_user` / `summarize` from `spark/jobs/batch/metrics.py`. Coverage = distinct
recommended products / products in the training window.

**Leakage guards** (asserted, the script stops on failure; output on the sample):

```
[PASS] ALS model trained before the test period: model als_20261224_2105 train_to=2019-10-28 < test_from=2019-10-29
[PASS] `popular` built from training days only: 100 of 100 scores equal the training-only popularity; equal to popularity incl. test days: False
[PASS] cand:item:* built from training sessions only: 1126 pairs of 50 random lists match the training-only co-view counts (0 mismatches); products co-viewed only in test days with a list: 0 of 2000 checked
[PASS] evaluation events inside the test period: 5052 sessions with >= 2 events; 23 sessions crossing the test start dropped
```

(Before this work the gold tables covered Oct 1 - Nov 23, including the sample test days. Maya's
`gold_tables.py` was re-run with `--train-from 2019-10-01 --train-to 2019-10-28` and Member 2's
`generate_candidates.py` + `load_redis.py` were re-run; no code was changed.)

### Results: 1 % October sample, test 29-31 Oct, 5,052 sessions

| method | HR@10 all | NDCG@10 all | HR@10 new | NDCG@10 new | coverage (all) |
|---|---|---|---|---|---|
| popularity | 0.0491 | 0.0259 | 0.0293 | 0.0144 | 0.0002 |
| als (per user only) | 0.0011 | 0.0006 | 0.0008 | 0.0005 | 0.0120 |
| co_view_last | 0.1315 | 0.0732 | **0.1873** | **0.1016** | 0.3518 |
| hybrid (production) | 0.0996 | 0.0553 | 0.1777 | 0.0986 | 0.3008 |
| hybrid_no_filter | **0.1518** | **0.0782** | 0.1693 | 0.0929 | 0.2983 |

27,517 prediction steps (`all`), 15,348 of them with a new next product (`new`).

### What this shows, and the investigation

- **Using the session works.** The session-based methods (co-view, hybrid) reach HR@10 0.13-0.19.
  Popularity reaches 0.03-0.05 and ALS-only about 0.001.
- **ALS-only is almost useless here** because only 170 of 5,052 test sessions (3.4 %) belong to a
  user with a `cand:user` list. On the 1,039 steps of those users ALS reaches HR@10 0.028
  (`hybrid_ablation.csv`, target `all_als_users`): still far below co-view (0.093).
- **The production hybrid does not beat co-view of the last item.** Two causes, measured with the
  ablation (same `recommend()`, one part switched off):
  1. **The viewed-items filter** (`FILTER_VIEWED=true`): 44 % of the next products are re-views,
     which the hybrid can never hit. With the filter off, the hybrid is the best method on `all`
     (0.152 vs 0.132).
  2. **The popularity and ALS components pull the ranking toward weaker items.** Without the
     popularity weight, the hybrid beats co-view on `new` (HR 0.1953 vs 0.1873). For users with
     an ALS list, the ALS weight (0.35) lowers the hybrid from 0.081 (no ALS) to 0.031: after
     scaling, the top ALS item gets 0.35 while the best co-view item gets at most 0.20, so ALS
     items take the top places.
- Reading the 5 most recent items is slightly better than only the last one (0.1777 vs 0.1728 on
  `new`).
- These are findings for the score weights (`config/model.yml`, Member 2) and the filter setting
  (Member 3); this branch changes neither (`docs/serving-questions.md`).

| ablation (target `new`) | HR@10 | NDCG@10 |
|---|---|---|
| hybrid (production) | 0.1777 | 0.0986 |
| hybrid_no_popularity | **0.1953** | **0.1078** |
| hybrid_no_als | 0.1809 | 0.1003 |
| hybrid_last_item_only | 0.1728 | 0.0962 |
| hybrid_co_view_only_last_item | 0.1949 | 0.1086 |
| co_view_last (baseline) | 0.1873 | 0.1016 |

## System tests (conditions: `results/test_conditions.md`)

### Delay and throughput (30,000 events per run, Flink parallelism 2, median of 3 runs)

| rate (events/s) | achieved send | processed (events/s) | catch-up (s) | delay p50 | p95 | p99 | max (ms) | runs behind |
|---|---|---|---|---|---|---|---|---|
| 100 | 100 | 99.9 | 0.22 | 217 | 290 | 324 | 442 | 0 of 3 |
| 500 | 500 | 497.6 | 0.29 | 391 | 642 | 799 | 959 | 0 of 3 |
| 1000 | 1000 | 831.6 | 6.07 | 4,224 | 6,825 | 7,479 | 8,042 | 3 of 3 |
| 2000 | 2000 | 894.3 | 18.54 | 11,018 | 17,955 | 18,847 | 19,397 | 3 of 3 |
| fast | 43,437 | 1,032.1 | 28.37 | 14,337 | 26,442 | 28,352 | 28,368 | 3 of 3 |

**Saturation on this laptop: between 500 and 1000 events/s** (largest processing rate measured
about 830-1,030 events/s). Above it a queue builds up inside Flink, so delay grows with the rate.
The Kafka consumer lag is not a reliable signal for this (serving-questions Q3); the catch-up time
is.

### API latency (one uvicorn worker, load generator on the same laptop, 30 s per cell, 0 errors)

| case | clients | requests/s | p50 (ms) | p95 | p99 | max |
|---|---|---|---|---|---|---|
| found | 1 | 807.8 | 1.15 | 1.69 | 2.29 | 7.65 |
| popular | 1 | 711.9 | 1.30 | 1.95 | 2.56 | 105.04 |
| found | 10 | 1,215.9 | 7.80 | 12.88 | 17.06 | 37.63 |
| popular | 10 | 1,055.8 | 9.04 | 14.87 | 18.91 | 31.53 |
| found | 50 | 1,213.4 | 39.55 | 57.23 | 67.77 | 145.04 |
| popular | 50 | 1,107.6 | 43.59 | 62.57 | 73.54 | 117.49 |

The single API process tops out at about 1,100-1,200 requests/s; more clients only add queueing
time. The popular fallback is slightly slower than a found session (a sorted-set read instead of
one string GET).
