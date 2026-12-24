# Batch model guide (Member 2): ALS, candidates, Redis

How to run the batch model and what it produced. Concepts: [BATCH_STUDY_NOTES.md](BATCH_STUDY_NOTES.md).
Open points: [batch-questions.md](batch-questions.md). Interfaces: [CONTRACT.md](CONTRACT.md)
sections 3-5.

## What it does

```
silver/events_clean ─► prepare_data ─► train_als ─► generate_candidates ─► load_redis
   (Maya, HDFS)        splits by date   grid → best    Parquet lists        cand:user:*, cand:item:*,
                       /recsys/tmp/     → final model  in the model folder  popular, model:version
                       member2          → test once
gold/co_view, gold/popularity (Maya) ───────────────────► (cand:item, popular)
```

| File (`spark/jobs/batch/`) | Job |
|---|---|
| `common.py` | Reads `config/model.yml`, Spark session, small HDFS text files, table printing |
| `prepare_data.py` | Event weights → one rating per (split, user, item); 32-bit id check; leakage check; counts |
| `metrics.py` | HitRate@k, NDCG@k, coverage (pure Python, importable by Member 4) + Spark evaluation + baselines |
| `tests/test_metrics.py` | 10 unit tests, including a hand-computed NDCG |
| `train_als.py` | Grid on train → validation, best by NDCG@10, final fit, one test evaluation, save model |
| `generate_candidates.py` | ALS top 100 per user, co-view top 50 per item, popular top 100 → Parquet |
| `load_redis.py` | Parquet → Redis sorted sets (tmp key + RENAME), `model:version`, verification |
| `scripts/run_batch.sh` | All four jobs in order, stops at the first failure |

Every setting is in `config/model.yml`: `batch` (paths), `split` (dates, `active: sample | full`),
`als` (grid, seed, rating scale, final fit), `evaluation` (k, exclusion), `candidates` (list sizes,
`user_min_items`). The code has no dates, paths or hyperparameters of its own.

## How to run

```bash
docker compose up -d
bash scripts/run_data_layer.sh sample     # Maya's data layer, if HDFS is empty
bash scripts/run_batch.sh                 # about 8 minutes on the 1 % October sample
```

Each step by hand (inside `spark-master`; add `MSYS_NO_PATHCONV=1` in Git Bash on Windows):

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark-apps/batch/prepare_data.py
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark-apps/batch/train_als.py
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark-apps/batch/generate_candidates.py [MODEL_VERSION]
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark-apps/batch/load_redis.py [MODEL_VERSION]
# reproducibility check: one model on train, scored on validation, nothing saved
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark-apps/batch/train_als.py --single 64 0.1 40 10
# unit tests (laptop, needs pytest only)
python -m pytest spark/jobs/batch/tests -q
```

Outputs:

- `/recsys/tmp/member2/{interactions,session_views}`: prepared splits (scratch).
- `/recsys/models/als/<model_version>/`: `ALSModel.save()` (`metadata/`, `userFactors/`,
  `itemFactors/`), `metadata.json`, `runs.csv` (every grid run), `results.csv` (test table) and
  `candidates/{user,item,popular}` (40 MB on the sample).

## Results on the 1 % October sample (split `sample`)

Model `als_20261224_2105`. All numbers are copied from the run output.

### Data and split

| split | dates | events | user-item pairs | users | items |
|---|---|---|---|---|---|
| train | 2019-10-01 .. 10-25 | 344,398 | 224,672 | 72,274 | 45,377 |
| validation | 10-26 .. 10-28 | 39,361 | 25,474 | 8,407 | 11,647 |
| test | 10-29 .. 10-31 | 35,526 | 23,315 | 7,910 | 10,904 |
| train + validation | 10-01 .. 10-28 | 383,759 | 250,049 | 80,240 | 48,289 |

Only **5.3 %** of test users (421 of 7,910) appear in train + validation. The sample was taken by
session, so most users show up once: the median user has **2** training items and **48 %** have
only one. ALS can only be scored on those 421 users; the other 94.7 % are cold start (served by
co-view and `popular` live).

### Validation (grid: 12 runs, trained on train)

| run | rank | regParam | alpha | HR@10 | NDCG@10 | coverage | train s |
|---|---|---|---|---|---|---|---|
| **12** | **64** | **0.1** | **40** | **0.1610** | **0.0764** | 0.0153 | 43.8 |
| 10 | 64 | 0.01 | 40 | 0.1519 | 0.0732 | 0.0153 | 40.5 |
| 3 | 16 | 0.1 | 10 | 0.1542 | 0.0685 | 0.0037 | 6.7 |
| 8 | 32 | 0.1 | 40 | 0.1542 | 0.0676 | 0.0091 | 11.3 |
| 6 | 32 | 0.01 | 40 | 0.1429 | 0.0667 | 0.0084 | 11.2 |
| 11 | 64 | 0.1 | 10 | 0.1383 | 0.0652 | 0.0131 | 46.8 |
| 1 | 16 | 0.01 | 10 | 0.1406 | 0.0648 | 0.0038 | 11.0 |
| 9 | 64 | 0.01 | 10 | 0.1406 | 0.0641 | 0.0134 | 49.1 |
| 7 | 32 | 0.1 | 10 | 0.1361 | 0.0640 | 0.0072 | 11.7 |
| 5 | 32 | 0.01 | 10 | 0.1406 | 0.0637 | 0.0072 | 12.0 |
| 4 | 16 | 0.1 | 40 | 0.1270 | 0.0598 | 0.0048 | 6.3 |
| 2 | 16 | 0.01 | 40 | 0.1293 | 0.0578 | 0.0048 | 7.3 |
| popularity baseline | | | | 0.1293 | 0.0428 | 0.0002 | |
| co-view baseline | | | | 0.1088 | 0.0530 | 0.0394 | |

441 validation users; maxIter 10 everywhere. Best: rank 64, regParam 0.1, alpha 40. It sits at the
edge of the grid (largest rank), so a larger rank might do better (batch-questions D4).

### Test (final model on train + validation, evaluated once; 421 users)

| model | relevant | HR@10 | NDCG@10 | coverage | users |
|---|---|---|---|---|---|
| **ALS** | all | **0.1520** | **0.0819** | 0.0141 | 421 |
| popularity | all | 0.1140 | 0.0449 | 0.0002 | 421 |
| co-view | all | 0.1069 | 0.0393 | 0.0363 | 421 |
| **ALS** | purchase only | **0.2500** | **0.1924** | 0.0043 | 28 |
| popularity | purchase only | 0.0714 | 0.0216 | 0.0002 | 28 |
| co-view | purchase only | 0.0357 | 0.0225 | 0.0042 | 28 |

With the default setting (re-visited items count), **ALS beats both baselines**: NDCG@10 +82 % over
popularity and +108 % over co-view. The purchase-only numbers rest on 28 users and are not reliable.

### Where ALS loses: only new items (`exclude_train_items: true`)

| model | relevant | HR@10 | NDCG@10 | coverage | users |
|---|---|---|---|---|---|
| ALS | all | 0.0613 | 0.0234 | 0.0147 | 375 |
| popularity | all | 0.1040 | 0.0406 | 0.0002 | 375 |
| co-view | all | **0.1200** | **0.0480** | 0.0344 | 375 |
| ALS | purchase only | 0.0476 | 0.0205 | 0.0037 | 21 |
| popularity | purchase only | 0.0952 | 0.0288 | 0.0002 | 21 |
| co-view | purchase only | 0.0476 | **0.0300** | 0.0034 | 21 |

When items the user already had are removed from both the list and the relevant set, ALS is
**worse than both baselines**. What a short analysis (pyspark) of the 421 known test users showed:

- Only 8.0 % of their test user-item pairs (106 of 1,323) are items they already had, and ALS fills
  only 9.0 % of their top-10 slots with such items. But removing them cuts ALS's HitRate from 0.152 to
  0.061. So **most ALS hits are re-visits**: ALS is good at "you looked at this, here it is again".
- For new items ALS has too little to learn from: the median user has 2 training items, and 48 %
  of users have only one. A user factor learned from 1-2 items barely differs from the item
  factors themselves. Co-view needs only the items themselves and uses what other sessions viewed
  together, so it finds new items better on sparse data.
- Expected on the full data (not measured yet): users have many more events, so ALS should do
  better on new items. That has to be shown with the full run (batch-questions B10), not assumed.
- For the live system this supports the design: ALS candidates (re-engagement) and co-view
  candidates (discovery) are combined by the Flink score, rather than relying on ALS alone.

## Checks (real output in the PR)

| # | Check | Result |
|---|---|---|
| 1 | Unit tests (`pytest spark/jobs/batch/tests`) | 10 passed, including NDCG of A B C D vs {B, D} = 0.650921 by hand |
| 7 | End to end `run_batch.sh` on the sample | exit 0 in 498 s (prepare 20 s, train ~6.5 min, candidates 58 s, load 28 s) |
| 8 | Leakage | train 10-01 00:03:03 .. 10-25 23:51:21 < validation 10-26 00:00:39 .. 10-28 23:58:50 < test 10-29 00:00:13 .. 10-31 23:59:34; 0 events on or after the test start in train/validation |
| 9 | Reproducibility | `--single 64 0.1 40 10` twice: HR 0.160998, NDCG 0.076396, coverage 0.015338 and the same top-5 lists both times (= grid run 12); two full runs gave identical tables |
| 10 | Redis hand-off | `cand:user:*` 41,366 keys = users generated; 5 random users identical to Parquet (items, scores, order); `popular` identical; `ZREVRANGE ... WITHSCORES` gives product ids best first (100 / 50 / 100 members); no TTL; no `:tmp` keys left; `model:version` = `als_20261224_2105` |
| – | Re-run safety | second load: same 88,762 keys, 0 stale keys, 132 MB of 1 GB, 0 evictions |
| – | Stop on failure | a step that fails (missing config) prints the error and the script exits 1 |

Redis after the load: 88,762 keys, **132 MB** used of 1 GB. The first load also deleted 521 TEST
`cand:user:*` keys left by `scripts/seed_redis_candidates.py`.

## Troubleshooting

- **`no model in /recsys/models/als`**: run `train_als.py` before candidates/loader.
- **`ids do not fit in a 32-bit int`**: an id mapping table is needed (none is built; batch-questions D1).
- **`Removing worker ... no heartbeat`** in the spark-master log: Docker Desktop paused the
  worker for a minute (seen once). Spark re-runs the lost tasks and the job still finishes, only
  slower.
- **Redis verification FAIL**: the job exits 1; check `docker compose exec redis redis-cli INFO memory`
  (evictions mean `maxmemory` is too small for the number of `cand:user:*` keys, contract Q2).
