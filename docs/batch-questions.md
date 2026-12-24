# Batch model: open questions and decisions (Member 2)

Things the contract ([CONTRACT.md](CONTRACT.md)) does not define, or where the batch jobs in
`spark/jobs/batch/` had to choose something. Each item says what the code does **today** and who
needs to answer. Nothing here changes the contract; agreed answers go into CONTRACT.md through a PR.

## Needs an answer

| # | Question | What the code does now | Who |
|---|---|---|---|
| B1 | **`gold/user_item_interactions` has no time column**, so it cannot be split into train / validation / test by date. | The batch jobs read **`silver/events_clean`** (it has `event_time`) and build the per-split ratings themselves with the same `event_weights`. Gold interactions is not used. Should gold keep a date column, or is reading silver the agreed way? | Maya |
| B2 | **Gold window vs the sample split.** `gold_tables.py` defaults to 2019-10-01 .. 2019-11-23. On the full data that is exactly train + validation (good). On the October sample it also covers the **sample test days (Oct 29-31)**, so `cand:item:*` and `popular` loaded from gold have seen the sample test period. | Loaded as the contract says (gold is the source). The **evaluation** baselines do not use gold: they are rebuilt from the training split only, so the reported numbers have no leakage. Fix for the sample: `spark-submit /opt/spark-apps/gold_tables.py --train-from 2019-10-01 --train-to 2019-10-28` (a run with arguments, no code change). OK to run it? | Maya, Member 2 |
| B3 | **`model:version` key** (Member 3's S1). | Adopted: the loader writes the plain string key `model:version` (for example `als_20261224_2052`) **after** all candidate sets are loaded. CONTRACT.md section 5 should list it. | Member 3, contract |
| B4 | **Redis memory (contract Q2).** | `cand:user:*` only for users with **>= 2 distinct items** in the final training data (`candidates.user_min_items`). Sample: 41,366 users + 47,394 items + popular = 88,762 keys, **132 MB** of 1 GB, 0 evictions. Full data not measured yet (see B10). | Member 2, Member 1 |
| B5 | **`exclude_train_items` default.** Should "relevant" count items the user already had in training (re-visits)? | Default **false**: re-visited items count, because the live system re-shows them. Both numbers are reported. With **true**, ALS falls **below** the popularity and co-view baselines on the sample (see the guide). Which number does the paper headline? | Member 4 |
| B6 | **Event weights** (contract section 4, view 1 / cart 3 / purchase 5) are still marked PROPOSED. | Used as they are; rating = `log1p(sum of weights)` (`als.rating_scale`). Owner (Member 2) to confirm in the contract. | Member 2 |
| B7 | **Split dates (contract Q4).** | Full: train 2019-10-01..11-15, validation 11-16..11-23, test 11-24..11-30, final model on train + validation = Oct 1 - Nov 23 (as Q4 proposes). Sample (October only): train 10-01..10-25, validation 10-26..10-28, test 10-29..10-31. Recorded in `metadata.json`. | Member 4 |
| B8 | **Paths not in the contract table.** | Prepared splits in `/recsys/tmp/member2/` (scratch, overwritten each run). Candidate Parquet in `/recsys/models/als/<model_version>/candidates/{user,item,popular}`. `metadata.json` keeps the contract fields at the top level and the metrics under `metrics` (plus `runs.csv`, `results.csv` next to it). Add these to CONTRACT.md section 3? | Member 4, contract |
| B9 | **`session_similarity` (contract Q3, Member 3's S3).** | Not produced by the batch jobs. The ALS item factors are saved in the model folder (`itemFactors/`) if option (a) is chosen; putting them in Redis needs a new key and memory (48k items x 64 floats on the sample). | Member 2, Member 3 |
| B10 | **Full data.** Only the 1 % October sample is in HDFS. | The code switches with `split.active: full` in `config/model.yml` only. Running it needs Maya's `run_data_layer.sh full` first, which **replaces** the shared silver/gold tables (about 14 GB of CSV). Not done yet: waiting for an OK. | Member 2 (asks the team) |
| B11 | **Session gap setting (Member 3's S6)**: should `session.gap_minutes` go into `config/model.yml`? | Not added: the Flink job reads `SESSION_GAP_MS`, and a config key nobody reads would be misleading. Can be added together with the Flink change. | Member 3, Member 2 |

## Decided in the code (tell me if you disagree)

| # | Decision | Why |
|---|---|---|
| D1 | **No id mapping table.** `prepare_data.py` checks that every `user_id` and `product_id` fits a 32-bit int (ALS needs that) and stops with a clear message if not. | Sample maximum: user 566,279,180, product 60,500,009 (limit 2,147,483,647). Mapping code that is never used would be untested code. |
| D2 | **Evaluation users = users of the evaluation period who also appear in the training data.** The others (cold start) are skipped and their share is reported. | ALS cannot score unknown users. On the sample only about 5 % of test users are known (the sample was taken by session), so ALS numbers cover about 420 users. |
| D3 | **Best model by validation NDCG@10**, final model retrained on train + validation (`als.final_fit_on`), test used once. | As the brief says; never tuned on test. |
| D4 | **Grid kept as in the brief** (rank 16/32/64 x reg 0.01/0.1 x alpha 10/40, maxIter 10 = 12 runs). | Fits in memory on the sample (2 GB executors). The best run is at rank 64, the edge of the grid: a larger rank may be better but costs more memory and time. |
| D5 | **Stale keys are deleted.** After loading, `cand:user:*` / `cand:item:*` keys not in the new load are removed. | Otherwise keys from an older model or the TEST seed script (Member 3's S10) would be served as if they were current. The first load removed 521 such TEST keys. |
| D6 | **Shared-file change:** `spark/Dockerfile` (Member 1) installs `PyYAML==6.0.1` (one-line change, allowed by the brief). | The jobs read `config/model.yml`. |
