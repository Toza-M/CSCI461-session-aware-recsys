# Serving and evaluation: open questions and decisions (Member 4)

Things the contract ([CONTRACT.md](CONTRACT.md)) does not define, proposed contract changes, and
requests for other members' files. Each item says what the code does **today** and who needs to
answer. Agreed answers go into CONTRACT.md through a PR.

## Proposed contract changes

| # | Proposal | What the code does now | Who |
|---|---|---|---|
| C1 | **`/health` returns `model_version`** (`{"status": "ok", "model_version": "als_..." \| null}`), read from Member 2's `model:version` key. Section 6 lists only `{"status": "ok"}`. | Implemented (asked for in the Member 4 brief). The extra field is additive: a client that reads only `status` still works. | contract, Member 2 |
| C2 | **`model:version`** should be listed in section 5 (it is already used by Flink, the loader and now `/health`; see batch-questions B3). | Read only. | contract |
| C3 | **Session id format.** The contract only says "string, minLength 1". The API accepts `^[A-Za-z0-9_-]{1,64}$` (REES46 `user_session` is a UUID) and returns 422 for anything else, so ids with `:` or spaces never reach a Redis key name. | Implemented. Add the pattern to section 6? | contract |
| C4 | **Dashboard reads Redis directly**, only to `SCAN` (COUNT 500, never `KEYS *`) for a few `rec:session:*` key names ("pick a recent session" helper), and `INFO`/`DBSIZE` for the System tab. Alternative: a new API endpoint `GET /sessions/recent`. | Implemented as the direct read (agreed with the team lead). Section 6/7 could mention it. | contract |
| C5 | ~~Product details (brand, category, price) in the dashboard.~~ Replaced by C6. | – | – |
| C6 | **Product labels (contract 0.3).** **REES46 has no product name column**: the only product fields are `product_id`, `category_id`, `category_code`, `brand` and `price`. The label is therefore built, never invented: `Brand` (first letter upper case) · last part of `category_code` · latest price, e.g. `Samsung · smartphone · $345`. No brand → category and price only (`Notebook · $512`); no category → `Samsung · $345`; no brand **and** no category → `Product <id>`. A price of 0 is left out. API items gain `name`, `brand`, `category`, `price`; `product_id` and `score` stay. | **Implemented in this branch.** New gold table `/recsys/gold/product_meta` (`spark/jobs/product_meta.py`, from silver) plus a CSV export (`scripts/export_product_meta.sh` → `data/product_meta/product_meta.csv`, git-ignored), mounted read-only into the api; the API reads it once at startup and falls back to `Product <id>` when the file or the id is missing (tested). | **Maya** (please confirm the new gold table and decide whether `run_data_layer.sh` should call the export), contract |

## Changes in other members' files (done or requested)

| # | File | Change | Status |
|---|---|---|---|
| F1 | `docker-compose.yml` (Member 1) | `dashboard` mounts `./evaluation/results:/app/results:ro` (Results tab) | **Done in this branch** (agreed), please review |
| F2 | `config/model.yml` `score_weights` (Member 2) | The offline comparison shows the hybrid is pulled down by the popularity weight (0.10) and, for users with an ALS list, by the ALS weight (0.35): without popularity, HR@10 on new items goes from 0.1777 to 0.1953, above the co-view baseline (0.1873). Consider lowering both. See `evaluation/README.md`. | Requested, not changed |
| F3 | Flink `FILTER_VIEWED` (Member 3, stream-questions S5) | 44 % of the next products in test sessions are re-views; with the filter on, the hybrid can never hit them (HR@10 all 0.0996 vs 0.1518 without the filter). | Requested decision, not changed |
| F5 | `docker-compose.yml` (Member 1) | `api` gets `PRODUCT_META_PATH` and mounts `./data/product_meta:/app/product_meta:ro` (C6) | **Done in this branch**, please review |
| F6 | `scripts/run_data_layer.sh` (Maya) | The `sample` mode reads the sample name from `config/model.yml` (`data.sample`) and uploads it to `/recsys/raw/sample_<name>/` next to the old sample; the gold step gets `--train-from/--train-to` from the active split (`split.<active>.train_from` .. `validation_to`), so gold never sees test days. | **Done in this branch**, please review |
| F4 | Gold window (Maya, batch-questions B2) | `gold_tables.py --train-from 2019-10-01 --train-to 2019-10-28` was **run** (no code change), then Member 2's `generate_candidates.py` and `load_redis.py`, so the Redis candidates contain no test days. The leakage guards in `evaluation/model_comparison.py` check this. For the full data the default window (to 2019-11-23) already matches. | Done |

## Needs an answer

| # | Question | What the code does now | Who |
|---|---|---|---|
| Q1 | Contract Q1 (placeholder API differs from section 6). | **Answered**: the API now follows section 6 (`/recommendations`, JSON snapshot, integer ids, `k` 1-100, all 8 fields, validated against the schema in the tests). | close |
| Q2 | Contract Q8: how the paper reports delay. | p50, p95, p99, max and average of `written_at - last_sent_at`, one value per session (the session's last snapshot, as `measure_delay.py` reads it), median of 3 runs per replay rate. | Member 4 (decided, team to confirm) |
| Q3 | **Kafka consumer lag is not a useful "falling behind" signal** here: Flink's Kafka reader pulls the messages into its own buffers at once. Measured: at 1000 events/s `pendingRecords` stayed 0 in 2 of 3 runs although the job finished 6 s after the last send; it only showed thousands of messages at 2000/s and "fast". | The test uses the **catch-up time** (newest `written_at` - newest `sent_at`) instead; a run is "behind" when it is more than 2 s. The lag is still recorded. | Member 3 (FYI) |
| Q4 | A negative `delay_ms` is possible in theory if the replayer and Flink clocks differ (both run on the same Docker host, so it was never seen). | The API returns the value as it is (the schema would reject a negative value; better visible than hidden). | Member 1, Member 3 |
| Q5 | `/health` 503 can take ~4 s when the Redis **container is stopped**: Docker's DNS fails to resolve `redis`, and that lookup is not covered by the 0.5 s socket timeout. When Redis is slow or hung, the timeout applies. | Accepted. | – |
