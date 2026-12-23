# Stream processing: open questions and decisions (Member 3)

Things the contract ([CONTRACT.md](CONTRACT.md)) does not define, or where the Flink job had to
choose something. Each item says what the job does **today** and who needs to answer. Nothing
here changes the contract; agreed answers go into CONTRACT.md through a PR.

## Needs an answer

| # | Question | What the job does now | Who |
|---|---|---|---|
| S1 | **Where does Flink get `model_version`?** The snapshot schema requires it (`als_YYYYMMDD_HHMM`), but no Redis key holds it. | Reads the string key **`model:version`** (PROPOSED, setting `MODEL_VERSION_KEY`). The Redis loader should write it together with the candidate keys. The test seed script writes a TEST value. | Member 2 |
| S2 | **Contract Q6: what to write before a model is loaded?** | Proposal implemented: if `model:version` is missing, Flink writes **nothing** (counter `skipped_no_model_version`), so the API falls back to `popular`. | Member 3, Member 4 |
| S3 | **Contract Q3: how is `session_similarity` computed?** | It is **0 for every item**, so the best possible score is 0.65 (0.35 + 0.20 + 0.10). Options: (a) cosine of ALS item factors with the session's items, which needs the item factors in Redis (a new key); (b) drop the component and move its weight. | Member 2, Member 3 |
| S4 | **The popularity fallback has no `source` field.** The brief asked for `source = "popular"`, but the snapshot schema forbids extra fields. | A session with no co-view and no ALS candidates still gets a snapshot, built from `popular` only. The API answers `source: "session"` for it. If the dashboard must show this, the schema needs a new field. | Member 4 |
| S5 | **Should items already viewed in the session be removed?** | Yes by default (`FILTER_VIEWED=true`); purchased items are always removed. Careful: if the evaluation counts "the next item the user clicks", users often re-view items, so filtering lowers the hit rate. | Member 4 (evaluation), Member 3 |
| S6 | **When does a session end?** The contract has a 30-minute Redis TTL (`session.ttl_seconds`) but no session gap. | A pause of more than **30 minutes of event time** starts a new session (setting `SESSION_GAP_MS`). Should this become `session.gap_minutes` in `config/model.yml`? | Member 2 (owner of model.yml) |
| S7 | **Parallelism.** The brief said 2 task slots; the TaskManager has **4**. | Default 2 (as in the brief and `parallelism.default`). Measured: at 1,000 events/s parallelism 2 cannot keep up (average delay 2.4 s and growing), parallelism 4 can (0.6 s). Should the default be 4 (one task per Kafka partition)? | Member 1, Member 3 |
| S8 | **Shared files changed** (Member 1's): `docker-compose.yml` mounts a `flink-checkpoints` volume at `/opt/flink/checkpoints` on both Flink services, and `flink/Dockerfile` creates that folder owned by the `flink` user (otherwise the job cannot write checkpoints). | Done in this branch, please review. | Member 1 |
| S9 | **TaskManager metaspace.** After about 8 cancel-and-resubmit cycles the TaskManager died with `OutOfMemoryError: Metaspace` (each submission loads the Kafka and SQL classes again). | Workaround: `docker compose restart flink-taskmanager`. A fix would be a larger `taskmanager.memory.jvm-metaspace.size` in compose. | Member 1 |
| S10 | **Test candidates.** `cand:user:*` from the seed script exists only for users of the replay files who are also in the October sample (1,262 users). Real ALS keys must respect the Redis memory limit (contract Q2). | TEST data only. | Member 2 |

## Decided in the job (tell me if you disagree)

| # | Decision | Why |
|---|---|---|
| D1 | Contract **Q7**: a session keeps its last **100** `event_id`s for de-duplication, for as long as the session state lives (until 30 min of event time after its last event). | Small state; tested with two replayers sending every event twice (12,000 duplicates detected, snapshots identical). |
| D2 | Contract **Q5**: the job applies Maya's silver rules to live events (missing fields, unknown `event_type`, missing or negative price are rejected; price 0 is kept). | Same data in batch and stream. |
| D3 | Co-view signal: the `cand:item:*` lists of the **5** most recent distinct items, each scaled to [0, 1], weighted by the item's event weight (view 1, cart 3, purchase 5) times **0.8^k** for the k-th most recent item. | The brief asked for recency weighting; 5 lists keep it to one Redis round trip. Settings `CO_VIEW_ITEMS`, `RECENCY_DECAY`. |
| D4 | Consumer group `flink-recsys`; Kafka is read through a Flink SQL table so watermarks are made per partition. | The first version (watermark after the source) dropped 38 of 30,000 new events as late at 1,000 events/s; now 0. |
| D5 | PyFlink bundles of 500 records / 50 ms (Flink default 100,000 / 1,000 ms). | Delay at 100 events/s went from about 6.8 s to about 0.3 s. |
