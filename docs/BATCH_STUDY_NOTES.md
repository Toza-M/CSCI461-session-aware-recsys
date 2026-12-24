# Batch model study notes (Member 2)

Plain-English notes on the ideas behind `spark/jobs/batch/`, so every line can be explained in the
review. Code: [batch-guide.md](batch-guide.md). Open points: [batch-questions.md](batch-questions.md).

## 1. What the batch model is for

The live system (Flink, Member 3) has to answer within milliseconds which products to show in a
session. It cannot train a model per click. So the slow work happens **in batch**, once a day:

- learn from the past which products each user is likely to want (ALS),
- precompute short candidate lists and put them in Redis,
- the stream job only re-ranks those few hundred candidates using what happens in the session.

## 2. Implicit feedback and the rating

REES46 has no star ratings, only behaviour: `view`, `cart`, `purchase`. That is **implicit
feedback**. A behaviour is evidence of interest, and missing behaviour is not evidence of dislike
(the user may never have seen the item).

- Each event gets a weight from `config/model.yml` (view 1, cart 3, purchase 5).
- Per (user, item) the weights are summed: `weight`.
- ALS learns from `rating = log1p(weight) = ln(1 + weight)`. The log stops one item viewed 200 times
  from dominating the user, while 0 views still means 0.

## 3. How ALS works (matrix factorisation)

Imagine a huge table: one row per user, one column per item, the rating in the cells. Almost every
cell is empty. ALS (Alternating Least Squares) finds for every user a short vector of `rank`
numbers (for example 64) and the same for every item, so that **user vector · item vector** is high
for items the user interacted with. The numbers are "taste factors" nobody labels by hand.

"Alternating": fix the item vectors and solve the best user vectors (a least-squares problem with
an exact answer), then fix the users and solve the items, and repeat `maxIter` times. Each half
step is independent per user (or per item), which is why Spark can spread it over many machines.

**Implicit mode** (Hu, Koren, Volinsky 2008), `implicitPrefs=True`:

- every cell becomes a 0/1 *preference* (did the user interact at all?),
- with a *confidence* `1 + alpha * rating`. Seen items count a lot, unseen cells count a little,
  but they all count, so the model also learns what users ignore.

The settings:

| Parameter | Meaning | Grid |
|---|---|---|
| `rank` | length of the factor vectors: more = finer tastes, more memory, risk of over-fitting | 16, 32, 64 |
| `regParam` | penalty on large factor values: more = simpler model, less over-fitting | 0.01, 0.1 |
| `alpha` | how much more an observed interaction counts than an empty cell | 10, 40 |
| `maxIter` | alternating rounds | 10 |
| `nonnegative` | factors >= 0 (easier to read, sometimes more stable) | true |
| `seed` | fixes the random start, so training twice gives the same model | 42 |
| `coldStartStrategy="drop"` | users/items unseen in training are dropped instead of giving NaN | – |

## 4. Why the split is by time, never random

The model will be used on the **future**. A random split would put some of a user's November clicks
in training and others in test: the model would "know the future" and look better than it is
(**leakage**). So:

```
train (oldest) | validation | test (newest, = the period the replayer streams later)
```

- **train**: fit each candidate model of the grid.
- **validation**: pick the best grid settings.
- **test**: measured **once**, on the final model. Never used to choose anything, otherwise the test
  number is optimistic too.
- The final model is retrained on train + validation (more recent data), still without test.

`prepare_data.py` proves it with a query: last train event < first validation event and last
validation event < first test event, and 0 training events on or after the test start date.

## 5. The metrics

For each evaluated user: the model's top **k = 10** list vs the items the user really touched in
the evaluation period ("relevant").

- **HitRate@10**: 1 if at least one relevant item is in the top 10, else 0; averaged over users.
- **NDCG@10** (Normalised Discounted Cumulative Gain): hits near the top count more.
  `DCG = sum over hit positions i of 1 / log2(i + 1)` (position 1 counts 1, position 2 0.63,
  position 3 0.5 ...). Divided by the best possible DCG for that user, so 1.0 = perfect order.
  Worked example (also a unit test): list A B C D, relevant {B, D}:
  DCG = 1/log2(3) + 1/log2(5) = 0.6309 + 0.4307 = 1.0616; ideal (2 hits at the top)
  = 1 + 0.6309 = 1.6309; NDCG = 0.6509.
- **Coverage**: distinct items recommended to all users / items in the catalogue. Popularity
  recommends the same 10 items to everyone (coverage near 0); a good personal model covers more.
- **Purchase-only**: the same with relevant = purchased items only (stricter, fewer users).
- **Why not RMSE**: RMSE measures how well the model predicts a rating *value*. With implicit data
  there is no true rating to predict, and the product shows a ranked list, so ranking metrics
  measure what the user experiences.

**Cold start**: users who never appear in training get no ALS vector. They are skipped (and their
share reported), not counted as zero. Live, they are served by `popular` and co-view.

**exclude_train_items**: if true, items the user already had in training are removed from the list
and from the relevant set, so only *new discoveries* count. Default false, because the live system
does re-show items (people come back to products they looked at).

## 6. Baselines (is ALS worth it?)

A model is only interesting if it beats something simple, computed on the **same users**:

- **Popularity**: the 10 items with the highest total weight in training, the same for everyone.
- **Co-view** (item-to-item): items viewed in the same sessions as the user's training items.

## 7. Candidates and Redis

- `cand:user:{user_id}`: ALS top 100 (`recommendForUserSubset`), only for users with >= 2 items
  (memory, contract Q2).
- `cand:item:{product_id}`: top 50 co-viewed items from Maya's `gold/co_view`.
- `popular`: top 100 from `gold/popularity`.

All are **sorted sets** (member = product id, score = model score): Redis keeps them ordered, so
`ZREVRANGE key 0 9` gives the best 10 in one fast call.

**Atomic replace**: write `key:tmp`, then `RENAME key:tmp key`. RENAME is a single atomic step, so
the stream job never reads a half-written list, and running the loader twice gives the same
result (idempotent). `model:version` is set last.

**foreachPartition + pipelines**: each Spark partition opens **one** Redis connection (opening one
per row would be thousands of connections) and sends commands in batches (a pipeline sends 2,000
commands and waits for all the answers once, instead of 2,000 round trips).

## 8. Likely TA questions

1. **Why ALS and not a neural model?** ALS is the standard collaborative-filtering method in Spark
   MLlib, scales by distributing the per-user / per-item solves, handles implicit feedback
   natively and trains in seconds to minutes. The project's focus is the real-time pipeline; the
   batch model only has to produce good candidates.
2. **What does `implicitPrefs=True` change?** Ratings become confidence weights on a 0/1
   preference, and every empty cell is used as weak negative evidence (section 3).
3. **How did you avoid data leakage?** Time-based split, test period never in any training data,
   hyperparameters chosen on validation, test used once; a query checks the date bounds; the
   evaluation baselines are also built from training data only.
4. **Why NDCG and HitRate and not RMSE?** Section 5: the output is a ranked list and there is no
   true rating value in implicit data.
5. **What happens with a new user?** No ALS vector (cold start). Skipped in evaluation, share
   reported; live, served by co-view of the session's items and `popular`.
6. **How do you know training is reproducible?** Fixed `seed`; trained twice with the same settings
   and got identical metrics and recommendations (batch-guide.md, check 9).
7. **How do Redis readers avoid half-loaded data?** `key:tmp` + atomic `RENAME`, version key set
   last, stale keys deleted after the load.
8. **Did ALS beat the baselines?** Answer with the real table in batch-guide.md, including where it
   did **not** (new-items-only evaluation) and why (section "Results" there).
