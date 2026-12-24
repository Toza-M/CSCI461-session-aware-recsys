# Batch model (draft paper section, Member 2)

## Model

The batch layer learns long-term user preferences with **Alternating Least Squares (ALS)** for
implicit feedback [Hu, Koren and Volinsky 2008] in Spark MLlib 3.5. REES46 contains no ratings,
only behaviour. Each event receives a weight from the shared configuration (view 1, cart 3,
purchase 5); the weights are summed per user and product, and the model is trained on
`log(1 + sum)`, so a product viewed many times does not dominate a user's profile. ALS factorises
the sparse user-item matrix into user and item vectors of length *rank*. In implicit mode every
cell is a binary preference with confidence `1 + alpha * rating`, so unobserved cells act as weak
negative evidence. The user and item updates are independent least-squares problems, which Spark
distributes over the cluster. We use non-negative factors, a fixed seed and `coldStartStrategy =
drop`. Training twice with the same settings produced identical metrics and recommendations.

## Evaluation protocol

The data are split **by time**, never at random, so the model is always evaluated on the future.
On the 1 % October sample used here, training covers 1–25 October (344,398 events), validation
26–28 October and test 29–31 October. For the full data the same code uses 1 October – 15
November, 16–23 November and 24–30 November, a configuration change only. A query confirms that
the last training event precedes the first validation event, and the last validation event
precedes the first test event.

We grid-search rank {16, 32, 64} × regularisation {0.01, 0.1} × alpha {10, 40} with 10
iterations (12 models). Each model is trained on the training period and scored on validation.
We select by NDCG@10, retrain the selected configuration on training plus validation, and evaluate
it **once** on test. For each user active in the evaluation period, the top-10 list is compared
with the products that user interacted with in that period. We report HitRate@10, NDCG@10 and
catalogue coverage, plus a stricter purchase-only variant. RMSE is not used because implicit data
has no true rating to predict. Users absent from training (cold start) are skipped and counted.
As baselines we use global popularity and an item-to-item co-view recommender, both built from the
training data only and scored on the same users.

## Results

The best validation model has rank 64, regularisation 0.1 and alpha 40 (NDCG@10 = 0.0764,
HitRate@10 = 0.161). It sits at the edge of the grid, so a larger rank may help further. On the
test period (421 users), ALS reaches **HitRate@10 = 0.152 and NDCG@10 = 0.082**. Popularity
reaches 0.114 / 0.045 and co-view 0.107 / 0.039. ALS thus improves NDCG@10 by 82 % over
popularity and also covers more of the catalogue (1.4 % vs 0.02 % of products). The purchase-only
numbers favour ALS too (NDCG@10 0.192 vs 0.022), but they rest on only 28 users.

The comparison reverses when only **new** products count, that is, when products a user already
had in training are removed from both the list and the relevant set. ALS then drops to
HitRate@10 = 0.061 and NDCG@10 = 0.023, below popularity (0.104 / 0.041) and co-view
(0.120 / 0.048). Only 8 % of the test interactions of these users are re-visits, yet removing
them more than halves ALS's hit rate, so most ALS hits are re-visits. The sample explains much of
this. It was drawn by session, so only 5.3 % of test users appear in training, the median user has
two training products, and 48 % have one. User factors learned from one or two products carry
little information beyond the products themselves, while co-view exploits what other sessions
viewed together. Whether ALS finds new products better with full user histories must be tested on
the full data.

These results motivate the hybrid design. ALS supplies per-user candidates (100 per user, stored
in Redis), co-view supplies item-to-item candidates (50 per product), and popularity covers
cold-start users. The streaming job combines all three with the session context. On the sample,
41,366 users with at least two training products receive ALS candidates; together with 47,394
co-view lists and the popularity list this occupies 132 MB in Redis. The lists are loaded through
temporary keys and atomic renames, so the streaming job never reads a partially written list. The
full pipeline (preparation, 12-model grid, candidates and loading) runs in about 8 minutes on the
sample.
