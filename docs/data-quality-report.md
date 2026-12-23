# Data quality report

Generated 2026-12-23 09:20 UTC by `spark/jobs/data_quality_report.py`. Bronze: `hdfs://namenode:8020/recsys/bronze/events`. Silver: `hdfs://namenode:8020/recsys/silver/events_clean`.

## 1. Row counts

| Layer | Rows |
|---|---|
| bronze | 419570 |
| silver | 419285 |
| removed by cleaning | 285 (0.068%) |
| of which exact duplicates | 285 |

| source_file | n_rows | first_event | last_event |
|---|---|---|---|
| sample_oct.csv | 419570 | 2019-10-01 00:03:03 | 2019-10-31 23:59:34 |

## 2. Missing values in bronze

`category_code` and `brand` are often empty in REES46 (about 32% and 14%). That is expected: they stay NULL in silver and rows are not removed for it.

| column_name | n_missing | pct_missing |
|---|---|---|
| event_time | 0 | 0.000 |
| event_type | 0 | 0.000 |
| product_id | 0 | 0.000 |
| category_id | 0 | 0.000 |
| category_code | 132797 | 31.651 |
| brand | 60233 | 14.356 |
| price | 0 | 0.000 |
| user_id | 0 | 0.000 |
| user_session | 0 | 0.000 |

## 3. Rows that break a silver rule (counted on bronze)

A row can break several rules, so these can add up to more than the rows removed.

| rule | n_rows |
|---|---|
| missing event_time (unparsed) | 0 |
| event_type not view/cart/purchase | 0 |
| missing product_id | 0 |
| missing user_id | 0 |
| missing or empty user_session | 0 |
| missing price | 0 |
| negative price | 0 |

## 4. Price

| min_price | median_price | avg_price | max_price | n_price_zero |
|---|---|---|---|---|
| 0 | 165.17 | 291.17 | 2574.07 | 663 |

Price 0 is kept in silver (see the cleaning rules in `silver_events.py`).

## 5. Event types in silver

| event_type | n_events | pct |
|---|---|---|
| view | 403230 | 96.171 |
| cart | 8837 | 2.108 |
| purchase | 7218 | 1.722 |

## 6. Coverage

| first_date | last_date | n_days | approx_users | approx_sessions | approx_products | approx_categories | approx_brands |
|---|---|---|---|---|---|---|---|
| 2019-10-01 | 2019-10-31 | 32 | 85754 | 95959 | 53960 | 596 | 2292 |

`approx_*` columns use Spark's APPROX_COUNT_DISTINCT (HyperLogLog, about 5% error at most, usually much less), because exact distinct counts on 110M rows are very slow here. The exact session count is in section 7.

| period | n_events | approx_sessions |
|---|---|---|
| training (2019-10-01 .. 2019-11-23) | 419285 | 95959 |

## 7. Sessions

| n_sessions | median_events | p95_events | max_events | median_minutes | n_single_event_sessions | n_sessions_with_several_users |
|---|---|---|---|---|---|---|
| 91608 | 2 | 16 | 276 | 1.1 | 32464 | 4 |

## 8. Gold tables

| Table | Rows | Path |
|---|---|---|
| user_item_interactions | 273258 | `hdfs://namenode:8020/recsys/gold/user_item_interactions` |
| popularity | 50925 | `hdfs://namenode:8020/recsys/gold/popularity` |
| co_view | 1009210 | `hdfs://namenode:8020/recsys/gold/co_view` |
