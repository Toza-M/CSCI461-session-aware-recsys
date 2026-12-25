# Data quality report

Generated 2026-12-25 00:16 UTC by `spark/jobs/data_quality_report.py`. Bronze: `hdfs://namenode:8020/recsys/bronze/events`. Silver: `hdfs://namenode:8020/recsys/silver/events_clean`.

## 1. Row counts

| Layer | Rows |
|---|---|
| bronze | 4263934 |
| silver | 4260714 |
| removed by cleaning | 3220 (0.076%) |
| of which exact duplicates | 3220 |

| source_file | n_rows | first_event | last_event |
|---|---|---|---|
| train.csv | 4263934 | 2019-10-01 00:00:16 | 2019-10-31 23:59:59 |

## 2. Missing values in bronze

`category_code` and `brand` are often empty in REES46 (about 32% and 14%). That is expected: they stay NULL in silver and rows are not removed for it.

| column_name | n_missing | pct_missing |
|---|---|---|
| event_time | 0 | 0.000 |
| event_type | 0 | 0.000 |
| product_id | 0 | 0.000 |
| category_id | 0 | 0.000 |
| category_code | 1350391 | 31.670 |
| brand | 609705 | 14.299 |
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
| 0 | 164.1 | 289.94 | 2574.07 | 6551 |

Price 0 is kept in silver (see the cleaning rules in `silver_events.py`).

## 5. Event types in silver

| event_type | n_events | pct |
|---|---|---|
| view | 4094847 | 96.107 |
| cart | 90785 | 2.131 |
| purchase | 75082 | 1.762 |

## 6. Coverage

| first_date | last_date | n_days | approx_users | approx_sessions | approx_products | approx_categories | approx_brands |
|---|---|---|---|---|---|---|---|
| 2019-10-01 | 2019-10-31 | 32 | 299910 | 893962 | 118992 | 608 | 3290 |

`approx_*` columns use Spark's APPROX_COUNT_DISTINCT (HyperLogLog, about 5% error at most, usually much less), because exact distinct counts on 110M rows are very slow here. The exact session count is in section 7.

| period | n_events | approx_sessions |
|---|---|---|
| training (2019-10-01 .. 2019-11-23) | 4260714 | 893962 |

## 7. Sessions

| n_sessions | median_events | p95_events | max_events | median_minutes | n_single_event_sessions | n_sessions_with_several_users |
|---|---|---|---|---|---|---|
| 926907 | 2 | 16 | 564 | 1.1 | 327871 | 2 |

## 8. Gold tables

| Table | Rows | Path |
|---|---|---|
| user_item_interactions | 2135819 | `hdfs://namenode:8020/recsys/gold/user_item_interactions` |
| popularity | 112163 | `hdfs://namenode:8020/recsys/gold/popularity` |
| co_view | 3488158 | `hdfs://namenode:8020/recsys/gold/co_view` |
