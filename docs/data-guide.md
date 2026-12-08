# Data guide: REES46 dataset and the shared sample

## The dataset

We use the REES46 **"eCommerce behavior data from multi category store"** dataset. Each row is
one event from a large online store (a product view, an add-to-cart, or a purchase). There is one
CSV per month. We use two months:

| File | Rows | Size | Period |
|---|---|---|---|
| `2019-Oct.csv` | 42,448,764 | 5.67 GB (1.62 GB as .gz) | 2019-10-01 to 2019-10-31 |
| `2019-Nov.csv` | 67,501,979 | 9.01 GB | 2019-11-01 to 2019-11-30 |

Both files are **sorted by `event_time`**.

### Columns (in this order)

| Column | Meaning | Example |
|---|---|---|
| `event_time` | When the event happened, in UTC (`YYYY-MM-DD HH:MM:SS UTC`) | `2019-10-01 00:00:00 UTC` |
| `event_type` | `view`, `cart` (added to cart) or `purchase` | `view` |
| `product_id` | Product id | `3900821` |
| `category_id` | Category id. It has 19 digits, so read it as a 64-bit integer (`long`/`BIGINT`). | `2053013552326770905` |
| `category_code` | Category path, if known. **Often empty** (about 32%). | `appliances.environment.water_heater` |
| `brand` | Brand name, lower case. **Often empty** (about 14%). | `aqua` |
| `price` | Product price | `33.20` |
| `user_id` | Permanent user id | `554748717` |
| `user_session` | Session id. It changes when the user comes back after a long pause. | `9333dfbd-b87a-4708-9857-6336556b0fcc` |

Event shares in October are 96.07% view, 2.18% cart and 1.75% purchase. In November they're
94.15% view, 4.49% cart and 1.36% purchase. Empty `category_code` and `brand` values are normal,
so keep them empty in raw/bronze and handle them in later layers. A handful of rows (2 in October,
5 in November) have an empty `user_session`, and the sampler skips those rows.

## Where the files go

Put the full monthly files in **`data/raw/`** on your own machine, for example
`data/raw/2019-Oct.csv`. The folder is git-ignored, so the files are **never committed**.
Inside the stack, `data/raw/` appears as `/ingest` in the namenode, and `data/` appears as
`/local-data` in the namenode and in Spark.

## The shared sample

| File | What | Rows | Sessions | Size | In Git? |
|---|---|---|---|---|---|
| `data/sample/sample_oct.csv` | Main dev sample: 1% of October sessions | 419,570 | 91,608 | 56 MB | No, download it (link below) |
| `data/sample/sample_nov_replay.csv` | 1% of sessions from Nov 24–30, for replayer tests | 116,144 | 27,484 | 15 MB | No, generate it |
| `data/sample/tiny.csv` | Unit tests (1,852 rows, all of October) | 1,852 | 438 | 250 KB | **Yes** |

> **📥 Download `sample_oct.csv`:** `https://drive.google.com/drive/folders/1Aa29cPoJ9Ta_Eq-PbT4elAXps1rW_Kjh?usp=sharing>`
>
> Save it as `data/sample/sample_oct.csv`. To check the download, the SHA-256 should be
> `ac0d4802f21a577aa9e2980ee5cdb162208a0fc1773f012df16b4e2dbef1b8dc`
> (`sha256sum data/sample/sample_oct.csv`, or `certutil -hashfile data\sample\sample_oct.csv SHA256` on Windows).

**Why by session:** the sampler keeps or drops whole `user_session`s, never single rows, so
every sampled session is complete. Session features, ALS user–item interactions, and Flink
session state therefore behave like they do on the real data. **Why not in Git:** the samples
are tens of MB and can be regenerated exactly from the full files, so they'd only bloat the
repository history. Only `tiny.csv` is small enough to commit, for tests.

All three samples were checked with `validate_sample.py`. Event shares are within 0.05
percentage points of the full file (within 1 point for `tiny.csv`, which is small enough that
random variation shows), and 1,000 of 1,000 randomly checked sessions have exactly as many events
as in the full file.

## Make a sample yourself (one command)

Standard library Python only, so no install is needed. The script reads `.csv` or `.csv.gz` line
by line, so memory use stays low. Use the same seed (default 461) and options and you get a
**byte-identical** file on any machine.

```bash
# main October sample (about 80 s)
python scripts/make_sample.py --input data/raw/2019-Oct.csv --output data/sample/sample_oct.csv

# Nov 24-30 replay sample (--start inclusive, --end exclusive)
python scripts/make_sample.py --input data/raw/2019-Nov.csv --output data/sample/sample_nov_replay.csv \
    --start 2019-11-24 --end 2019-12-01

# tiny test sample (about 2,000 rows over the whole month)
python scripts/make_sample.py --input data/raw/2019-Oct.csv --output data/sample/tiny.csv --max-rows 2000
```

Options: `--fraction` (share of sessions, default 0.01) or `--max-rows` (approximate target),
`--seed`, `--start`/`--end`. A different seed gives a different but equally valid sample.

Check a sample (with `--full` it also compares against the full file, which takes about 40 s
per month):

```bash
python scripts/validate_sample.py --sample data/sample/sample_oct.csv --full data/raw/2019-Oct.csv
```

## Load the sample into HDFS

```bash
docker compose exec namenode hdfs dfs -mkdir -p /recsys/raw/sample
docker compose exec namenode hdfs dfs -put -f /local-data/sample/sample_oct.csv /recsys/raw/sample/
docker compose exec namenode hdfs dfs -ls -h /recsys/raw/sample
```

Read it from Spark (see the [HDFS guide](hdfs-guide.md) for the full schema example):

```python
df = (spark.read.option("header", True)
      .csv("hdfs://namenode:8020/recsys/raw/sample/sample_oct.csv"))
df.show(5)        # 419,570 rows, 91,608 sessions
```

In Git Bash, put `MSYS_NO_PATHCONV=1` before `docker compose exec`.
