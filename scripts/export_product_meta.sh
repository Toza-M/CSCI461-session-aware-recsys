#!/usr/bin/env bash
# Build gold/product_meta and copy its CSV export to data/product_meta/product_meta.csv (git-ignored).
# The api container mounts that folder read-only (docker-compose.yml) and reads the file at startup,
# so restart the api afterwards:  docker compose restart api
# Run from the repo root after the data layer (needs /recsys/silver/events_clean).
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1   # Git Bash on Windows: do not rewrite container paths

docker compose exec -T spark-master /opt/spark/bin/spark-submit /opt/spark-apps/product_meta.py

mkdir -p data/product_meta
docker compose exec -T namenode bash -c 'hdfs dfs -cat /recsys/export/product_meta/part-*.csv' \
  > data/product_meta/product_meta.csv.tmp
mv data/product_meta/product_meta.csv.tmp data/product_meta/product_meta.csv
echo "wrote data/product_meta/product_meta.csv: $(($(wc -l < data/product_meta/product_meta.csv) - 1)) products"
head -4 data/product_meta/product_meta.csv
