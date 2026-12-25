#!/usr/bin/env bash
# Build the whole HDFS data layer: upload -> bronze -> silver -> gold -> reports (owner: Maya).
#
# Usage (from the project folder, with the stack running: docker compose up -d):
#   bash scripts/run_data_layer.sh sample   # the sample named by data.sample in config/model.yml (a few minutes)
#   bash scripts/run_data_layer.sh full     # full 2019-Oct.csv + 2019-Nov.csv from data/raw/, much longer
#   bash scripts/run_data_layer.sh tiny     # data/sample/tiny.csv (committed), about a minute, for a quick test
#
# Gold is built for the training window only (split.active in config/model.yml: train_from ..
# validation_to), so no test-period day reaches co_view or popularity.
# Writes /recsys/bronze/events, /recsys/silver/events_clean and /recsys/gold/* in HDFS, and
# docs/data-quality-report.md and docs/sql-analysis.md in the repository.
# Every step overwrites its output, so it is safe to re-run.
set -euo pipefail
export MSYS_NO_PATHCONV=1          # Git Bash on Windows: don't rewrite /opt/... into C:/...
cd "$(dirname "$0")/.."

MODE="${1:-sample}"
HDFS=hdfs://namenode:8020
SUBMIT=(docker compose exec -T spark-master /opt/spark/bin/spark-submit)

# Right after "docker compose up" the NameNode is read-only (safe mode) for up to a minute.
docker compose exec -T namenode hdfs dfsadmin -safemode wait

# one value from config/model.yml (read with the Spark image's Python + PyYAML)
cfg() {
  docker compose exec -T spark-master python3 -c \
    "import yaml; c = yaml.safe_load(open('/opt/recsys/config/model.yml')); s = c['split'][c['split']['active']]; print($1)"
}
GOLD_ARGS=(--train-from "$(cfg "s['train_from']")" --train-to "$(cfg "s['validation_to']")")

case "$MODE" in
  tiny)
    docker compose exec -T namenode hdfs dfs -mkdir -p /recsys/raw/sample
    docker compose exec -T namenode hdfs dfs -put -f /local-data/sample/tiny.csv /recsys/raw/sample/
    INPUT="$HDFS/recsys/raw/sample/tiny.csv" ;;
  sample)
    NAME="$(cfg "c['data']['sample']")"           # e.g. user_05
    RAW="/recsys/raw/sample_$NAME"                # next to the old /recsys/raw/sample/
    for f in "${NAME}_oct.csv" "${NAME}_nov_replay.csv"; do
      [ -f "data/sample/$f" ] || { echo "Missing data/sample/$f (scripts/make_sample.py, see docs/data-guide.md)"; exit 1; }
    done
    docker compose exec -T namenode hdfs dfs -mkdir -p "$RAW"
    docker compose exec -T namenode hdfs dfs -put -f "/local-data/sample/${NAME}_oct.csv" "$RAW/train.csv"
    docker compose exec -T namenode hdfs dfs -put -f "/local-data/sample/${NAME}_nov_replay.csv" "$RAW/replay.csv"
    INPUT="$HDFS$RAW/train.csv" ;;
  full)
    ls data/raw/2019-*.csv >/dev/null 2>&1 || { echo "Put 2019-Oct.csv and 2019-Nov.csv in data/raw/ first"; exit 1; }
    docker compose exec -T namenode bash -c "hdfs dfs -put -f /ingest/2019-*.csv /recsys/raw/"
    INPUT="$HDFS/recsys/raw/2019-*.csv" ;;
  *) echo "usage: $0 tiny|sample|full"; exit 2 ;;
esac
docker compose exec -T namenode hdfs dfs -ls -h -R /recsys/raw 2>/dev/null | grep -v '^d' || true

echo "== 1/5 bronze";  "${SUBMIT[@]}" /opt/spark-apps/bronze_events.py --input "$INPUT"
echo "== 2/5 silver";  "${SUBMIT[@]}" /opt/spark-apps/silver_events.py
echo "== 3/5 gold (${GOLD_ARGS[*]})"; "${SUBMIT[@]}" /opt/spark-apps/gold_tables.py "${GOLD_ARGS[@]}"
echo "== 4/5 data quality report -> docs/data-quality-report.md"
"${SUBMIT[@]}" /opt/spark-apps/data_quality_report.py | sed "/^\[report /d" > docs/data-quality-report.md
echo "== 5/5 SQL analysis -> docs/sql-analysis.md"
"${SUBMIT[@]}" /opt/spark-apps/sql_analysis.py | sed "/^\[analysis\]/d" > docs/sql-analysis.md

docker compose exec -T namenode hdfs dfs -du -h /recsys/bronze /recsys/silver /recsys/gold
echo "Done ($MODE). Reports: docs/data-quality-report.md, docs/sql-analysis.md"
