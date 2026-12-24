#!/usr/bin/env bash
# Run the whole batch model: prepare -> train -> candidates -> Redis (owner: Member 2).
#
# Usage (from the project folder, with the stack running and the data layer built:
#        docker compose up -d && bash scripts/run_data_layer.sh sample):
#   bash scripts/run_batch.sh
#
# Which data and dates are used is set ONLY in config/model.yml (split.active: sample | full).
# Stops at the first step that fails (set -e); each step also exits non-zero when its own check fails
# (leakage, id range, Redis verification). Every step overwrites its output, so it is safe to re-run.
#
# The same steps by hand (each one is a plain spark-submit inside spark-master):
#   docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark-apps/batch/prepare_data.py
#   docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark-apps/batch/train_als.py
#   docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark-apps/batch/generate_candidates.py
#   docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark-apps/batch/load_redis.py
set -euo pipefail
export MSYS_NO_PATHCONV=1          # Git Bash on Windows: don't rewrite /opt/... into C:/...
cd "$(dirname "$0")/.."

SUBMIT=(docker compose exec -T spark-master /opt/spark/bin/spark-submit)

step() {
  echo
  echo "================ $1 ($(date -u +%H:%M:%S) UTC)"
  # hide Spark's INFO start-up lines; the pipeline still fails when spark-submit fails (pipefail)
  "${SUBMIT[@]}" "/opt/spark-apps/batch/$2" 2>&1 | { grep -v -E ' INFO |WARN NativeCodeLoader|log4j2-defaults' || true; }
}

docker compose exec -T namenode hdfs dfsadmin -safemode wait
start=$(date +%s)
step "1/4 prepare data and split" prepare_data.py
step "2/4 train and evaluate ALS"  train_als.py
step "3/4 generate candidates"     generate_candidates.py
step "4/4 load Redis"              load_redis.py
echo
echo "Done in $(( $(date +%s) - start )) s. Model folder: /recsys/models/als/<model_version>/ (newest)."
