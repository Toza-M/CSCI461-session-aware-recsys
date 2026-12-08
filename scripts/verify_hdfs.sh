#!/usr/bin/env bash
# Verify that HDFS works for the team: health, folder layout, upload, Spark read/write.
#
# Usage (from anywhere, with the stack running):
#   bash scripts/verify_hdfs.sh
#
# Prints PASS/FAIL per check and exits 1 if any check fails.
# Safe to re-run: it uses its own verify_hdfs_tmp* test files and always removes them.

set -uo pipefail
export MSYS_NO_PATHCONV=1          # Git Bash on Windows: don't rewrite /opt/... into C:/...

cd "$(dirname "$0")/.."

HDFS=hdfs://namenode:8020
NAME=verify_hdfs_tmp               # no leading "_" or ".": Spark/Hadoop skip those as hidden files
LOCAL_CSV="data/raw/${NAME}.csv"   # ./data/raw is mounted in the namenode at /ingest
RAW_CSV="/recsys/raw/${NAME}.csv"
BRONZE_OUT="/recsys/bronze/${NAME}"
FAILED=0

nn()    { docker compose exec -T namenode "$@"; }
nnsh()  { docker compose exec -T namenode bash -c "$1"; }
pass()  { echo "PASS: $1"; }
fail()  { echo "FAIL: $1"; FAILED=1; }
check() { if eval "$2" >/dev/null 2>&1; then pass "$1"; else fail "$1"; fi; }

cleanup() {
  nnsh "hdfs dfs -rm -r -f -skipTrash $RAW_CSV $BRONZE_OUT /recsys/bronze/${NAME}_perm" >/dev/null 2>&1
  rm -f "$LOCAL_CSV"
}
trap cleanup EXIT

echo "== Pre-check: containers"
for svc in namenode datanode spark-master spark-worker; do
  check "$svc is running" "docker compose ps --status running --services | grep -qx $svc"
done
[ "$FAILED" -eq 0 ] || { echo "Start the stack first: docker compose up -d"; exit 1; }

echo "== 1. Health"
nnsh "hdfs dfsadmin -safemode wait" >/dev/null 2>&1
REPORT=$(nn hdfs dfsadmin -report 2>/dev/null)
check "1 live DataNode"            "grep -qE 'Live datanodes \(([1-9][0-9]*)\)' <<<\"\$REPORT\""
check "capacity > 0"               "grep -E '^Configured Capacity:' <<<\"\$REPORT\" | head -1 | grep -qvE ': 0 '"
check "no missing blocks"          "grep -E '^\s*Missing blocks:' <<<\"\$REPORT\" | head -1 | grep -qE ': 0$'"
check "safe mode is OFF"           "nn hdfs dfsadmin -safemode get | grep -q 'Safe mode is OFF'"
check "NameNode UI lists DataNode" "curl -fs 'http://localhost:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo' | grep -q 'datanode:9866'"

echo "== 2. Folder layout"
for d in raw bronze silver gold models; do
  check "/recsys/$d exists" "nn hdfs dfs -test -d /recsys/$d"
done
check "non-root user can write to /recsys" \
  "docker compose exec -T -e HADOOP_USER_NAME=spark namenode bash -c 'hdfs dfs -touchz /recsys/bronze/${NAME}_perm && hdfs dfs -rm -skipTrash /recsys/bronze/${NAME}_perm'"

echo "== 3. Upload from ./data/raw (/ingest)"
mkdir -p data/raw
cat > "$LOCAL_CSV" <<'CSV'
event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session
2019-10-01 00:00:00 UTC,view,44600062,2103807459595387724,,shiseido,35.79,541312140,72d76fde-8bb3-4e00-8c23-a032dfed738c
2019-10-01 00:00:05 UTC,view,3900821,2053013552326770905,appliances.environment.water_heater,aqua,33.20,554748717,9333dfbd-b87a-4708-9857-6336556b0fcc
2019-10-01 00:01:00 UTC,cart,3900821,2053013552326770905,appliances.environment.water_heater,aqua,33.20,554748717,9333dfbd-b87a-4708-9857-6336556b0fcc
2019-10-01 00:02:00 UTC,purchase,3900821,2053013552326770905,appliances.environment.water_heater,aqua,33.20,554748717,9333dfbd-b87a-4708-9857-6336556b0fcc
2019-10-01 00:02:30 UTC,view,1004237,2053013555631882655,electronics.smartphone,apple,1081.98,535871217,c6bd7419-2748-4c56-95b4-8cec9ff8b80d
CSV
check "put /ingest/${NAME}.csv"          "nn hdfs dfs -put -f /ingest/${NAME}.csv /recsys/raw/"
check "cat matches the local file"       "nnsh 'diff -q <(hdfs dfs -cat $RAW_CSV) /ingest/${NAME}.csv'"
check "fsck /recsys/raw is HEALTHY"      "nn hdfs fsck /recsys/raw | grep -q 'is HEALTHY'"

echo "== 4. Spark read/write on HDFS"
SPARK_OUT=$(docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --conf spark.ui.showConsoleProgress=false \
  /opt/spark-apps/verify_hdfs.py "$HDFS$RAW_CSV" "$HDFS$BRONZE_OUT" 2>&1)
SPARK_RC=$?
grep -E '^(PASS|FAIL): ' <<<"$SPARK_OUT"
if [ "$SPARK_RC" -ne 0 ]; then
  FAILED=1
  grep -qE '^(PASS|FAIL): ' <<<"$SPARK_OUT" || { echo "FAIL: spark-submit"; echo "$SPARK_OUT" | grep -vE ' (WARN|INFO) ' | tail -20; }
fi

echo "=="
if [ "$FAILED" -eq 0 ]; then echo "ALL CHECKS PASSED"; else echo "SOME CHECKS FAILED"; fi
exit "$FAILED"
