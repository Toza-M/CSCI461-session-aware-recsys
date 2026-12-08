#!/usr/bin/env bash
# Verify that Kafka works for the team: broker/topic, produce/consume, key->partition, restart.
#
# Usage (from anywhere, with the stack running):
#   bash scripts/verify_kafka.sh
#
# Prints PASS/FAIL per check and exits 1 if any check fails.
# Uses its own topic shop-events-test (recreated at start, deleted at exit); never writes to
# shop-events. NOTE: check 7 restarts the kafka container (about 15 s of downtime).

set -uo pipefail
export MSYS_NO_PATHCONV=1          # Git Bash on Windows: don't rewrite /opt/... into C:/...
export LC_ALL=C

cd "$(dirname "$0")/.."

BS=kafka:9092                      # internal listener (containers)
TOPIC=shop-events
TEST=shop-events-test
FAILED=0
TMP=$(mktemp -d)

kt()    { local tool=$1; shift; docker compose exec -T kafka "/opt/kafka/bin/$tool" "$@"; }
pass()  { echo "PASS: $1"; }
fail()  { echo "FAIL: $1"; FAILED=1; }
check() { if eval "$2" >/dev/null 2>&1; then pass "$1"; else fail "$1"; fi; }

topic_exists() { kt kafka-topics.sh --bootstrap-server $BS --list 2>/dev/null | grep -qx "$1"; }

delete_test_topic() {
  kt kafka-topics.sh --bootstrap-server $BS --delete --if-exists --topic $TEST >/dev/null 2>&1
  for _ in $(seq 1 30); do topic_exists $TEST || return 0; sleep 1; done   # deletion is async
  return 1
}

wait_healthy() {
  for _ in $(seq 1 60); do
    docker compose ps kafka --format '{{.Status}}' 2>/dev/null | grep -q '(healthy)' && return 0
    sleep 2
  done
  return 1
}

# read the test topic as "partition<TAB>key<TAB>value" lines
consume_test() {
  kt kafka-console-consumer.sh --bootstrap-server $BS --topic $TEST --from-beginning \
    --max-messages "$1" --timeout-ms 15000 \
    --property print.key=true --property print.partition=true 2>/dev/null \
    | tr -d '\r' | sed 's/^Partition://'
}

# per key: exactly one partition and seq=1..N in order -> prints "key partition" lines
key_report() {
  awk -F'\t' -v n="$2" '$2 ~ /^session-/ {
      split($3, a, "="); k = $2; c[k]++
      if (!(k in part)) part[k] = $1; else if (part[k] != $1) bad[k] = 1
      if (a[2] != last[k] + 1) bad[k] = 1; last[k] = a[2] }
    END { for (k in c) { if (c[k] != n || bad[k]) print k " BAD"; else print k " " part[k] } }' "$1" | sort
}

cleanup() { delete_test_topic; rm -rf "$TMP"; }
trap cleanup EXIT

echo "== Pre-check"
check "kafka is running and healthy" "wait_healthy"
[ "$FAILED" -eq 0 ] || { echo "Start the stack first: docker compose up -d kafka kafka-init"; exit 1; }

echo "== 1. Broker and topic"
LOGS=$(docker compose logs kafka 2>/dev/null)
check "broker runs in KRaft mode"     "grep -q 'process.roles = \[broker, controller\]' <<<\"\$LOGS\""
check "broker started"                "grep -q 'Kafka Server started (kafka.server.KafkaRaftServer)' <<<\"\$LOGS\""
check "no ERROR/FATAL in broker log"  "! grep -qE '\] (ERROR|FATAL) ' <<<\"\$LOGS\""
DESC=$(kt kafka-topics.sh --bootstrap-server $BS --describe --topic $TOPIC 2>/dev/null)
check "$TOPIC has 4 partitions"       "grep -q 'PartitionCount: 4' <<<\"\$DESC\""
check "$TOPIC replication factor 1"   "grep -q 'ReplicationFactor: 1' <<<\"\$DESC\""
check "leader on every partition"     "[ \$(grep -cE 'Partition: [0-9]+\s+Leader: [0-9]+' <<<\"\$DESC\") -eq 4 ]"
check "kafka-init is idempotent"      "docker compose run --rm --no-deps -T kafka-init"

echo "== 2. Produce and consume (topic $TEST)"
delete_test_topic
check "create $TEST"                  "kt kafka-topics.sh --bootstrap-server $BS --create --topic $TEST --partitions 4 --replication-factor 1"
check "produce 5 keyed messages" \
  "printf 'k1:msg-1\nk2:msg-2\nk3:msg-3\nk4:msg-4\nk5:msg-5\n' | kt kafka-console-producer.sh --bootstrap-server $BS --topic $TEST --property parse.key=true --property key.separator=:"
consume_test 5 > "$TMP/c2.txt"
sed 's/^/    /' "$TMP/c2.txt"
check "consume all 5 with keys"       "[ \$(cut -f2 '$TMP/c2.txt' | sort -u | grep -cE '^k[1-5]\$') -eq 5 ]"

echo "== 3. Key -> partition guarantee (20 messages x session-A/B/C, interleaved)"
for i in $(seq 1 20); do for s in A B C; do echo "session-$s:seq=$i"; done; done > "$TMP/p3.txt"
check "produce 60 messages" \
  "kt kafka-console-producer.sh --bootstrap-server $BS --topic $TEST --property parse.key=true --property key.separator=: < '$TMP/p3.txt'"
consume_test 65 > "$TMP/c3.txt"
key_report "$TMP/c3.txt" 20 > "$TMP/r3.txt"
sed 's/^/    partition of /' "$TMP/r3.txt"
check "each key in one partition, seq 1..20 in order" \
  "[ \$(wc -l < '$TMP/r3.txt') -eq 3 ] && ! grep -q BAD '$TMP/r3.txt'"

echo "== 7. Restart persistence"
check "restart kafka"                 "docker compose restart kafka"
check "kafka healthy again"           "wait_healthy"
consume_test 65 > "$TMP/c7.txt"
key_report "$TMP/c7.txt" 20 > "$TMP/r7.txt"
check "all 65 messages still readable" "[ \$(wc -l < '$TMP/c7.txt') -eq 65 ]"
check "same keys in same partitions"   "[ -s '$TMP/r7.txt' ] && diff -q '$TMP/r3.txt' '$TMP/r7.txt'"

echo "=="
if [ "$FAILED" -eq 0 ]; then echo "ALL CHECKS PASSED"; else echo "SOME CHECKS FAILED"; fi
exit "$FAILED"
