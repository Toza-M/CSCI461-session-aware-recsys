"""Kafka smoke test from your laptop: connect, produce N messages, consume them all back.

Usage:
  python -m venv .venv && .venv/bin/pip install kafka-python     (Windows: .venv\\Scripts\\pip)
  python scripts/kafka_smoke_test.py [--bootstrap 127.0.0.1:9094] [--topic shop-events-test] [--count 100000]

Sends small JSON messages keyed like sessions, reports producer msg/s, then reads them back
with a new consumer group and checks the count. Exits 1 on any failure. Each run uses its own
run id and consumer group, so it is safe to re-run.
Use a test topic, never shop-events (the real replayer's topic).
"""
import argparse
import json
import sys
import time
import uuid

from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient


def safe_json(raw: bytes):
    """Decode JSON; other messages already in the topic (e.g. plain text) become None."""
    try:
        return json.loads(raw)
    except ValueError:
        return None


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--bootstrap", default="127.0.0.1:9094",
                    help="host listener (default 127.0.0.1:9094; avoid 'localhost', it may resolve to IPv6)")
    ap.add_argument("--topic", default="shop-events-test")
    ap.add_argument("--count", type=int, default=100_000)
    ap.add_argument("--timeout", type=int, default=120, help="seconds to wait when consuming")
    args = ap.parse_args()
    if args.topic == "shop-events":
        sys.exit("Refusing to write test data to shop-events; use a test topic.")

    run_id = uuid.uuid4().hex[:8]
    group = f"kafka-smoke-{run_id}"
    print(f"bootstrap={args.bootstrap} topic={args.topic} count={args.count} run={run_id}")

    # 1. connect: the broker must hand back an address reachable from this machine
    admin = KafkaAdminClient(bootstrap_servers=args.bootstrap, client_id="kafka-smoke-test")
    if args.topic not in admin.list_topics():
        print(f"FAIL: topic {args.topic} does not exist")
        return 1
    admin.close()
    print("PASS: connected and found topic")

    # 2. produce
    producer = KafkaProducer(bootstrap_servers=args.bootstrap, linger_ms=5, acks=1)
    t0 = time.perf_counter()
    for i in range(args.count):
        value = {"run": run_id, "seq": i, "sent_at": int(time.time() * 1000)}
        producer.send(args.topic, key=f"session-{i % 1000}".encode(),
                      value=json.dumps(value, separators=(",", ":")).encode())
    producer.flush()
    secs = time.perf_counter() - t0
    producer.close()
    print(f"PASS: produced {args.count} messages in {secs:.2f}s ({args.count / secs:,.0f} msg/s)")

    # 3. consume everything back with a fresh group, count only this run's messages
    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap,
        group_id=group,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    seen, deadline, t0 = set(), time.time() + args.timeout, time.perf_counter()
    while len(seen) < args.count and time.time() < deadline:
        for records in consumer.poll(timeout_ms=1000, max_records=10_000).values():
            for r in records:
                v = safe_json(r.value)
                if isinstance(v, dict) and v.get("run") == run_id:
                    seen.add(v["seq"])
    consumer.commit()        # so `kafka-consumer-groups.sh --describe --group <group>` shows lag
    consumer.close()
    secs = time.perf_counter() - t0
    ok = len(seen) == args.count
    print(f"{'PASS' if ok else 'FAIL'}: consumed {len(seen)}/{args.count} unique messages "
          f"in {secs:.2f}s (group {group})")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
