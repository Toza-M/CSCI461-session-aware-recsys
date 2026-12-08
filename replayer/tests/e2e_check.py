"""End-to-end check: read everything from a test topic and verify it against the source CSV.

Usage (from your laptop, needs confluent-kafka):
  python replayer/tests/e2e_check.py --topic shop-events-replay-test --input data/sample/tiny.csv \
      [--bootstrap 127.0.0.1:9094] [--ids-out ids.txt] [--expect N]

Checks: message count, unique event_ids, sent_at present and non-decreasing in send order,
every session in one partition with its events in source order, and that each message
matches the CSV row its event_id points to. Exits 1 on any failure.
"""
import argparse
import csv
import json
import os
import sys
import time
import uuid
from collections import defaultdict

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import replay  # noqa: E402


def consume_all(bootstrap: str, topic: str, idle_s: float = 5.0):
    from confluent_kafka import Consumer
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": f"e2e-check-{uuid.uuid4().hex[:8]}",
                  "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([topic])
    out, last = [], time.time()
    while time.time() - last < idle_s:
        msg = c.poll(0.5)
        if msg is None:
            continue
        if msg.error():
            raise SystemExit(f"consumer error: {msg.error()}")
        out.append((msg.partition(), msg.offset(), msg.key().decode(), json.loads(msg.value())))
        last = time.time()
    c.close()
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", required=True)
    ap.add_argument("--input", required=True, help="the CSV that was replayed")
    ap.add_argument("--bootstrap", default="127.0.0.1:9094")
    ap.add_argument("--expect", type=int, help="expected message count (default: data rows in --input)")
    ap.add_argument("--ids-out", help="write event_ids in send order to this file")
    args = ap.parse_args()
    if args.topic == "shop-events":
        sys.exit("Refusing to check the real topic; use a test topic.")

    source = replay.source_name(args.input)
    with replay.open_text(args.input) as f:
        rows = list(csv.reader(f))[1:]                # small test files only
    expect = len(rows) if args.expect is None else args.expect

    msgs = consume_all(args.bootstrap, args.topic)
    failures = []

    def check(name, ok, detail=""):
        print(f"{'PASS' if ok else 'FAIL'}: {name}{(' - ' + detail) if detail else ''}")
        if not ok:
            failures.append(name)

    ids = [m[3]["event_id"] for m in msgs]
    check("message count", len(msgs) == expect, f"{len(msgs)} messages, expected {expect}")
    check("event_ids unique", len(set(ids)) == len(ids), f"{len(set(ids))} unique")

    def row_of(event_id):
        return int(event_id.rsplit(":", 1)[1])

    by_row = sorted((row_of(m[3]["event_id"]), m) for m in msgs)
    sent = [m[3].get("sent_at") for _, m in by_row]
    check("sent_at present", all(isinstance(s, int) and s > 0 for s in sent))
    check("sent_at non-decreasing in send order", all(a <= b for a, b in zip(sent, sent[1:])),
          f"span {(sent[-1] - sent[0]) / 1000:.1f}s" if sent else "")

    parts, order_ok = defaultdict(set), True
    last_row = {}
    for p, off, key, v in sorted(msgs, key=lambda m: (m[0], m[1])):     # partition order
        parts[key].add(p)
        r = row_of(v["event_id"])
        if r <= last_row.get(key, 0):
            order_ok = False
        last_row[key] = r
    split = [k for k, ps in parts.items() if len(ps) > 1]
    check("each session in one partition", not split, f"{len(parts)} sessions, {len(split)} split")
    check("session events in source order within partition", order_ok)
    check("key == user_session", all(k == v["user_session"] for _, _, k, v in msgs))

    mismatched = 0
    for r, (_, _, _, v) in by_row:
        expected = replay.row_to_event(rows[r - 1], source, r)
        got = {k: v[k] for k in expected}
        if got != expected:
            mismatched += 1
    check("every message matches its CSV row", mismatched == 0, f"{mismatched} mismatched")
    counts = defaultdict(int)
    for p, *_ in msgs:
        counts[p] += 1
    print(f"partitions: {dict(sorted(counts.items()))}")

    if args.ids_out:
        with open(args.ids_out, "w") as f:
            f.write("\n".join(m[3]["event_id"] for _, m in by_row) + "\n")
    print("ALL CHECKS PASSED" if not failures else f"FAILED: {', '.join(failures)}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
