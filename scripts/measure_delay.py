"""Measure the end-to-end delay of the streaming job from the rec:session:* snapshots in Redis.

delay_ms = written_at - last_sent_at   (CONTRACT.md section 5)
  last_sent_at: when the replayer handed the session's newest event to Kafka
  written_at:   when Flink wrote the updated snapshot to Redis
Each snapshot holds the delay of the LAST update of its session, so this reports one delay per
session. Use --since to keep only the snapshots written during one replay.

Usage (from the project folder; pip install redis):
  python scripts/measure_delay.py                         # every snapshot in Redis
  python scripts/measure_delay.py --since 1798019152000   # only snapshots with written_at >= this (epoch ms)
  python scripts/measure_delay.py --json                  # machine-readable output
"""
import argparse
import json
import math
import sys

import redis


def percentile(sorted_values, p):
    """Nearest-rank percentile (p in 0..100) of an already sorted list."""
    if not sorted_values:
        return None
    rank = max(1, math.ceil(p / 100.0 * len(sorted_values)))
    return sorted_values[rank - 1]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--redis-host", default="127.0.0.1")
    ap.add_argument("--redis-port", type=int, default=6379)
    ap.add_argument("--since", type=int, default=0, help="only snapshots with written_at >= SINCE (epoch ms)")
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args()

    r = redis.Redis(host=args.redis_host, port=args.redis_port, decode_responses=True)
    delays = []
    keys = list(r.scan_iter("rec:session:*", count=1000))
    for i in range(0, len(keys), 1000):
        for raw in r.mget(keys[i:i + 1000]):
            if raw is None:
                continue                      # expired between SCAN and MGET
            snap = json.loads(raw)
            if snap["written_at"] >= args.since:
                delays.append(snap["written_at"] - snap["last_sent_at"])
    delays.sort()

    result = {"snapshots": len(delays)}
    if delays:
        result.update(avg_ms=round(sum(delays) / len(delays), 1), p50_ms=percentile(delays, 50),
                      p95_ms=percentile(delays, 95), p99_ms=percentile(delays, 99),
                      min_ms=delays[0], max_ms=delays[-1])
    if args.json:
        print(json.dumps(result))
    elif not delays:
        print("no snapshots found (written_at >= %d)" % args.since)
    else:
        print("snapshots: {snapshots} | delay ms: avg {avg_ms}, p50 {p50_ms}, p95 {p95_ms}, "
              "p99 {p99_ms}, min {min_ms}, max {max_ms}".format(**result))
    return 0 if delays else 1


if __name__ == "__main__":
    sys.exit(main())
