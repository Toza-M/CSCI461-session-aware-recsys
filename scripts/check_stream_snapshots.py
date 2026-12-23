"""Check the rec:session:* snapshots written by the Flink job against the replayed input.

Checks (exit 1 if any fails):
  1. every session in the input CSV has a rec:session:{session_id} snapshot
  2. every snapshot validates against contracts/session_recommendation.schema.json
  3. no item purchased in a session is recommended back to that session
Optional:
  --dump FILE     save the snapshots to compare later, without written_at and last_sent_at
                  (both are wall-clock times of one particular replay, so they always differ)
  --compare FILE  fail if the current snapshots differ from a saved dump

Usage (from the project folder, Redis running; pip install redis jsonschema):
  python scripts/check_stream_snapshots.py --input data/sample/tiny.csv
  python scripts/check_stream_snapshots.py --input data/sample/tiny.csv --dump run1.json
  python scripts/check_stream_snapshots.py --input data/sample/tiny.csv --compare run1.json
"""
import argparse
import csv
import json
import os
import sys
from collections import defaultdict

import redis
from jsonschema import Draft202012Validator

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
WALL_CLOCK_FIELDS = ("written_at", "last_sent_at")


def read_input(path, max_rows=None):
    """session -> set of purchased product ids, for the first max_rows data rows."""
    purchased = defaultdict(set)
    with open(path, newline="", encoding="utf-8") as f:
        for i, row in enumerate(csv.DictReader(f), start=1):
            if max_rows and i > max_rows:
                break
            if not row["user_session"]:
                continue
            purchased[row["user_session"]]
            if row["event_type"] == "purchase":
                purchased[row["user_session"]].add(int(row["product_id"]))
    return purchased


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input", required=True, help="the CSV that was replayed")
    ap.add_argument("--max-rows", type=int, help="only the first N rows were replayed (--max-events)")
    ap.add_argument("--redis-host", default="127.0.0.1")
    ap.add_argument("--redis-port", type=int, default=6379)
    ap.add_argument("--dump")
    ap.add_argument("--compare")
    args = ap.parse_args()

    with open(os.path.join(ROOT, "contracts", "session_recommendation.schema.json"), encoding="utf-8") as f:
        validator = Draft202012Validator(json.load(f))
    sessions = read_input(args.input, args.max_rows)
    r = redis.Redis(host=args.redis_host, port=args.redis_port, decode_responses=True)

    keys = ["rec:session:" + s for s in sessions]
    values = r.mget(keys) if keys else []
    snapshots, missing, invalid, bought_back = {}, [], [], []
    for session, raw in zip(sessions, values):
        if raw is None:
            missing.append(session)
            continue
        snap = json.loads(raw)
        errors = [e.message for e in validator.iter_errors(snap)]
        if errors:
            invalid.append("%s: %s" % (session, "; ".join(errors)))
        again = {i["product_id"] for i in snap["items"]} & sessions[session]
        if again:
            bought_back.append("%s: %s" % (session, sorted(again)))
        snapshots[session] = {k: v for k, v in snap.items() if k not in WALL_CLOCK_FIELDS}

    total = sum(1 for _ in r.scan_iter("rec:session:*", count=1000))
    print("input sessions: %d | snapshots found: %d | rec:session:* keys in Redis: %d"
          % (len(sessions), len(snapshots), total))
    ok = True
    for name, bad in (("every input session has a snapshot", missing),
                      ("every snapshot validates against the schema", invalid),
                      ("no purchased item recommended back", bought_back)):
        print("%s: %s%s" % ("PASS" if not bad else "FAIL", name, "" if not bad else " (%d bad, e.g. %s)" % (len(bad), bad[:3])))
        ok = ok and not bad

    if args.dump:
        with open(args.dump, "w", encoding="utf-8") as f:
            json.dump(snapshots, f, sort_keys=True, indent=0)
        print("saved %d snapshots (without written_at, last_sent_at) to %s" % (len(snapshots), args.dump))
    if args.compare:
        with open(args.compare, encoding="utf-8") as f:
            before = json.load(f)
        diff = [s for s in set(before) | set(snapshots) if before.get(s) != snapshots.get(s)]
        print("%s: snapshots identical to %s (%d compared, %d differ)"
              % ("PASS" if not diff else "FAIL", args.compare, len(before), len(diff)))
        for s in diff[:3]:
            print("  %s\n    before: %s\n    now:    %s" % (s, before.get(s), snapshots.get(s)))
        ok = ok and not diff
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
